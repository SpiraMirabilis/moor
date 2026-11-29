// Copyright (C) 2026 Ryan Daum <ryan.daum@gmail.com> This program is free
// software: you can redistribute it and/or modify it under the terms of the GNU
// Affero General Public License as published by the Free Software Foundation,
// version 3.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
// FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
// details.
//
// You should have received a copy of the GNU Affero General Public License along
// with this program. If not, see <https://www.gnu.org/licenses/>.

//! Ordered background writer for atomic storage transaction batches.
//!
//! Published transactions may reach this thread out of order because their CAS
//! winners enqueue from different task threads. The writer holds out-of-order
//! transactions until gaps fill and group-commits contiguous ready transactions
//! in a single atomic storage batch without waiting when idle.

mod persistence;
mod workers;

use persistence::PreparedPersistence;
use workers::{WorkerGroup, Workers};

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use ahash::AHashMap;
use byteview::ByteView;
use flume::{Receiver, Sender};
use moor_common::threading::spawn_efficient;
use moor_var::{Obj, Var};
use parking_lot::Mutex;
use tracing::{error, warn};
use uuid::Uuid;

use crate::{
    DEFAULT_COMMIT_QUEUE_TIMEOUT, DEFAULT_COMMIT_QUEUE_WARN, PropertyKey, db_counters,
    provider::property_value_store::{
        PROPERTY_RECORD_KEY_BYTES, PreparedPropertyValueMutation, PreparedPropertyValueOp,
        PropertyValueChain, PropertyValueChainLimits, encode_full_record,
        encode_list_append_record, encode_property_value_record_key, load_property_value_chain,
        property_value_record_payload_bytes,
    },
    storage::{EngineSnapshot, StorageEngine, TableId},
    tx::{Error, Timestamp},
};
use moor_common::model::{WorldStateCountOp, WorldStateTimerOp};

#[cfg(test)]
use crate::provider::property_value_store::PROPERTY_VALUE_CHAIN_LIMITS;

/// A single operation to be written to the storage engine.
pub struct BatchOp {
    /// The storage table to write to.
    pub table: TableId,
    /// The operation type.
    pub op_type: BatchOpType,
    /// Logical source of the operation for slow-write diagnostics.
    pub source: BatchOpSource,
}

/// Logical source of a batch operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOpSource {
    Relation(&'static str),
    Property {
        relation: &'static str,
        object: Obj,
        uuid: Uuid,
    },
    Internal(&'static str),
}

impl std::fmt::Display for BatchOpSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Relation(relation) | Self::Internal(relation) => f.write_str(relation),
            Self::Property {
                relation,
                object,
                uuid,
            } => write!(f, "{relation} {object} ({uuid})"),
        }
    }
}

pub enum BatchOpType {
    Insert {
        key: ByteView,
        value: Box<dyn BatchValue>,
    },
    Delete {
        key: ByteView,
    },
    PropertyValue(PreparedPropertyValueOp),
}

/// Reusable serialization state owned by an encoding worker.
pub struct BatchEncoder {
    var_builder: planus::Builder,
}

impl BatchEncoder {
    pub(crate) fn new() -> Self {
        Self {
            var_builder: planus::Builder::new(),
        }
    }

    pub(crate) fn var_builder(&mut self) -> &mut planus::Builder {
        &mut self.var_builder
    }
}

/// Value hook used by the writer thread to produce serialized bytes.
pub trait BatchValue: Send {
    fn encode(
        self: Box<Self>,
        timestamp: Timestamp,
        encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error>;
}

struct EncodedBatchValue(ByteView);

impl BatchValue for EncodedBatchValue {
    fn encode(
        self: Box<Self>,
        _timestamp: Timestamp,
        _encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        Ok(self.0)
    }
}

/// A batch of operations from a single commit, spanning all relations.
pub struct CommitBatch {
    /// Contiguous version of the published world-state snapshot.
    pub version: u64,
    pub timestamp: Timestamp,
    pub operations: Vec<BatchOp>,
}

struct EncodedBatchOp {
    table: TableId,
    op_type: EncodedBatchOpType,
}

enum EncodedBatchOpType {
    Insert { key: ByteView, value: ByteView },
    Delete { key: ByteView },
    PropertyValue(EncodedPropertyValueOp),
}

struct EncodedPropertyValueOp {
    property: PropertyKey,
    mutation: EncodedPropertyValueMutation,
}

enum EncodedPropertyValueMutation {
    Replace {
        record: ByteView,
    },
    AppendList {
        record: ByteView,
        payload_bytes: usize,
        final_value: Var,
    },
    Delete,
}

struct EncodingStats {
    elapsed: Duration,
    encoded_bytes: usize,
    slowest: Option<(BatchOpSource, Duration, usize)>,
}

struct EncodedCommitBatch {
    version: u64,
    timestamp: Timestamp,
    operations: Vec<EncodedBatchOp>,
    encoding: EncodingStats,
}

struct EncodedBatchResult {
    version: u64,
    result: Result<EncodedCommitBatch, String>,
}

impl CommitBatch {
    #[allow(dead_code)]
    pub fn with_capacity(version: u64, timestamp: Timestamp, expected_operations: usize) -> Self {
        Self {
            version,
            timestamp,
            operations: Vec::with_capacity(expected_operations),
        }
    }

    pub fn insert(&mut self, table: TableId, key: impl Into<ByteView>, value: Box<dyn BatchValue>) {
        self.operations.push(BatchOp {
            table,
            op_type: BatchOpType::Insert {
                key: key.into(),
                value,
            },
            source: BatchOpSource::Internal("direct batch value"),
        });
    }

    pub fn insert_encoded(
        &mut self,
        table: TableId,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) {
        self.insert(table, key, Box::new(EncodedBatchValue(value.into())));
    }

    pub fn from_ops(version: u64, timestamp: Timestamp, operations: Vec<BatchOp>) -> Self {
        Self {
            version,
            timestamp,
            operations,
        }
    }
}

type SnapshotReply = oneshot::Sender<Result<Box<dyn EngineSnapshot>, String>>;

/// Message sent to the writer thread.
enum WriterMsg {
    /// Persist one complete published transaction.
    Commit(EncodedBatchResult),
    /// Confirm that the storage engine has committed through this publication version.
    Barrier {
        through_version: u64,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Return a cross-table snapshot after committing through this version.
    Snapshot {
        through_version: u64,
        reply: SnapshotReply,
    },
}

enum EncoderMsg {
    Commit {
        batch: CommitBatch,
        admission: CommitAdmission,
    },
    Stop,
}

enum RollupMsg {
    Encode {
        value: Var,
        timestamp: Timestamp,
        reply: oneshot::Sender<Result<RollupResult, String>>,
    },
    Stop,
}

struct RollupResult {
    record: ByteView,
    elapsed: Duration,
}

#[derive(Clone)]
struct RollupEncoder {
    sender: Sender<RollupMsg>,
}

impl RollupEncoder {
    fn encode(&self, value: Var, timestamp: Timestamp) -> Result<RollupResult, String> {
        let (reply, receiver) = oneshot::channel();
        self.sender
            .send(RollupMsg::Encode {
                value,
                timestamp,
                reply,
            })
            .map_err(|_| "property-value rollup encoder disconnected".to_string())?;
        receiver
            .recv()
            .map_err(|error| format!("property-value rollup encoder failed to reply: {error}"))?
    }
}

const RECEIVE_POLL_INTERVAL: Duration = Duration::from_millis(10);
const ENCODE_QUEUE_CAPACITY: usize = 1000;
const WRITER_QUEUE_CAPACITY: usize = 64;
const MAX_GROUP_COMMIT_BATCHES: usize = WRITER_QUEUE_CAPACITY;
const MAX_GROUP_COMMIT_OPS: usize = 8192;
const MAX_ENCODER_THREADS: usize = 8;
/// Upper bound on cached per-property append-chain states in `BatchWriter`.
/// On a cache miss, `load_property_value_chain` reconstructs the chain from that property's
/// prefix range in the storage engine.
const MAX_PROPERTY_VALUE_CHAIN_CACHE: usize = 65_536;

#[derive(Clone, Copy, Debug)]
struct CommitAdmissionPolicy {
    warn_after: Duration,
    timeout: Duration,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CommitAdmissionError {
    #[error("database commit queue remained full for {waited:?}")]
    Timeout { waited: Duration },
    #[error("database commit queue admission is unavailable")]
    Unavailable,
}

pub(crate) struct CommitAdmission {
    return_to: Sender<()>,
}

impl Drop for CommitAdmission {
    fn drop(&mut self) {
        let _ = self.return_to.try_send(());
    }
}

#[derive(Default)]
struct BackpressureEpisode {
    started_at: Option<Instant>,
    waiters: usize,
    rejected: usize,
    warned: bool,
}

struct CommitAdmissionGate {
    available: Receiver<()>,
    return_to: Sender<()>,
    capacity: usize,
    warn_after_nanos: AtomicU64,
    timeout_nanos: AtomicU64,
    episode: Mutex<BackpressureEpisode>,
}

/// An unfinished wait is abandoned, not counted as a timeout rejection.
/// Only admission and timeout contribute to the existing block-time counter.
struct AdmissionWait<'a> {
    gate: &'a CommitAdmissionGate,
    started_at: Instant,
    outcome: AdmissionWaitOutcome,
}

enum AdmissionWaitOutcome {
    Abandoned,
    Admitted(Duration),
    TimedOut(Duration),
    Disconnected,
}

impl AdmissionWait<'_> {
    fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn admitted(mut self) -> CommitAdmission {
        self.outcome = AdmissionWaitOutcome::Admitted(self.elapsed());
        self.gate.permit()
    }

    fn timed_out(mut self, waited: Duration) -> CommitAdmissionError {
        db_counters()
            .counters
            .inc(WorldStateCountOp::CommitQueueTimeout);
        self.outcome = AdmissionWaitOutcome::TimedOut(waited);
        CommitAdmissionError::Timeout { waited }
    }

    fn disconnected(mut self) -> CommitAdmissionError {
        self.outcome = AdmissionWaitOutcome::Disconnected;
        CommitAdmissionError::Unavailable
    }
}

impl Drop for AdmissionWait<'_> {
    fn drop(&mut self) {
        self.gate
            .finish_wait(matches!(self.outcome, AdmissionWaitOutcome::TimedOut(_)));
        if let AdmissionWaitOutcome::Admitted(waited) | AdmissionWaitOutcome::TimedOut(waited) =
            self.outcome
        {
            db_counters()
                .timers_rare
                .record_elapsed(WorldStateTimerOp::BatchWriterBackpressureBlock, waited);
        }
    }
}

impl CommitAdmissionGate {
    fn new(capacity: usize, policy: CommitAdmissionPolicy) -> Self {
        let (return_to, available) = flume::bounded(capacity);
        for _ in 0..capacity {
            return_to
                .send(())
                .expect("commit admission token channel must accept its initial capacity");
        }
        Self {
            available,
            return_to,
            capacity,
            warn_after_nanos: AtomicU64::new(Self::duration_nanos(policy.warn_after)),
            timeout_nanos: AtomicU64::new(Self::duration_nanos(policy.timeout)),
            episode: Mutex::new(BackpressureEpisode::default()),
        }
    }

    fn duration_nanos(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    }

    fn duration_from_nanos(nanos: u64) -> Duration {
        Duration::from_nanos(nanos)
    }

    fn set_policy(&self, warn_after: Duration, timeout: Duration) {
        self.warn_after_nanos
            .store(Self::duration_nanos(warn_after), Ordering::Release);
        self.timeout_nanos
            .store(Self::duration_nanos(timeout), Ordering::Release);
    }

    fn policy(&self) -> CommitAdmissionPolicy {
        CommitAdmissionPolicy {
            warn_after: Self::duration_from_nanos(self.warn_after_nanos.load(Ordering::Acquire)),
            timeout: Self::duration_from_nanos(self.timeout_nanos.load(Ordering::Acquire)),
        }
    }

    fn permit(&self) -> CommitAdmission {
        CommitAdmission {
            return_to: self.return_to.clone(),
        }
    }

    fn begin_wait(&self) -> AdmissionWait<'_> {
        let started_at = Instant::now();
        let mut episode = self.episode.lock();
        episode.waiters += 1;
        episode.started_at.get_or_insert_with(Instant::now);
        AdmissionWait {
            gate: self,
            started_at,
            outcome: AdmissionWaitOutcome::Abandoned,
        }
    }

    fn warn_if_needed(&self, transaction: Timestamp, waited: Duration) {
        let waiters = {
            let mut episode = self.episode.lock();
            if episode.warned {
                return;
            }
            episode.warned = true;
            episode.waiters
        };
        warn!(
            transaction = transaction.0,
            ?waited,
            waiters,
            queue_used = self.capacity.saturating_sub(self.available.len()),
            queue_capacity = self.capacity,
            "Database commit queue remains full"
        );
    }

    fn finish_wait(&self, rejected: bool) {
        let finished = {
            let mut episode = self.episode.lock();
            episode.waiters = episode.waiters.saturating_sub(1);
            if rejected {
                episode.rejected += 1;
            }
            if episode.waiters != 0 {
                return;
            }
            let result = episode
                .started_at
                .map(|started_at| (started_at.elapsed(), episode.rejected, episode.warned));
            *episode = BackpressureEpisode::default();
            result
        };
        if let Some((elapsed, rejected, true)) = finished {
            warn!(
                ?elapsed,
                rejected, "Database commit queue wait episode ended"
            );
        }
    }

    fn acquire(&self, transaction: Timestamp) -> Result<CommitAdmission, CommitAdmissionError> {
        match self.available.try_recv() {
            Ok(()) => return Ok(self.permit()),
            Err(flume::TryRecvError::Disconnected) => {
                return Err(CommitAdmissionError::Unavailable);
            }
            Err(flume::TryRecvError::Empty) => {}
        }

        db_counters()
            .counters
            .inc(WorldStateCountOp::BatchWriterBackpressure);
        let wait = self.begin_wait();

        loop {
            let policy = self.policy();
            let waited = wait.elapsed();
            if waited >= policy.timeout {
                self.warn_if_needed(transaction, waited);
                return Err(wait.timed_out(waited));
            }

            let until_warning = policy.warn_after.saturating_sub(waited);
            let until_timeout = policy.timeout.saturating_sub(waited);
            let wait_for = if until_warning.is_zero() {
                self.warn_if_needed(transaction, waited);
                until_timeout
            } else {
                until_warning.min(until_timeout)
            };

            match self.available.recv_timeout(wait_for) {
                Ok(()) => {
                    return Ok(wait.admitted());
                }
                Err(flume::RecvTimeoutError::Timeout) => {
                    let waited = wait.elapsed();
                    if waited >= policy.warn_after {
                        self.warn_if_needed(transaction, waited);
                    }
                }
                Err(flume::RecvTimeoutError::Disconnected) => {
                    return Err(wait.disconnected());
                }
            }
        }
    }
}

struct WriterState {
    waiting_batches: BTreeMap<u64, Result<EncodedCommitBatch, String>>,
    barrier_waiters: Vec<(u64, oneshot::Sender<Result<(), String>>)>,
    snapshot_waiters: Vec<(u64, SnapshotReply)>,
    next_version: u64,
    /// Lazy cache of per-property append-chain states (`Some(chain)` = live, `None` = known absent,
    /// missing key = uncached, loaded on demand from storage).
    property_value_chains: AHashMap<PropertyKey, Option<PropertyValueChain>>,
    property_value_limits: PropertyValueChainLimits,
}

struct WriterInit {
    property_value_chains: AHashMap<PropertyKey, PropertyValueChain>,
    property_value_limits: PropertyValueChainLimits,
    rollup_encoder: RollupEncoder,
}

impl WriterState {
    fn new(
        property_value_chains: AHashMap<PropertyKey, PropertyValueChain>,
        property_value_limits: PropertyValueChainLimits,
    ) -> Self {
        let property_value_chains = property_value_chains
            .into_iter()
            .take(MAX_PROPERTY_VALUE_CHAIN_CACHE)
            .map(|(property, chain)| (property, Some(chain)))
            .collect();
        Self {
            waiting_batches: BTreeMap::new(),
            barrier_waiters: Vec::new(),
            snapshot_waiters: Vec::new(),
            next_version: 1,
            property_value_chains,
            property_value_limits,
        }
    }

    fn add_batch(&mut self, batch: EncodedBatchResult) -> Result<(), String> {
        let version = batch.version;
        if version < self.next_version
            || self.waiting_batches.insert(version, batch.result).is_some()
        {
            return Err(format!("duplicate persistence batch for version {version}"));
        }
        Ok(())
    }
}

/// Background writer that commits published transactions to the storage engine in version order.
pub struct BatchWriter {
    sender: Sender<WriterMsg>,
    encoder_sender: Sender<EncoderMsg>,
    completed_version: Arc<AtomicU64>,
    admission: Arc<CommitAdmissionGate>,
    workers: Workers,
}

// If batch writes take longer than this, give a friendly warning to alert the user that something
// might be up in I/O land.
const WRITE_WARNING_DURATION: Duration = Duration::from_secs(5);
const ENCODE_WARNING_DURATION: Duration = Duration::from_secs(1);

impl BatchWriter {
    #[cfg(test)]
    pub(crate) fn new(engine: Arc<dyn StorageEngine>) -> Self {
        Self::with_property_value_state(engine, AHashMap::new(), PROPERTY_VALUE_CHAIN_LIMITS)
    }

    pub(crate) fn with_property_value_state(
        engine: Arc<dyn StorageEngine>,
        property_value_chains: AHashMap<PropertyKey, PropertyValueChain>,
        property_value_limits: PropertyValueChainLimits,
    ) -> Self {
        let kill_switch = Arc::new(AtomicBool::new(false));
        let completed_version = Arc::new(AtomicU64::new(0));
        let (sender, receiver) = flume::bounded::<WriterMsg>(WRITER_QUEUE_CAPACITY);
        let (encoder_sender, encoder_receiver) =
            flume::bounded::<EncoderMsg>(ENCODE_QUEUE_CAPACITY);
        let admission = Arc::new(CommitAdmissionGate::new(
            ENCODE_QUEUE_CAPACITY,
            CommitAdmissionPolicy {
                warn_after: DEFAULT_COMMIT_QUEUE_WARN,
                timeout: DEFAULT_COMMIT_QUEUE_TIMEOUT,
            },
        ));
        let (rollup_sender, rollup_receiver) = flume::bounded::<RollupMsg>(1);
        let mut workers = WorkerGroup::new(
            sender.clone(),
            encoder_sender.clone(),
            kill_switch.clone(),
            rollup_sender.clone(),
        );
        let rollup_handle = moor_common::threading::spawn_perf("moor-db-rollup-enc", move || {
            Self::rollup_encoder_loop(rollup_receiver)
        })
        .expect("failed to spawn property-value rollup encoder thread");
        workers.set_rollup(rollup_handle);
        let rollup_encoder = RollupEncoder {
            sender: rollup_sender.clone(),
        };

        let ks = kill_switch.clone();
        let completed = completed_version.clone();

        let join_handle = spawn_efficient("moor-batch-writer", move || {
            Self::writer_loop(
                engine,
                receiver,
                ks,
                completed,
                WriterInit {
                    property_value_chains,
                    property_value_limits,
                    rollup_encoder,
                },
            )
        })
        .expect("failed to spawn batch writer thread");
        workers.set_writer(join_handle);

        let encoder_count = Self::encoder_thread_count();
        for index in 0..encoder_count {
            let receiver = encoder_receiver.clone();
            let sender = sender.clone();
            let handle =
                moor_common::threading::spawn_perf(format!("moor-db-enc-{index}"), move || {
                    Self::encoder_loop(receiver, sender)
                })
                .expect("failed to spawn batch encoder thread");
            workers.add_encoder(handle);
        }

        Self {
            sender,
            encoder_sender,
            completed_version,
            admission,
            workers: Workers::new(workers),
        }
    }

    fn encoder_thread_count() -> usize {
        std::thread::available_parallelism()
            .map(|cores| cores.get().div_ceil(8).clamp(1, MAX_ENCODER_THREADS))
            .unwrap_or(1)
    }

    fn encoder_loop(
        receiver: Receiver<EncoderMsg>,
        sender: Sender<WriterMsg>,
    ) -> Result<(), String> {
        let mut encoder = BatchEncoder::new();
        loop {
            let msg = receiver
                .recv()
                .map_err(|_| "batch encoder channel disconnected".to_string())?;
            let EncoderMsg::Commit { batch, admission } = msg else {
                return Ok(());
            };
            drop(admission);

            let encoded = Self::encode_batch(batch, &mut encoder);
            sender
                .send(WriterMsg::Commit(encoded))
                .map_err(|_| "batch writer channel disconnected".to_string())?;
        }
    }

    fn rollup_encoder_loop(receiver: Receiver<RollupMsg>) -> Result<(), String> {
        let mut encoder = BatchEncoder::new();
        loop {
            let msg = receiver
                .recv()
                .map_err(|_| "property-value rollup encoder channel disconnected".to_string())?;
            let RollupMsg::Encode {
                value,
                timestamp,
                reply,
            } = msg
            else {
                return Ok(());
            };

            let start = Instant::now();
            let result = encode_full_record(encoder.var_builder(), &value, timestamp)
                .map(|record| RollupResult {
                    record,
                    elapsed: start.elapsed(),
                })
                .map_err(|error| format!("failed to encode property-value rollup: {error}"));
            reply.send(result).ok();
        }
    }

    fn writer_loop(
        engine: Arc<dyn StorageEngine>,
        receiver: Receiver<WriterMsg>,
        kill_switch: Arc<AtomicBool>,
        completed_version: Arc<AtomicU64>,
        init: WriterInit,
    ) -> Result<(), String> {
        let result = Self::run_writer(engine, receiver, kill_switch, completed_version, init);
        if let Err(error) = &result {
            error!("Batch writer failed: {error}");
            #[cfg(not(test))]
            moor_common::util::signal_fatal_db_error("batch writer", error);
        }
        result
    }

    fn run_writer(
        engine: Arc<dyn StorageEngine>,
        receiver: Receiver<WriterMsg>,
        kill_switch: Arc<AtomicBool>,
        completed_version: Arc<AtomicU64>,
        init: WriterInit,
    ) -> Result<(), String> {
        let WriterInit {
            property_value_chains,
            property_value_limits,
            rollup_encoder,
        } = init;
        let mut state = WriterState::new(property_value_chains, property_value_limits);

        loop {
            if kill_switch.load(Ordering::Relaxed) {
                while let Ok(msg) = receiver.try_recv() {
                    Self::handle_message(
                        engine.as_ref(),
                        msg,
                        &mut state,
                        completed_version.load(Ordering::Acquire),
                    )?;
                }
                Self::persist_ready(
                    engine.as_ref(),
                    &mut state,
                    &completed_version,
                    &rollup_encoder,
                )?;

                if !state.waiting_batches.is_empty() {
                    let error = format!(
                        "batch writer stopped with a gap before version {}",
                        state.next_version
                    );
                    Self::fail_waiters(&mut state, &error);
                    return Err(error);
                }

                Self::reply_ready_barriers(&mut state, completed_version.load(Ordering::Acquire));
                Self::reply_ready_snapshots(
                    engine.as_ref(),
                    &mut state,
                    completed_version.load(Ordering::Acquire),
                );
                return Ok(());
            }

            match receiver.recv_timeout(RECEIVE_POLL_INTERVAL) {
                Ok(msg) => {
                    Self::handle_message(
                        engine.as_ref(),
                        msg,
                        &mut state,
                        completed_version.load(Ordering::Acquire),
                    )?;
                    // Drain any already-buffered messages without blocking so contiguous ready
                    // batches can share one atomic storage commit under write pressure.
                    let mut drained = 1usize;
                    while drained < MAX_GROUP_COMMIT_BATCHES {
                        match receiver.try_recv() {
                            Ok(msg) => {
                                Self::handle_message(
                                    engine.as_ref(),
                                    msg,
                                    &mut state,
                                    completed_version.load(Ordering::Acquire),
                                )?;
                                drained += 1;
                            }
                            Err(_) => break,
                        }
                    }
                    Self::persist_ready(
                        engine.as_ref(),
                        &mut state,
                        &completed_version,
                        &rollup_encoder,
                    )?;
                }
                Err(flume::RecvTimeoutError::Timeout) => {}
                Err(flume::RecvTimeoutError::Disconnected) => {
                    let error = "batch writer channel disconnected".to_string();
                    Self::fail_waiters(&mut state, &error);
                    return Err(error);
                }
            }
        }
    }

    fn handle_message(
        engine: &dyn StorageEngine,
        msg: WriterMsg,
        state: &mut WriterState,
        completed_version: u64,
    ) -> Result<(), String> {
        match msg {
            WriterMsg::Commit(batch) => state.add_batch(batch),
            WriterMsg::Barrier {
                through_version,
                reply,
            } => {
                if through_version <= completed_version {
                    reply.send(Ok(())).ok();
                } else {
                    state.barrier_waiters.push((through_version, reply));
                }
                Ok(())
            }
            WriterMsg::Snapshot {
                through_version,
                reply,
            } => {
                if through_version <= completed_version {
                    reply
                        .send(engine.snapshot().map_err(|error| error.to_string()))
                        .ok();
                } else {
                    state.snapshot_waiters.push((through_version, reply));
                }
                Ok(())
            }
        }
    }

    fn persist_ready(
        engine: &dyn StorageEngine,
        state: &mut WriterState,
        completed_version: &AtomicU64,
        rollup_encoder: &RollupEncoder,
    ) -> Result<(), String> {
        loop {
            let mut group = Vec::new();
            let mut group_ops = 0usize;
            let mut cursor = state.next_version;

            while group.len() < MAX_GROUP_COMMIT_BATCHES {
                match state.waiting_batches.get(&cursor) {
                    Some(Ok(_)) => {
                        let Ok(batch) = state.waiting_batches.remove(&cursor).unwrap() else {
                            unreachable!("checked Ok above");
                        };
                        group_ops += batch.operations.len();
                        group.push(batch);
                        cursor += 1;
                        if group_ops >= MAX_GROUP_COMMIT_OPS {
                            break;
                        }
                    }
                    Some(Err(_)) => {
                        if group.is_empty() {
                            let Err(error) = state.waiting_batches.remove(&cursor).unwrap() else {
                                unreachable!("checked Err above");
                            };
                            Self::fail_waiters(state, &error);
                            return Err(error);
                        }
                        // Commit the valid prefix first so completed_version reflects every
                        // contiguous valid transaction before reporting the encoding error.
                        break;
                    }
                    None => break,
                }
            }

            if group.is_empty() {
                return Ok(());
            }

            let result = PreparedPersistence::prepare_group(engine, group, state, rollup_encoder)
                .and_then(PreparedPersistence::commit)
                .map(|persisted| persisted.complete(completed_version));
            if let Err(error) = result {
                Self::fail_waiters(state, &error);
                return Err(error);
            }
        }
    }

    fn encode_batch(batch: CommitBatch, encoder: &mut BatchEncoder) -> EncodedBatchResult {
        let version = batch.version;
        let result = (|| {
            let CommitBatch {
                version,
                timestamp,
                operations,
            } = batch;
            let start = Instant::now();
            let mut encoded_bytes = 0usize;
            let mut slowest = None;
            let mut encoded_operations = Vec::with_capacity(operations.len());

            for op in operations {
                let BatchOp {
                    table,
                    op_type,
                    source,
                } = op;
                let op_type = match op_type {
                    BatchOpType::Insert { key, value } => {
                        let op_start = Instant::now();
                        let value = value
                            .encode(timestamp, encoder)
                            .map_err(|error| format!("failed to encode batch value: {error}"))?;
                        let elapsed = op_start.elapsed();
                        let bytes = key.len() + value.len();
                        encoded_bytes += bytes;
                        if slowest
                            .as_ref()
                            .is_none_or(|(_, slowest_elapsed, _)| elapsed > *slowest_elapsed)
                        {
                            slowest = Some((source, elapsed, bytes));
                        }
                        EncodedBatchOpType::Insert { key, value }
                    }
                    BatchOpType::Delete { key } => {
                        encoded_bytes += key.len();
                        EncodedBatchOpType::Delete { key }
                    }
                    BatchOpType::PropertyValue(prepared) => {
                        let op_start = Instant::now();
                        let PreparedPropertyValueOp { property, mutation } = prepared;
                        let mutation = match mutation {
                            PreparedPropertyValueMutation::Replace { value } => {
                                let record =
                                    encode_full_record(encoder.var_builder(), &value, timestamp)
                                        .map_err(|error| {
                                            format!(
                                                "failed to encode complete property value: {error}"
                                            )
                                        })?;
                                db_counters().counters.add(
                                    WorldStateCountOp::PropertyValueFullEncodedBytes,
                                    isize::try_from(record.len()).unwrap_or(isize::MAX),
                                );
                                EncodedPropertyValueMutation::Replace { record }
                            }
                            PreparedPropertyValueMutation::AppendList {
                                suffix,
                                final_value,
                            } => {
                                let record = encode_list_append_record(
                                    encoder.var_builder(),
                                    &suffix,
                                    timestamp,
                                )
                                .map_err(|error| {
                                    format!("failed to encode property list append: {error}")
                                })?;
                                let payload_bytes = property_value_record_payload_bytes(&record)
                                    .map_err(|error| {
                                        format!(
                                            "failed to inspect encoded property list append: {error}"
                                        )
                                    })?;
                                db_counters().counters.add(
                                    WorldStateCountOp::PropertyValueAppendEncodedBytes,
                                    isize::try_from(record.len()).unwrap_or(isize::MAX),
                                );
                                EncodedPropertyValueMutation::AppendList {
                                    record,
                                    payload_bytes,
                                    final_value,
                                }
                            }
                            PreparedPropertyValueMutation::Delete => {
                                EncodedPropertyValueMutation::Delete
                            }
                        };
                        let elapsed = op_start.elapsed();
                        let bytes = match &mutation {
                            EncodedPropertyValueMutation::Replace { record }
                            | EncodedPropertyValueMutation::AppendList { record, .. } => {
                                PROPERTY_RECORD_KEY_BYTES + record.len()
                            }
                            EncodedPropertyValueMutation::Delete => PROPERTY_RECORD_KEY_BYTES,
                        };
                        encoded_bytes += bytes;
                        if slowest
                            .as_ref()
                            .is_none_or(|(_, slowest_elapsed, _)| elapsed > *slowest_elapsed)
                        {
                            slowest = Some((source, elapsed, bytes));
                        }
                        EncodedBatchOpType::PropertyValue(EncodedPropertyValueOp {
                            property,
                            mutation,
                        })
                    }
                };
                encoded_operations.push(EncodedBatchOp { table, op_type });
            }

            let elapsed = start.elapsed();
            db_counters()
                .timers_rare
                .record_elapsed(WorldStateTimerOp::BatchWriterEncode, elapsed);

            Ok(EncodedCommitBatch {
                version,
                timestamp,
                operations: encoded_operations,
                encoding: EncodingStats {
                    elapsed,
                    encoded_bytes,
                    slowest,
                },
            })
        })();

        EncodedBatchResult { version, result }
    }

    fn reply_ready_barriers(state: &mut WriterState, completed_version: u64) {
        let mut pending = Vec::with_capacity(state.barrier_waiters.len());
        for (version, reply) in state.barrier_waiters.drain(..) {
            if version <= completed_version {
                reply.send(Ok(())).ok();
            } else {
                pending.push((version, reply));
            }
        }
        state.barrier_waiters = pending;
    }

    fn reply_ready_snapshots(
        engine: &dyn StorageEngine,
        state: &mut WriterState,
        completed_version: u64,
    ) {
        let mut pending = Vec::with_capacity(state.snapshot_waiters.len());
        for (version, reply) in state.snapshot_waiters.drain(..) {
            if version <= completed_version {
                reply
                    .send(engine.snapshot().map_err(|error| error.to_string()))
                    .ok();
            } else {
                pending.push((version, reply));
            }
        }
        state.snapshot_waiters = pending;
    }

    fn fail_waiters(state: &mut WriterState, detail: &str) {
        for (_, reply) in state.barrier_waiters.drain(..) {
            reply.send(Err(detail.to_string())).ok();
        }
        for (_, reply) in state.snapshot_waiters.drain(..) {
            reply.send(Err(detail.to_string())).ok();
        }
    }

    pub(crate) fn admit_commit(
        &self,
        transaction: Timestamp,
    ) -> Result<CommitAdmission, CommitAdmissionError> {
        self.admission.acquire(transaction)
    }

    pub(crate) fn set_commit_queue_policy(&self, warn_after: Duration, timeout: Duration) {
        self.admission.set_policy(warn_after, timeout);
    }

    #[cfg(test)]
    pub(crate) fn hold_all_admission(&self) -> Vec<CommitAdmission> {
        (0..self.admission.capacity)
            .map(|index| {
                self.admit_commit(Timestamp(index as u64))
                    .expect("test should be able to reserve the configured admission capacity")
            })
            .collect()
    }

    pub fn write(&self, batch: CommitBatch, admission: CommitAdmission) -> Result<(), String> {
        self.encoder_sender
            .try_send(EncoderMsg::Commit { batch, admission })
            .map_err(|error| match error {
                flume::TrySendError::Full(_) => {
                    "batch encoder queue full after admission was reserved".to_string()
                }
                flume::TrySendError::Disconnected(_) => {
                    "batch encoder channel disconnected".to_string()
                }
            })
    }

    pub fn completed_version(&self) -> u64 {
        self.completed_version.load(Ordering::Acquire)
    }

    pub(crate) fn completed_version_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.completed_version)
    }

    /// Wait until the storage engine has accepted every transaction through `through_version`.
    ///
    /// This does not request an fsync or wait for engine maintenance.
    pub fn wait_for_version(&self, through_version: u64) -> Result<(), String> {
        let (reply, receiver) = oneshot::channel();
        self.sender
            .send(WriterMsg::Barrier {
                through_version,
                reply,
            })
            .map_err(|_| "batch writer channel disconnected".to_string())?;
        receiver.recv().map_err(|error| {
            format!("failed waiting for storage through version {through_version}: {error}")
        })?
    }

    pub(crate) fn snapshot(
        &self,
        through_version: u64,
        timeout: Duration,
    ) -> Result<Box<dyn EngineSnapshot>, String> {
        let (reply, receiver) = oneshot::channel();
        let msg = WriterMsg::Snapshot {
            through_version,
            reply,
        };
        self.sender
            .send(msg)
            .map_err(|_| "batch writer channel disconnected".to_string())?;
        receiver.recv_timeout(timeout).map_err(|error| {
            format!(
                "timed out waiting for storage snapshot through version {through_version}: {error}"
            )
        })?
    }

    pub fn stop(&self) -> Result<(), String> {
        self.workers.stop()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        StorageMaintenanceStats, TableConfig,
        provider::property_value_store::{
            PropertyValueReconstructor, encode_property_value_record_key,
        },
        storage::{CommitStats, CompactionOutcome, KeyRange, KvIter, WriteOp, open_engine},
    };
    use moor_var::{List, v_int, v_list};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    fn test_engine() -> (tempfile::TempDir, Arc<dyn StorageEngine>) {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path().join("writer.db");
        let engine = open_engine(&path, &crate::DatabaseConfig::for_test()).unwrap();
        (tempdir, engine)
    }

    fn encoded_batch(version: u64, table: TableId, key: &[u8], value: &[u8]) -> CommitBatch {
        let mut batch = CommitBatch::with_capacity(version, Timestamp(version), 1);
        batch.insert_encoded(table, key.to_vec(), value.to_vec());
        batch
    }

    fn write(writer: &BatchWriter, batch: CommitBatch) -> Result<(), String> {
        let admission = writer
            .admit_commit(batch.timestamp)
            .map_err(|error| error.to_string())?;
        writer.write(batch, admission)
    }

    struct CountingEngine {
        inner: Arc<dyn StorageEngine>,
        commits: Arc<AtomicUsize>,
    }

    impl StorageEngine for CountingEngine {
        fn open_table(&self, name: &'static str, options: &TableConfig) -> Result<TableId, Error> {
            self.inner.open_table(name, options)
        }
        fn table_exists(&self, name: &str) -> bool {
            self.inner.table_exists(name)
        }
        fn table_count(&self) -> usize {
            self.inner.table_count()
        }
        fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
            self.inner.get(table, key)
        }
        fn range<'a>(
            &'a self,
            table: TableId,
            bounds: KeyRange,
        ) -> Result<Box<dyn KvIter + 'a>, Error> {
            self.inner.range(table, bounds)
        }
        fn commit(&self, ops: &mut dyn Iterator<Item = WriteOp>) -> Result<CommitStats, Error> {
            self.commits.fetch_add(1, Ordering::AcqRel);
            self.inner.commit(ops)
        }
        fn sync(&self) -> Result<(), Error> {
            self.inner.sync()
        }
        fn snapshot(&self) -> Result<Box<dyn EngineSnapshot>, Error> {
            self.inner.snapshot()
        }
        fn disk_bytes(&self) -> u64 {
            self.inner.disk_bytes()
        }
        fn storage_paths(&self) -> Vec<PathBuf> {
            self.inner.storage_paths()
        }
        fn maintenance_stats(&self) -> Option<StorageMaintenanceStats> {
            self.inner.maintenance_stats()
        }
        fn compact(&self, table: TableId) -> Result<CompactionOutcome, Error> {
            self.inner.compact(table)
        }
    }

    #[test]
    fn admission_wait_guards_close_overlapping_and_abandoned_episodes() {
        let gate = CommitAdmissionGate::new(
            1,
            CommitAdmissionPolicy {
                warn_after: Duration::from_secs(1),
                timeout: Duration::from_secs(2),
            },
        );
        let last = gate.begin_wait();
        let timed_out = gate.begin_wait();
        let disconnected = gate.begin_wait();
        gate.warn_if_needed(Timestamp(1), Duration::from_secs(1));
        assert!(matches!(
            timed_out.timed_out(Duration::from_secs(2)),
            CommitAdmissionError::Timeout { .. }
        ));
        assert!(matches!(
            disconnected.disconnected(),
            CommitAdmissionError::Unavailable
        ));
        {
            let episode = gate.episode.lock();
            assert_eq!(episode.waiters, 1);
            assert_eq!(episode.rejected, 1);
            assert!(episode.warned);
        }
        // Unwinding also drops a registered wait, without adding a rejection.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _wait = gate.begin_wait();
            panic!("abandon admission");
        }));
        assert!(result.is_err());
        assert_eq!(gate.episode.lock().waiters, 1);
        assert_eq!(gate.episode.lock().rejected, 1);
        drop(last);
        let episode = gate.episode.lock();
        assert_eq!(episode.waiters, 0);
        assert_eq!(episode.rejected, 0);
        assert!(!episode.warned);
        assert!(episode.started_at.is_none());
    }

    #[test]
    fn successful_slow_admission_closes_its_episode_and_returns_permit() {
        let gate = Arc::new(CommitAdmissionGate::new(
            1,
            CommitAdmissionPolicy {
                warn_after: Duration::from_secs(1),
                timeout: Duration::from_secs(5),
            },
        ));
        let held = gate.acquire(Timestamp(1)).unwrap();
        let waiter = {
            let gate = gate.clone();
            std::thread::spawn(move || gate.acquire(Timestamp(2)).unwrap())
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while gate.episode.lock().waiters == 0 {
            assert!(Instant::now() < deadline, "waiter did not enter admission");
            std::thread::yield_now();
        }
        drop(held);
        let admitted = waiter.join().unwrap();
        assert_eq!(gate.episode.lock().waiters, 0);
        assert!(gate.episode.lock().started_at.is_none());
        assert!(gate.available.is_empty());
        drop(admitted);
        assert_eq!(gate.available.len(), 1);
    }

    #[test]
    fn admission_times_out_and_recovers_without_waiting_forever() {
        let gate = CommitAdmissionGate::new(
            1,
            CommitAdmissionPolicy {
                warn_after: Duration::from_millis(1),
                timeout: Duration::from_millis(10),
            },
        );
        let held = gate.acquire(Timestamp(1)).unwrap();

        let error = match gate.acquire(Timestamp(2)) {
            Ok(_) => panic!("admission unexpectedly succeeded while its only permit was held"),
            Err(error) => error,
        };
        assert!(matches!(error, CommitAdmissionError::Timeout { .. }));
        assert_eq!(gate.episode.lock().waiters, 0);
        assert!(gate.episode.lock().started_at.is_none());

        drop(held);
        assert!(gate.acquire(Timestamp(3)).is_ok());
    }

    fn property_batch(
        version: u64,
        table: TableId,
        property: &PropertyKey,
        mutation: PreparedPropertyValueMutation,
    ) -> CommitBatch {
        CommitBatch::from_ops(
            version,
            Timestamp(version),
            vec![BatchOp {
                table,
                op_type: BatchOpType::PropertyValue(PreparedPropertyValueOp {
                    property: property.clone(),
                    mutation,
                }),
                source: BatchOpSource::Property {
                    relation: "object_propvalues",
                    object: property.obj(),
                    uuid: property.uuid(),
                },
            }],
        )
    }

    #[test]
    fn transaction_is_committed_before_snapshot() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine);

        write(&writer, encoded_batch(1, table, b"key", b"value")).unwrap();
        let snapshot = writer.snapshot(1, Duration::from_secs(1)).unwrap();

        assert_eq!(writer.completed_version(), 1);
        assert_eq!(
            snapshot.get(table, b"key").unwrap().as_deref(),
            Some(&b"value"[..])
        );
    }

    #[test]
    fn persistence_barrier_waits_for_transaction() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine.clone());

        write(&writer, encoded_batch(1, table, b"key", b"value")).unwrap();
        writer.wait_for_version(1).unwrap();

        assert_eq!(writer.completed_version(), 1);
        assert_eq!(
            engine.get(table, b"key").unwrap().as_deref(),
            Some(&b"value"[..])
        );
    }

    #[test]
    fn publication_versions_are_persisted_in_order() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine);

        write(&writer, encoded_batch(2, table, b"key", b"newer")).unwrap();
        assert_eq!(writer.completed_version(), 0);

        write(&writer, encoded_batch(1, table, b"key", b"older")).unwrap();
        let snapshot = writer.snapshot(2, Duration::from_secs(1)).unwrap();

        assert_eq!(
            snapshot.get(table, b"key").unwrap().as_deref(),
            Some(&b"newer"[..])
        );
    }

    #[test]
    fn missing_version_fails_shutdown_without_completing_waiters() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine.clone());
        write(&writer, encoded_batch(2, table, b"key", b"later")).unwrap();
        let (reply, receiver) = oneshot::channel();
        writer
            .sender
            .send(WriterMsg::Barrier {
                through_version: 2,
                reply,
            })
            .unwrap();
        assert!(writer.stop().unwrap_err().contains("gap before version 1"));
        assert!(
            receiver
                .recv()
                .unwrap()
                .unwrap_err()
                .contains("gap before version 1")
        );
        assert_eq!(writer.completed_version(), 0);
        assert!(engine.get(table, b"key").unwrap().is_none());
    }

    #[test]
    fn duplicate_batches_are_rejected_before_and_after_persistence() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let mut state = WriterState::new(AHashMap::new(), PROPERTY_VALUE_CHAIN_LIMITS);
        let mut encoder = BatchEncoder::new();
        let batch = || encoded_batch(2, table, b"key", b"value");
        state
            .add_batch(BatchWriter::encode_batch(batch(), &mut encoder))
            .unwrap();
        assert!(
            state
                .add_batch(BatchWriter::encode_batch(batch(), &mut encoder))
                .unwrap_err()
                .contains("duplicate persistence batch")
        );
        assert_eq!(state.next_version, 1);
        let (sender, _receiver) = flume::bounded(1);
        let completed = AtomicU64::new(0);
        state
            .add_batch(BatchWriter::encode_batch(
                encoded_batch(1, table, b"key", b"first"),
                &mut encoder,
            ))
            .unwrap();
        BatchWriter::persist_ready(
            engine.as_ref(),
            &mut state,
            &completed,
            &RollupEncoder { sender },
        )
        .unwrap();
        let duplicate =
            BatchWriter::encode_batch(encoded_batch(1, table, b"key", b"wrong"), &mut encoder);
        assert!(
            state
                .add_batch(duplicate)
                .unwrap_err()
                .contains("duplicate persistence batch")
        );
        assert_eq!(completed.load(Ordering::Acquire), 2);
        assert_eq!(
            engine.get(table, b"key").unwrap().unwrap().as_ref(),
            b"value"
        );
    }

    #[test]
    fn drop_drains_pending_writes_and_stop_is_repeatable() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        {
            let writer = BatchWriter::new(engine.clone());
            for version in (1..=32).rev() {
                write(
                    &writer,
                    encoded_batch(version, table, b"key", &version.to_be_bytes()),
                )
                .unwrap();
            }
        }
        assert_eq!(
            engine.get(table, b"key").unwrap().unwrap().as_ref(),
            &32_u64.to_be_bytes()
        );
        let writer = Arc::new(BatchWriter::new(engine));
        let other = writer.clone();
        let stop = std::thread::spawn(move || other.stop());
        writer.stop().unwrap();
        stop.join().unwrap().unwrap();
        writer.stop().unwrap();
    }

    #[test]
    fn sequential_transactions_commit_without_waiting_and_ready_batches_group_commit() {
        let (_tempdir, inner) = test_engine();
        let commits = Arc::new(AtomicUsize::new(0));
        let engine: Arc<dyn StorageEngine> = Arc::new(CountingEngine {
            inner,
            commits: commits.clone(),
        });
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine);

        // Two transactions separated by a barrier commit immediately without waiting for a group.
        write(&writer, encoded_batch(1, table, b"key", b"first")).unwrap();
        writer.wait_for_version(1).unwrap();
        assert_eq!(commits.load(Ordering::Acquire), 1);

        write(&writer, encoded_batch(2, table, b"key", b"second")).unwrap();
        let snapshot = writer.snapshot(2, Duration::from_secs(1)).unwrap();
        assert_eq!(commits.load(Ordering::Acquire), 2);
        assert_eq!(
            snapshot.get(table, b"key").unwrap().as_deref(),
            Some(&b"second"[..])
        );

        // Out-of-order batches 4 and 5 wait until 3 arrives, then all three commit cleanly.
        write(&writer, encoded_batch(5, table, b"key", b"fifth")).unwrap();
        write(&writer, encoded_batch(4, table, b"key", b"fourth")).unwrap();
        write(&writer, encoded_batch(3, table, b"key", b"third")).unwrap();
        let snapshot = writer.snapshot(5, Duration::from_secs(1)).unwrap();
        assert_eq!(
            snapshot.get(table, b"key").unwrap().as_deref(),
            Some(&b"fifth"[..])
        );
        assert!(commits.load(Ordering::Acquire) <= 5);
        writer.stop().unwrap();
    }

    #[test]
    fn group_commit_coalesces_duplicate_keys_and_property_value_chains() {
        let (_tempdir, inner) = test_engine();
        let commits = Arc::new(AtomicUsize::new(0));
        let engine: Arc<dyn StorageEngine> = Arc::new(CountingEngine {
            inner,
            commits: commits.clone(),
        });
        let kv_table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let prop_table = engine
            .open_table("object_propvalues", &TableConfig::default())
            .unwrap();
        let property = PropertyKey::new(&Obj::mk_id(7), Uuid::from_u128(99));
        let mut state = WriterState::new(AHashMap::new(), PROPERTY_VALUE_CHAIN_LIMITS);
        let mut encoder = BatchEncoder::new();
        let (rollup_tx, _rollup_rx) = flume::bounded(1);
        let rollup = RollupEncoder { sender: rollup_tx };
        let completed = AtomicU64::new(0);

        // Seed version 1 so version 1's property record exists on disk before the group.
        let seed_prop = property_batch(
            1,
            prop_table,
            &property,
            PreparedPropertyValueMutation::Replace {
                value: v_list(&[v_int(1)]),
            },
        );
        state
            .add_batch(BatchWriter::encode_batch(seed_prop, &mut encoder))
            .unwrap();
        BatchWriter::persist_ready(engine.as_ref(), &mut state, &completed, &rollup).unwrap();
        assert_eq!(commits.load(Ordering::Acquire), 1);
        assert_eq!(completed.load(Ordering::Acquire), 1);

        // Queue versions 2..=5 together:
        // - v2: kv("k") = "v2", prop AppendList([2]) (record_version 2)
        // - v3: kv("k") = "v3", prop Replace([10]) (record_version 3, eliding fresh v2 and deleting v1)
        // - v4: kv("k") deleted, prop AppendList([20]) (record_version 4)
        // - v5: kv("k") = "v5"
        let mut b2 = property_batch(
            2,
            prop_table,
            &property,
            PreparedPropertyValueMutation::AppendList {
                suffix: List::mk_list(&[v_int(2)]),
                final_value: v_list(&[v_int(1), v_int(2)]),
            },
        );
        b2.insert_encoded(kv_table, b"k".to_vec(), b"v2".to_vec());

        let mut b3 = property_batch(
            3,
            prop_table,
            &property,
            PreparedPropertyValueMutation::Replace {
                value: v_list(&[v_int(10)]),
            },
        );
        b3.insert_encoded(kv_table, b"k".to_vec(), b"v3".to_vec());

        let mut b4 = property_batch(
            4,
            prop_table,
            &property,
            PreparedPropertyValueMutation::AppendList {
                suffix: List::mk_list(&[v_int(20)]),
                final_value: v_list(&[v_int(10), v_int(20)]),
            },
        );
        b4.operations.push(BatchOp {
            table: kv_table,
            op_type: BatchOpType::Delete {
                key: ByteView::from(&b"k"[..]),
            },
            source: BatchOpSource::Internal("test delete"),
        });

        let b5 = encoded_batch(5, kv_table, b"k", b"v5");

        for batch in [b2, b3, b4, b5] {
            state
                .add_batch(BatchWriter::encode_batch(batch, &mut encoder))
                .unwrap();
        }

        BatchWriter::persist_ready(engine.as_ref(), &mut state, &completed, &rollup).unwrap();
        // All four contiguous versions committed in a single storage commit!
        assert_eq!(commits.load(Ordering::Acquire), 2);
        assert_eq!(completed.load(Ordering::Acquire), 5);
        assert_eq!(state.next_version, 6);
        assert_eq!(
            engine.get(kv_table, b"k").unwrap().as_deref(),
            Some(&b"v5"[..])
        );
        // Old record v1 and superseded in-group record v2 must not exist on disk.
        assert!(
            engine
                .get(prop_table, &encode_property_value_record_key(&property, 1))
                .unwrap()
                .is_none()
        );
        assert!(
            engine
                .get(prop_table, &encode_property_value_record_key(&property, 2))
                .unwrap()
                .is_none()
        );
        // Surviving records v3 (full [10]) and v4 (append [20]) reconstruct [10, 20].
        let r3 = engine
            .get(prop_table, &encode_property_value_record_key(&property, 3))
            .unwrap()
            .expect("v3 full record");
        let r4 = engine
            .get(prop_table, &encode_property_value_record_key(&property, 4))
            .unwrap()
            .expect("v4 append record");
        let mut reconstructor = PropertyValueReconstructor::new(PROPERTY_VALUE_CHAIN_LIMITS);
        reconstructor.push(3, &r3).unwrap();
        reconstructor.push(4, &r4).unwrap();
        let reconstructed = reconstructor.finish().unwrap();
        assert_eq!(reconstructed.value, v_list(&[v_int(10), v_int(20)]));
    }

    #[test]
    fn one_batch_updates_multiple_relations_before_snapshot() {
        let (_tempdir, engine) = test_engine();
        let first = engine.open_table("first", &TableConfig::default()).unwrap();
        let second = engine
            .open_table("second", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine);
        let mut batch = CommitBatch::with_capacity(1, Timestamp(1), 2);
        batch.insert_encoded(first, b"key".to_vec(), b"first".to_vec());
        batch.insert_encoded(second, b"key".to_vec(), b"second".to_vec());

        write(&writer, batch).unwrap();
        let snapshot = writer.snapshot(1, Duration::from_secs(1)).unwrap();

        assert_eq!(
            snapshot.get(first, b"key").unwrap().as_deref(),
            Some(&b"first"[..])
        );
        assert_eq!(
            snapshot.get(second, b"key").unwrap().as_deref(),
            Some(&b"second"[..])
        );
    }

    #[test]
    fn property_appends_roll_up_in_publication_order() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("object_propvalues", &TableConfig::default())
            .unwrap();
        let limits = PropertyValueChainLimits::new(2, usize::MAX);
        let writer = BatchWriter::with_property_value_state(engine, AHashMap::new(), limits);
        let property = PropertyKey::new(&Obj::mk_id(42), Uuid::from_u128(7));

        write(
            &writer,
            property_batch(
                2,
                table,
                &property,
                PreparedPropertyValueMutation::AppendList {
                    suffix: List::mk_list(&[v_int(2)]),
                    final_value: v_list(&[v_int(1), v_int(2)]),
                },
            ),
        )
        .unwrap();
        write(
            &writer,
            property_batch(
                1,
                table,
                &property,
                PreparedPropertyValueMutation::Replace {
                    value: v_list(&[v_int(1)]),
                },
            ),
        )
        .unwrap();

        let before_rollup = writer.snapshot(2, Duration::from_secs(2)).unwrap();
        let full_record = before_rollup
            .get(table, &encode_property_value_record_key(&property, 1))
            .unwrap()
            .expect("complete record");
        let append_record = before_rollup
            .get(table, &encode_property_value_record_key(&property, 2))
            .unwrap()
            .expect("append record");
        let mut reconstructor = PropertyValueReconstructor::new(limits);
        reconstructor.push(1, &full_record).unwrap();
        reconstructor.push(2, &append_record).unwrap();
        let reconstructed = reconstructor.finish().unwrap();
        assert_eq!(reconstructed.value, v_list(&[v_int(1), v_int(2)]));
        assert_eq!(reconstructed.chain.append_count(), 1);

        write(
            &writer,
            property_batch(
                3,
                table,
                &property,
                PreparedPropertyValueMutation::AppendList {
                    suffix: List::mk_list(&[v_int(3)]),
                    final_value: v_list(&[v_int(1), v_int(2), v_int(3)]),
                },
            ),
        )
        .unwrap();
        let after_rollup = writer.snapshot(3, Duration::from_secs(2)).unwrap();
        assert!(
            before_rollup
                .get(table, &encode_property_value_record_key(&property, 1))
                .unwrap()
                .is_some()
        );
        assert!(
            before_rollup
                .get(table, &encode_property_value_record_key(&property, 2))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            before_rollup
                .get(table, &encode_property_value_record_key(&property, 3))
                .unwrap(),
            None
        );
        assert_eq!(
            after_rollup
                .get(table, &encode_property_value_record_key(&property, 1))
                .unwrap(),
            None
        );
        assert_eq!(
            after_rollup
                .get(table, &encode_property_value_record_key(&property, 2))
                .unwrap(),
            None
        );
        let record = after_rollup
            .get(table, &encode_property_value_record_key(&property, 3))
            .unwrap()
            .expect("rollup record");
        let mut reconstructor = PropertyValueReconstructor::new(limits);
        reconstructor.push(3, &record).unwrap();
        let reconstructed = reconstructor.finish().unwrap();
        assert_eq!(reconstructed.logical_timestamp, Timestamp(3));
        assert_eq!(reconstructed.value, v_list(&[v_int(1), v_int(2), v_int(3)]));
        assert_eq!(reconstructed.chain, PropertyValueChain::full(3));
    }

    #[test]
    fn rollup_encoding_does_not_use_the_writer_queue() {
        let (writer_sender, _writer_receiver) = flume::bounded::<WriterMsg>(1);
        let (barrier_reply, _barrier_receiver) = oneshot::channel();
        writer_sender
            .send(WriterMsg::Barrier {
                through_version: 1,
                reply: barrier_reply,
            })
            .unwrap();
        assert!(writer_sender.is_full());

        let (rollup_sender, rollup_receiver) = flume::bounded(1);
        let handle = std::thread::spawn(move || BatchWriter::rollup_encoder_loop(rollup_receiver));
        let encoder = RollupEncoder {
            sender: rollup_sender.clone(),
        };
        let encoded = encoder
            .encode(v_list(&[v_int(1), v_int(2)]), Timestamp(9))
            .unwrap();
        assert!(!encoded.record.is_empty());
        assert!(writer_sender.is_full());

        rollup_sender.send(RollupMsg::Stop).unwrap();
        handle.join().unwrap().unwrap();
    }

    struct FailingValue;

    impl BatchValue for FailingValue {
        fn encode(
            self: Box<Self>,
            _timestamp: Timestamp,
            _encoder: &mut BatchEncoder,
        ) -> Result<ByteView, Error> {
            Err(Error::EncodingFailure)
        }
    }

    #[test]
    fn failed_encoding_does_not_complete_snapshot_boundary() {
        let (_tempdir, engine) = test_engine();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let writer = BatchWriter::new(engine.clone());
        let mut batch = CommitBatch::with_capacity(2, Timestamp(2), 1);
        batch.insert(table, b"key".to_vec(), Box::new(FailingValue));

        write(&writer, batch).unwrap();

        let (reply, receiver) = oneshot::channel();
        writer
            .sender
            .send(WriterMsg::Snapshot {
                through_version: 2,
                reply,
            })
            .unwrap();

        write(&writer, encoded_batch(1, table, b"other", b"value")).unwrap();
        let error = match receiver.recv_timeout(Duration::from_secs(1)).unwrap() {
            Ok(_) => panic!("snapshot unexpectedly succeeded"),
            Err(error) => error,
        };

        assert!(error.contains("failed to encode batch value"));
        assert_eq!(writer.completed_version(), 1);
        assert_eq!(engine.get(table, b"key").unwrap(), None);
    }
}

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

//! Primary database engine type and lifecycle.
//!
//! `MoorDB` owns relation snapshots, transaction seeding, serialized write
//! commit application, and background durability workers.

use crate::{
    AnonymousObjectMetadata, DatabaseOpenError, EntityMetadataKey, PropertyKey,
    RelationCompactionResult, StorageMaintenanceStats, StringHolder, VerbKey,
    cache::{
        ancestry_cache::AncestryCache, prop_cache::PropResolutionCache,
        verb_cache::VerbResolutionCache,
    },
    config::DatabaseConfig,
    tx::{CheckRelation, Relation, RelationTransaction, Timestamp, Tx, WorkingSet},
};
use crate::{
    engine::relation_defs::define_relations,
    provider::{
        batch_writer::BatchWriter, format, in_memory_snapshot_loader::InMemorySnapshotLoader,
        kv_provider::KvProvider, kv_snapshot_loader::KvSnapshotLoader,
        property_value_provider::PropertyValueProvider,
        property_value_store::PROPERTY_VALUE_CHAIN_LIMITS,
    },
    storage::{self, StorageEngine, TableId},
};
use moor_common::model::loader::SnapshotInterface;
use moor_common::util::CachePadded;
use moor_common::util::Instant;
use moor_common::{
    model::{CommitResult, ObjFlag, PropDefs, PropPerms, VerbDefs, WorldStateError},
    util::BitEnum,
};
use moor_var::{ByteSized, NOTHING, Obj, Symbol, Var, program::ProgramType};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU16, AtomicU64, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tracing::{error, info};
use uuid::Uuid;

mod active_tx;
mod evictor;
mod property_policy;
mod recency;
mod snapshot_planes;

pub(crate) use active_tx::{ActiveTxGuard, ActiveTxRegistry};
pub use evictor::PagingStats;
use evictor::{Evictor, PagingCounters, TestEvictMode};
pub(crate) use recency::RecencyTable;
pub(crate) use snapshot_planes::{
    PagedFaultIns, SnapshotPlanes, TxSeed, fold_fault_ins_into_index,
};

/// Approximate heap footprint of an `object_propvalues` entry in bytes.
pub(crate) fn propvalue_approx_bytes(_key: &PropertyKey, value: &Var) -> usize {
    std::mem::size_of::<PropertyKey>() + value.size_bytes()
}

/// Approximate heap footprint of an `object_verbs` entry in bytes.
pub(crate) fn verb_program_approx_bytes(_key: &VerbKey, value: &ProgramType) -> usize {
    std::mem::size_of::<VerbKey>() + value.size_bytes()
}

define_relations! {
    object_location == Obj, Obj,
    object_parent == Obj, Obj,
    object_flags => Obj, BitEnum<ObjFlag>,
    object_owner == Obj, Obj,
    object_name => Obj, StringHolder,
    object_verbdefs => Obj, VerbDefs,
    object_verbs => VerbKey, ProgramType,
    object_propdefs => Obj, PropDefs,
    object_propvalues => PropertyKey, Var [PropertyValueProvider],
    object_propflags => PropertyKey, PropPerms,
    entity_metadata == EntityMetadataKey, Var,
    object_last_move => Obj, Var,
    anonymous_object_metadata => Obj, AnonymousObjectMetadata,
}

// The relation macro defines the private commit-method macro used by this module.
mod commit_pipeline;

impl WorldStateSnapshot {
    /// Resolve a property name from the immutable indexes already owned by this snapshot.
    pub(crate) fn property_name(&self, object: Obj, uuid: Uuid) -> Option<Symbol> {
        let mut current = object;
        for _ in 0..256 {
            if let Some(entry) = self.object_propdefs.index_lookup(&current)
                && let Some(definition) = entry.value.find_ref(&uuid)
            {
                return Some(definition.name());
            }

            let parent = self.object_parent.index_lookup(&current)?.value;
            if parent == NOTHING || parent == current {
                return None;
            }
            current = parent;
        }
        None
    }
}

/// A cache that a transaction forks for itself.
pub(crate) trait ForkableCache {
    fn fork_cache(&self) -> Self;
}

impl ForkableCache for VerbResolutionCache {
    fn fork_cache(&self) -> Self {
        self.fork()
    }
}

impl ForkableCache for PropResolutionCache {
    fn fork_cache(&self) -> Self {
        self.fork()
    }
}

impl ForkableCache for AncestryCache {
    fn fork_cache(&self) -> Self {
        self.fork()
    }
}

/// One of a transaction's caches, forked the first time the transaction uses it. A fork takes
/// reference counts that every transaction on every core shares, and many transactions never
/// consult some of their caches.
pub(crate) struct LazyCacheFork<T> {
    owner: Arc<TransactionRelations>,
    base: for<'a> fn(&'a Caches) -> &'a T,
    fork: std::cell::OnceCell<std::cell::RefCell<T>>,
}

impl<T: ForkableCache> LazyCacheFork<T> {
    pub(crate) fn new(
        owner: Arc<TransactionRelations>,
        base: for<'a> fn(&'a Caches) -> &'a T,
    ) -> Self {
        Self {
            owner,
            base,
            fork: std::cell::OnceCell::new(),
        }
    }

    fn cell(&self) -> &std::cell::RefCell<T> {
        self.fork
            .get_or_init(|| std::cell::RefCell::new((self.base)(&self.owner.caches).fork_cache()))
    }

    pub(crate) fn borrow(&self) -> std::cell::Ref<'_, T> {
        self.cell().borrow()
    }

    pub(crate) fn borrow_mut(&self) -> std::cell::RefMut<'_, T> {
        self.cell().borrow_mut()
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.cell();
        self.fork
            .get_mut()
            .expect("the cache was just forked")
            .get_mut()
    }

    pub(crate) fn into_inner(self) -> T {
        self.cell();
        self.fork
            .into_inner()
            .expect("the cache was just forked")
            .into_inner()
    }

    /// The fork, if this transaction has used this cache at all.
    pub(crate) fn if_forked(&self) -> Option<std::cell::Ref<'_, T>> {
        self.fork.get().map(std::cell::RefCell::borrow)
    }
}

/// Transaction-scoped bundle of resolution caches.
///
/// These caches are forked together at transaction start and published together
/// on commit to avoid mixed cache generations.
pub struct Caches {
    pub verb_resolution_cache: VerbResolutionCache,
    pub prop_resolution_cache: PropResolutionCache,
    pub ancestry_cache: AncestryCache,
}

impl Caches {
    /// Build empty caches for initial startup.
    pub fn new() -> Self {
        Self {
            verb_resolution_cache: VerbResolutionCache::new(),
            prop_resolution_cache: PropResolutionCache::new(),
            ancestry_cache: AncestryCache::default(),
        }
    }

    /// Fork all cache planes for use by a new transaction.
    pub fn fork(&self) -> Self {
        Self {
            verb_resolution_cache: self.verb_resolution_cache.fork(),
            prop_resolution_cache: self.prop_resolution_cache.fork(),
            ancestry_cache: self.ancestry_cache.fork(),
        }
    }

    /// Returns `true` if any cache in this bundle has staged modifications.
    pub fn has_changed(&self) -> bool {
        self.verb_resolution_cache.has_changed()
            || self.prop_resolution_cache.has_changed()
            || self.ancestry_cache.has_changed()
    }

    /// Report these caches' sizes as the published sizes.
    pub(crate) fn record_published_sizes(&self) {
        self.verb_resolution_cache.record_published_size();
        self.prop_resolution_cache.record_published_size();
        self.ancestry_cache.record_published_size();
    }
}

const SEQUENCE_COUNT: usize = 15;
/// Reserved key in the `sequences` table persisting the committed-timestamp high-water mark so
/// lazy startup can initialize `monotonic` without scanning paged relations.
pub(crate) const COMMITTED_TS_KEY: &[u8] = b"committed_ts";

pub(crate) struct SequenceState {
    values: [CachePadded<AtomicI64>; SEQUENCE_COUNT],
    dirty: AtomicU16,
}

impl SequenceState {
    fn new() -> Self {
        Self {
            values: [(); SEQUENCE_COUNT].map(|_| CachePadded::new(AtomicI64::new(-1))),
            dirty: AtomicU16::new(0),
        }
    }

    fn set_initial(&self, sequence: usize, value: i64) {
        self.values[sequence].store(value, Ordering::Relaxed);
    }

    pub(crate) fn load(&self, sequence: usize) -> i64 {
        self.values[sequence].load(Ordering::Relaxed)
    }

    pub(crate) fn increment(&self, sequence: usize) -> i64 {
        let value = self.values[sequence].fetch_add(1, Ordering::Relaxed) + 1;
        self.mark_dirty(sequence);
        value
    }

    pub(crate) fn update_max(&self, sequence: usize, value: i64) -> i64 {
        loop {
            let current = self.values[sequence].load(Ordering::Relaxed);
            if value <= current {
                return current;
            }
            if self.values[sequence]
                .compare_exchange(current, value, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                self.mark_dirty(sequence);
                return current;
            }
        }
    }

    fn mark_dirty(&self, sequence: usize) {
        self.dirty.fetch_or(1 << sequence, Ordering::Release);
    }

    fn claim_dirty(&self) -> u16 {
        self.dirty.swap(0, Ordering::AcqRel)
    }
}

/// Core storage engine for transactional world-state access.
pub struct MoorDB {
    monotonic: CachePadded<AtomicU64>,
    engine: Arc<dyn StorageEngine>,
    pub(super) relations: Arc<Relations>,
    pub(super) snapshot_planes: Arc<SnapshotPlanes>,
    active_tx_registry: Arc<ActiveTxRegistry>,
    pub(super) recency: Arc<RecencyTable>,
    paging_counters: Arc<PagingCounters>,
    evictor: Evictor,
    sequences: Arc<SequenceState>,
    sequences_table: TableId,
    /// Single background writer for all storage operations.
    batch_writer: BatchWriter,
    /// Keeps temp directory alive for the lifetime of the database when using
    /// an ephemeral path. Dropped after the storage engine shuts down in `Drop`.
    _tmpdir: Option<TempDir>,
    /// Whether this database was opened with an explicit persistent path.
    has_persistent_path: bool,
    /// Whether pageable relations (`object_propvalues`, `object_verbs`) run in lazy/paged mode.
    lazy_load: std::sync::atomic::AtomicBool,
}

impl TransactionContext for MoorDB {
    fn commit_writes(
        &self,
        ws: Box<WorkingSets>,
        enqueued_at: Instant,
    ) -> Result<CommitResult, WorldStateError> {
        self.commit_writes(ws, enqueued_at)
    }

    fn commit_read_only(
        &self,
        snapshot_version: u64,
        caches: Option<Caches>,
        fault_ins: PagedFaultIns,
    ) {
        self.commit_read_only(snapshot_version, caches, fault_ins);
    }

    fn usage_bytes(&self) -> usize {
        self.usage_bytes()
    }

    fn snapshot_for_tx(
        &self,
        snapshot_version: u64,
    ) -> Result<Box<dyn crate::storage::EngineSnapshot>, WorldStateError> {
        self.batch_writer
            .snapshot(snapshot_version, Duration::from_secs(10))
            .map_err(WorldStateError::DatabaseError)
    }
}

impl MoorDB {
    pub(crate) fn set_commit_queue_policy(&self, warn_after: Duration, timeout: Duration) {
        self.batch_writer
            .set_commit_queue_policy(warn_after, timeout);
    }

    /// Create a snapshot-based SnapshotInterface for consistent read-only access
    pub fn create_snapshot(&self) -> Result<Box<dyn SnapshotInterface>, crate::tx::Error> {
        let root = self.snapshot_planes.load_root();
        if root.object_propvalues.is_provider_fully_loaded()
            && root.object_verbs.is_provider_fully_loaded()
        {
            let max_object = self.sequences.load(SEQUENCE_MAX_OBJECT);
            return Ok(Box::new(InMemorySnapshotLoader::new(root, max_object)));
        }

        // Paged roots can omit committed rows. Export from a consistent storage snapshot.
        let published_version = root.commit_version;
        let snapshot = self
            .batch_writer
            .snapshot(published_version, std::time::Duration::from_secs(10))
            .map_err(crate::tx::Error::StorageFailure)?;

        Ok(Box::new(KvSnapshotLoader {
            snapshot,
            object_location_table: self.relations.object_location.source().table(),
            object_flags_table: self.relations.object_flags.source().table(),
            object_parent_table: self.relations.object_parent.source().table(),
            object_owner_table: self.relations.object_owner.source().table(),
            object_name_table: self.relations.object_name.source().table(),
            object_verbdefs_table: self.relations.object_verbdefs.source().table(),
            object_verbs_table: self.relations.object_verbs.source().table(),
            object_propdefs_table: self.relations.object_propdefs.source().table(),
            object_propvalues_table: self.relations.object_propvalues.source().table(),
            object_propflags_table: self.relations.object_propflags.source().table(),
            entity_metadata_table: self.relations.entity_metadata.source().table(),
            object_last_move_table: self.relations.object_last_move.source().table(),
            sequences_table: self.sequences_table,
        }))
    }

    /// Wait for the current published world state to be committed into the storage engine.
    ///
    /// This is an application-level handoff boundary, not an fsync request.
    pub fn wait_for_persistence(&self) -> Result<(), String> {
        let published_version = self.snapshot_planes.load_root().commit_version;
        self.batch_writer.wait_for_version(published_version)
    }

    /// Create a transaction bound to the current published snapshot.
    pub(crate) fn start_transaction(self: &Arc<Self>) -> WorldStateTransaction {
        self.relations
            .start_transaction(self.clone(), self.acquire_tx_seed())
    }

    /// Flush any dirty sequence counters directly to the storage engine.
    fn flush_dirty_sequences(&self) -> Result<(), String> {
        let dirty = self.sequences.claim_dirty();
        if dirty == 0 {
            return Ok(());
        }
        let mut ops = Vec::new();
        for i in 0_usize..SEQUENCE_COUNT {
            if dirty & (1_u16 << i) == 0 {
                continue;
            }
            ops.push(storage::WriteOp::Put {
                table: self.sequences_table,
                key: byteview::ByteView::from(i.to_le_bytes().as_slice()),
                value: byteview::ByteView::from(self.sequences.load(i).to_le_bytes().as_slice()),
            });
        }
        self.engine
            .commit(&mut ops.into_iter())
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// Wait for pending writes, flush dirty sequence counters, and sync to stable storage.
    pub fn checkpoint(&self) -> Result<(), String> {
        self.wait_for_persistence()?;
        self.flush_dirty_sequences()?;
        self.engine.sync().map_err(|error| error.to_string())
    }

    /// Stop background workers, drain queued persistence work, flush dirty sequences, and sync.
    pub fn stop(&self) -> Result<(), String> {
        self.evictor.stop();

        let published_version = self.snapshot_planes.load_root().commit_version;

        info!(
            "Stopping batch writer (published version: {})",
            published_version
        );
        let stop_result = self.batch_writer.stop();

        let final_completed = self.batch_writer.completed_version();
        if published_version > 0 && final_completed < published_version {
            let detail = format!(
                "batch writer stopped before completing all writes: expected {published_version}, got {final_completed}"
            );
            error!("{detail}");
            self.relations.stop_all();
            return Err(stop_result.err().unwrap_or(detail));
        }
        if published_version > 0 {
            info!("All writes completed up to version {}", final_completed);
        }

        let seq_result = self.flush_dirty_sequences();
        let sync_result = self.engine.sync().map_err(|error| error.to_string());

        self.relations.stop_all();
        stop_result.and(seq_result).and(sync_result)
    }

    /// Open (or initialize) a database and return `(db, fresh)`.
    ///
    /// `fresh` indicates no existing relation tables were found.
    pub fn try_open(
        path: Option<&Path>,
        config: DatabaseConfig,
    ) -> Result<(Arc<Self>, bool), DatabaseOpenError> {
        let has_persistent_path = path.is_some();
        let tmpdir = if path.is_none() {
            Some(TempDir::new().map_err(|source| DatabaseOpenError::TempDir { source })?)
        } else {
            None
        };
        let ephemeral_path = tmpdir.as_ref().map(|d| d.path().join("world.db"));
        let path = path.unwrap_or_else(|| ephemeral_path.as_deref().unwrap());
        let path_buf = path.to_path_buf();

        let engine = storage::open_engine(path, &config)?;

        let sequences_table = format::check_format(engine.as_ref(), path).map_err(|detail| {
            DatabaseOpenError::Format {
                path: path_buf.clone(),
                detail,
            }
        })?;

        let sequences = Arc::new(SequenceState::new());

        let fresh = !engine.table_exists("object_location");

        let test_evict_mode = if config.lazy_load == Some(false) {
            TestEvictMode::None
        } else {
            TestEvictMode::from_env()
        };
        let lazy_load = config.is_lazy_load() || test_evict_mode != TestEvictMode::None;
        let persisted_committed_ts = if !fresh {
            // Load sequences from existing database
            for i in 0..SEQUENCE_COUNT {
                let seq_value = engine
                    .get(sequences_table, &i.to_le_bytes())
                    .map_err(|e| DatabaseOpenError::ReadSequence {
                        path: path_buf.clone(),
                        index: i,
                        detail: e.to_string(),
                    })?
                    .map(|b| {
                        b.get(..8)
                            .and_then(|bytes| bytes.try_into().ok())
                            .map(i64::from_le_bytes)
                            .ok_or_else(|| DatabaseOpenError::DecodeSequence {
                                path: path_buf.clone(),
                                index: i,
                                len: b.len(),
                            })
                    })
                    .transpose()?
                    .unwrap_or(-1);
                sequences.set_initial(i, seq_value);
            }
            engine
                .get(sequences_table, COMMITTED_TS_KEY)
                .map_err(|e| DatabaseOpenError::Open {
                    path: path_buf.clone(),
                    detail: format!("failed to read committed_ts marker: {e}"),
                })?
                .and_then(|b| b.get(..8).and_then(|bytes| bytes.try_into().ok()))
                .map(|bytes| Timestamp(u64::from_le_bytes(bytes)))
        } else {
            None
        };

        let relations = Relations::init(&engine, &config, &path_buf)?;
        let scan_lazy_timestamps = !fresh && lazy_load && persisted_committed_ts.is_none();
        let initial_root = relations.snapshot(
            0,
            persisted_committed_ts.unwrap_or(Timestamp(0)),
            Arc::new(Caches::new()),
            &path_buf,
            lazy_load,
            scan_lazy_timestamps,
        )?;
        // Legacy pre-Phase-E database opened lazily: persist the recovered committed_ts marker so
        // subsequent restarts skip the fallback header scan.
        if scan_lazy_timestamps && initial_root.committed_ts.0 > 0 {
            engine
                .commit(&mut std::iter::once(storage::WriteOp::Put {
                    table: sequences_table,
                    key: byteview::ByteView::from(COMMITTED_TS_KEY),
                    value: byteview::ByteView::from(
                        initial_root.committed_ts.0.to_le_bytes().as_slice(),
                    ),
                }))
                .map_err(|e| DatabaseOpenError::Open {
                    path: path_buf.clone(),
                    detail: format!("failed to persist committed_ts marker: {e}"),
                })?;
        }
        // Seeding rebuilt the property-value chains (when eager); in lazy mode this map starts
        // empty and BatchWriter reconstructs each property's chain on demand.
        let property_value_chains = relations.object_propvalues.provider().take_seeded_chains();
        let start_tx_num = initial_root
            .committed_ts
            .0
            .checked_add(1)
            .ok_or_else(|| DatabaseOpenError::TransactionTimestampExhausted {
                path: path_buf.clone(),
            })?
            .max(1);
        let snapshot_planes = Arc::new(SnapshotPlanes::new(Arc::new(initial_root)));
        let active_tx_registry = Arc::new(ActiveTxRegistry::new());
        let recency = Arc::new(RecencyTable::new());
        let paging_counters = Arc::new(PagingCounters::default());
        let batch_writer = BatchWriter::with_property_value_state(
            engine.clone(),
            property_value_chains,
            PROPERTY_VALUE_CHAIN_LIMITS,
        );
        let evictor = Evictor::start(
            Arc::clone(&snapshot_planes),
            Arc::clone(&active_tx_registry),
            Arc::clone(&recency),
            batch_writer.completed_version_handle(),
            Arc::clone(&paging_counters),
            config.db_cache_mb,
            config.db_cache_seconds,
            test_evict_mode,
        );

        let s = Arc::new(Self {
            monotonic: CachePadded::new(AtomicU64::new(start_tx_num)),
            relations: Arc::new(relations),
            snapshot_planes,
            active_tx_registry,
            recency,
            paging_counters,
            evictor,
            sequences,
            sequences_table,
            batch_writer,
            engine,
            _tmpdir: tmpdir,
            has_persistent_path,
            lazy_load: std::sync::atomic::AtomicBool::new(lazy_load),
        });

        Ok((s, fresh))
    }

    /// Return current on-disk database usage in bytes.
    pub fn usage_bytes(&self) -> usize {
        self.engine.disk_bytes() as usize
    }

    /// Return persistent on-disk path(s) owned by this database.
    pub fn storage_paths(&self) -> Vec<std::path::PathBuf> {
        if self.has_persistent_path {
            self.engine.storage_paths()
        } else {
            Vec::new()
        }
    }

    /// Return a point-in-time view of the storage engine's background maintenance state, if supported.
    pub fn storage_maintenance_stats(&self) -> Option<StorageMaintenanceStats> {
        self.engine.maintenance_stats()
    }

    /// Flush and major-compact only the selected relation tables.
    pub fn compact_relations(
        &self,
        relations: &[DatabaseRelation],
    ) -> Result<Vec<RelationCompactionResult>, String> {
        self.wait_for_persistence()?;
        self.relations
            .compact_relations(self.engine.as_ref(), relations)
    }

    /// Mark all non-paged relations as fully loaded from their backing providers.
    /// Call this after bulk import operations to enable optimized reads.
    pub fn mark_all_fully_loaded(&self) {
        self.snapshot_planes
            .mark_all_fully_loaded(&self.relations, self.lazy_load.load(Ordering::Acquire));
    }

    /// Return a point-in-time snapshot of paging and eviction metrics.
    pub fn paging_stats(&self) -> PagingStats {
        let root = self.snapshot_planes.load_root();
        PagingStats {
            paged_loads: self.paging_counters.paged_loads.load(Ordering::Relaxed),
            evictions: self.paging_counters.evictions.load(Ordering::Relaxed),
            evicted_bytes: self.paging_counters.evicted_bytes.load(Ordering::Relaxed),
            reloads: self.paging_counters.reloads.load(Ordering::Relaxed),
            tombstones_gc: self.paging_counters.tombstones_gc.load(Ordering::Relaxed),
            cached_propvalue_bytes: root.object_propvalues.total_bytes(),
            cached_verb_bytes: root.object_verbs.total_bytes(),
            cached_propvalues: root.object_propvalues.len(),
            cached_verbs: root.object_verbs.len(),
            propvalue_tombstones: root.object_propvalues.tombstone_count(),
            verb_tombstones: root.object_verbs.tombstone_count(),
        }
    }

    /// Update runtime cache limits (`db_cache_mb` and `db_cache_seconds`).
    ///
    /// Passing `Some(0)` or `None` disables a limit. When enabling eviction on a database that was
    /// opened eagerly (`provider_fully_loaded == true`), executes a race-free barrier so all
    /// prior deletions are persisted before `provider_fully_loaded` is cleared on paged relations.
    pub fn set_cache_limits(
        &self,
        cache_mb: Option<usize>,
        cache_seconds: Option<u64>,
    ) -> Result<(), String> {
        let enabling = cache_mb.is_some_and(|mb| mb > 0) || cache_seconds.is_some_and(|s| s > 0);
        if enabling {
            self.enable_paging_barrier()?;
        }
        self.evictor.shared().update_limits(cache_mb, cache_seconds);
        Ok(())
    }

    /// Race-free transition from eager (`provider_fully_loaded = true`) to paged mode on
    /// `object_propvalues` and `object_verbs`.
    pub(crate) fn enable_paging_barrier(&self) -> Result<(), String> {
        let root = self.snapshot_planes.load_root();
        if !root.object_propvalues.is_provider_fully_loaded()
            && !root.object_verbs.is_provider_fully_loaded()
        {
            self.lazy_load.store(true, Ordering::Release);
            return Ok(());
        }

        // Step 1: Turn on tombstone tracking while still fully loaded, recording barrier version.
        let mut barrier_version = 0_u64;
        self.snapshot_planes.update_non_write_root(|current| {
            let mut next = (**current).clone();
            let mut props = current.object_propvalues.fork();
            props.set_track_tombstones(true);
            let mut verbs = current.object_verbs.fork();
            verbs.set_track_tombstones(true);
            next.object_propvalues = Arc::from(props);
            next.object_verbs = Arc::from(verbs);
            barrier_version = current.commit_version;
            Some(next)
        });

        // Step 2: Ensure all writes/deletes through `barrier_version` are on disk.
        self.batch_writer.wait_for_version(barrier_version)?;

        // Step 3: Clear `provider_fully_loaded` on paged relations; any delete > barrier_version
        // already recorded a tombstone in Step 1.
        self.lazy_load.store(true, Ordering::Release);
        self.snapshot_planes.update_non_write_root(|current| {
            let mut next = (**current).clone();
            let mut props = current.object_propvalues.fork();
            props.set_provider_fully_loaded(false);
            let mut verbs = current.object_verbs.fork();
            verbs.set_provider_fully_loaded(false);
            next.object_propvalues = Arc::from(props);
            next.object_verbs = Arc::from(verbs);
            Some(next)
        });
        Ok(())
    }

    /// Run one synchronous eviction + tombstone GC cycle according to the current policy.
    pub fn evict_now(&self) -> usize {
        self.evictor.shared().run_sweep()
    }

    /// Synchronously evict all eligible `Present` entries and GC all eligible tombstones.
    pub fn evict_all(&self) -> Result<usize, String> {
        self.enable_paging_barrier()?;
        Ok(self.evictor.shared().evict_all_eligible())
    }

    /// Synchronously evict a random fraction (`0.0..=1.0`) of eligible entries and GC tombstones.
    pub fn evict_random(&self, fraction: f64) -> Result<usize, String> {
        self.enable_paging_barrier()?;
        Ok(self.evictor.shared().evict_random_eligible(fraction))
    }

    /// Compare cached `object_propvalues` and `object_verbs` in memory against persisted storage.
    ///
    /// Waits for persistence first, then checks that:
    /// - Every `Present` entry matches storage in value and timestamp.
    /// - Every `Tombstone` is absent from storage.
    /// - Every persisted row is either matching `Present` or `NotLoaded` (never mismatched or tombstoned).
    pub fn audit_consistency(&self) -> Result<(), Vec<String>> {
        use crate::provider::Provider;
        use crate::tx::IndexLookup;

        if let Err(err) = self.wait_for_persistence() {
            return Err(vec![format!("wait_for_persistence failed: {err}")]);
        }

        let root = self.snapshot_planes.load_root();
        let mut mismatches = Vec::new();

        // Audit object_propvalues
        let disk_props = match self
            .relations
            .object_propvalues
            .provider()
            .scan(&|_, _| true)
        {
            Ok(rows) => rows,
            Err(err) => return Err(vec![format!("object_propvalues scan failed: {err}")]),
        };
        let mut disk_prop_map: ahash::AHashMap<PropertyKey, (Timestamp, Var)> =
            ahash::AHashMap::with_capacity(disk_props.len());
        for (ts, k, v) in disk_props {
            disk_prop_map.insert(k, (ts, v));
        }

        for (k, _) in root.object_propvalues.iter_paged_meta() {
            match root.object_propvalues.lookup_state(k) {
                IndexLookup::Present { entry, .. } => match disk_prop_map.get(k) {
                    Some((disk_ts, disk_val)) => {
                        if *disk_ts != entry.ts || *disk_val != entry.value {
                            mismatches.push(format!(
                                "object_propvalues mismatch for {k}: mem=({:?}, {:?}) disk=({:?}, {:?})",
                                entry.ts, entry.value, disk_ts, disk_val
                            ));
                        }
                    }
                    None => mismatches.push(format!(
                        "object_propvalues Present in memory but missing on disk for {k}"
                    )),
                },
                IndexLookup::Tombstone { .. } => {
                    if disk_prop_map.contains_key(k) {
                        mismatches.push(format!(
                            "object_propvalues Tombstone in memory but still present on disk for {k}"
                        ));
                    }
                }
                IndexLookup::NotLoaded => {}
            }
        }
        if root.object_propvalues.is_provider_fully_loaded() {
            for k in disk_prop_map.keys() {
                if !matches!(
                    root.object_propvalues.lookup_state(k),
                    IndexLookup::Present { .. }
                ) {
                    mismatches.push(format!(
                        "object_propvalues on disk while provider_fully_loaded=true but absent in memory for {k}"
                    ));
                }
            }
        }

        // Audit object_verbs
        let disk_verbs = match self.relations.object_verbs.provider().scan(&|_, _| true) {
            Ok(rows) => rows,
            Err(err) => return Err(vec![format!("object_verbs scan failed: {err}")]),
        };
        let mut disk_verb_map: ahash::AHashMap<VerbKey, (Timestamp, ProgramType)> =
            ahash::AHashMap::with_capacity(disk_verbs.len());
        for (ts, k, v) in disk_verbs {
            disk_verb_map.insert(k, (ts, v));
        }

        for (k, _) in root.object_verbs.iter_paged_meta() {
            match root.object_verbs.lookup_state(k) {
                IndexLookup::Present { entry, .. } => match disk_verb_map.get(k) {
                    Some((disk_ts, disk_val)) => {
                        if *disk_ts != entry.ts || *disk_val != entry.value {
                            mismatches.push(format!(
                                "object_verbs mismatch for {k}: mem_ts={:?} disk_ts={:?}",
                                entry.ts, disk_ts
                            ));
                        }
                    }
                    None => mismatches.push(format!(
                        "object_verbs Present in memory but missing on disk for {k}"
                    )),
                },
                IndexLookup::Tombstone { .. } => {
                    if disk_verb_map.contains_key(k) {
                        mismatches.push(format!(
                            "object_verbs Tombstone in memory but still present on disk for {k}"
                        ));
                    }
                }
                IndexLookup::NotLoaded => {}
            }
        }
        if root.object_verbs.is_provider_fully_loaded() {
            for k in disk_verb_map.keys() {
                if !matches!(
                    root.object_verbs.lookup_state(k),
                    IndexLookup::Present { .. }
                ) {
                    mismatches.push(format!(
                        "object_verbs on disk while provider_fully_loaded=true but absent in memory for {k}"
                    ));
                }
            }
        }

        if mismatches.is_empty() {
            Ok(())
        } else {
            Err(mismatches)
        }
    }
}

impl MoorDB {
    /// Capture timestamp, snapshot, sequence handles, and forked caches for startup.
    ///
    /// Uses wait-free conservative pinning: loads `v_pin`, registers it in `ActiveTxRegistry`
    /// (with a `SeqCst` fence), and then acquires `(snapshot, caches)`. Because
    /// `v_pin <= snapshot.commit_version`, no entry or tombstone with
    /// `commit_version > snapshot.commit_version` can be evicted while the guard lives.
    fn acquire_tx_seed(&self) -> TxSeed {
        let pin_version = self.snapshot_planes.load_root().commit_version;
        let active_tx_guard = self.active_tx_registry.register(pin_version);
        let (snapshot, caches) = self.snapshot_planes.acquire_seed_caches();
        TxSeed {
            tx: Tx {
                ts: Timestamp(
                    self.monotonic
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                ),
                visible_ts: snapshot.committed_ts,
                snapshot_version: snapshot.commit_version,
            },
            snapshot,
            snapshot_planes: Arc::clone(&self.snapshot_planes),
            sequences: self.sequences.clone(),
            caches,
            recency: Arc::clone(&self.recency),
            active_tx_guard,
        }
    }
}

impl Drop for MoorDB {
    fn drop(&mut self) {
        info!("MoorDB::drop() called - initiating shutdown");
        if let Err(error) = self.stop() {
            error!("MoorDB shutdown failed: {error}");
        }
        info!("MoorDB shutdown complete");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TableConfig;
    use crate::provider::Provider;
    use crate::provider::property_value_store::{
        PropertyValueRecordKind, decode_property_value_record, decode_property_value_record_key,
    };
    use crate::storage::{KeyRange, WriteOp, open_engine};
    use byteview::ByteView;
    use moor_common::model::HasUuid;
    use moor_common::{
        model::{CommitResult, ObjAttrs, ObjectKind, PropFlag},
        util::BitEnum,
    };
    use moor_var::{IndexMode, NOTHING, Obj, Symbol, v_int, v_list, v_str};

    fn property_value_records(
        db: &MoorDB,
    ) -> Vec<(PropertyKey, u64, PropertyValueRecordKind, Timestamp)> {
        let table = db.relations.object_propvalues.provider().table();
        db.engine
            .range(table, KeyRange::All)
            .unwrap()
            .map(|entry| {
                let (key, value) = entry.unwrap();
                let key = decode_property_value_record_key(&key).unwrap();
                let value = decode_property_value_record(&value).unwrap();
                (
                    key.property,
                    key.record_version,
                    value.kind,
                    value.logical_timestamp,
                )
            })
            .collect()
    }

    #[test]
    fn sequence_increment_returns_each_reserved_value_once() {
        let sequences = Arc::new(SequenceState::new());
        let mut threads = Vec::new();
        for _ in 0..8 {
            let sequences = sequences.clone();
            threads.push(std::thread::spawn(move || {
                (0..1_000)
                    .map(|_| sequences.increment(SEQUENCE_MAX_OBJECT))
                    .collect::<Vec<_>>()
            }));
        }

        let mut values = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, (0..8_000).collect::<Vec<_>>());

        let dirty = sequences.claim_dirty();
        assert_ne!(dirty & (1 << SEQUENCE_MAX_OBJECT), 0);
        assert_eq!(sequences.claim_dirty(), 0);
    }

    #[test]
    fn reopen_recovers_tuple_timestamps_before_starting_new_transactions() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        for _ in 0..40 {
            drop(db.start_transaction());
        }
        let mut tx = db.start_transaction();
        tx.set_object_name(&Obj::mk_id(1), "persisted".to_string())
            .unwrap();
        let CommitResult::Success {
            timestamp: committed_timestamp,
            ..
        } = tx.commit().unwrap()
        else {
            panic!("write transaction did not commit");
        };
        db.stop().unwrap();
        drop(db);

        let reopened = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        let root = reopened.snapshot_planes.load_root();
        let entry = root.object_name.index_lookup(&Obj::mk_id(1)).unwrap();
        assert_eq!(entry.ts, Timestamp(committed_timestamp));

        let tx = reopened.start_transaction();
        assert!(tx.tx.ts.0 > committed_timestamp);
    }

    #[test]
    fn property_append_chain_survives_snapshot_export_and_reopen() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "append test"),
            )
            .unwrap();
        let property_uuid = tx
            .define_property(
                &object,
                &object,
                Symbol::mk("values"),
                &object,
                BitEnum::new(),
                Some(v_list(&[v_int(1), v_int(2)])),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        let mut tx = db.start_transaction();
        let current = tx
            .retrieve_property(&object, property_uuid)
            .unwrap()
            .0
            .unwrap();
        let appended = current.push(&v_int(3)).unwrap();
        tx.set_property(&object, property_uuid, appended.clone())
            .unwrap();
        let CommitResult::Success {
            timestamp: append_timestamp,
            ..
        } = tx.commit().unwrap()
        else {
            panic!("append transaction did not commit");
        };
        db.wait_for_persistence().unwrap();

        let property = PropertyKey::new(&object, property_uuid);
        let records = property_value_records(&db);
        assert_eq!(records.len(), 2);
        assert!(records.iter().all(|(stored, ..)| stored == &property));
        assert_eq!(records[0].2, PropertyValueRecordKind::Full);
        assert_eq!(records[1].2, PropertyValueRecordKind::ListAppend);
        assert_eq!(records[1].3, Timestamp(append_timestamp));

        let snapshot = db.create_snapshot().unwrap();
        assert_eq!(
            snapshot
                .get_property_value(&object, property_uuid)
                .unwrap()
                .0,
            Some(appended.clone())
        );
        let mut export = snapshot.begin_export(&[]).unwrap();
        let exported = export.next_object().unwrap().unwrap();
        let exported_property = exported
            .properties
            .iter()
            .find(|property| property.definition.uuid() == property_uuid)
            .unwrap();
        assert_eq!(exported_property.value, Some(appended.clone()));
        assert!(export.next_object().unwrap().is_none());
        drop(export);
        drop(snapshot);

        let old_max_version = records.iter().map(|record| record.1).max().unwrap();
        db.stop().unwrap();
        drop(db);

        let mut eager_reopen_cfg = DatabaseConfig::for_test();
        eager_reopen_cfg.lazy_load = Some(false);
        let reopened = MoorDB::try_open(Some(path), eager_reopen_cfg).unwrap().0;
        let root = reopened.snapshot_planes.load_root();
        let recovered = root.object_propvalues.index_lookup(&property).unwrap();
        assert_eq!(recovered.value, appended);
        assert_eq!(recovered.ts, Timestamp(append_timestamp));

        let mut tx = reopened.start_transaction();
        let current = tx
            .retrieve_property(&object, property_uuid)
            .unwrap()
            .0
            .unwrap();
        let appended_again = current.push(&v_int(4)).unwrap();
        tx.set_property(&object, property_uuid, appended_again.clone())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        reopened.wait_for_persistence().unwrap();

        let records = property_value_records(&reopened);
        assert_eq!(records.len(), 3);
        assert_eq!(records[2].2, PropertyValueRecordKind::ListAppend);
        assert!(records[2].1 > old_max_version);
        assert_eq!(
            reopened
                .create_snapshot()
                .unwrap()
                .get_property_value(&object, property_uuid)
                .unwrap()
                .0,
            Some(appended_again)
        );

        let mut tx = reopened.start_transaction();
        tx.set_property(&object, property_uuid, v_list(&[v_int(99)]))
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        reopened.wait_for_persistence().unwrap();
        let records = property_value_records(&reopened);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].2, PropertyValueRecordKind::Full);

        let mut tx = reopened.start_transaction();
        tx.clear_property(&object, property_uuid).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        reopened.wait_for_persistence().unwrap();
        assert!(property_value_records(&reopened).is_empty());
    }

    #[test]
    fn property_list_preserves_case_edit_followed_by_append_after_reopen() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "case test"),
            )
            .unwrap();
        let property = tx
            .define_property(
                &object,
                &object,
                Symbol::mk("names"),
                &object,
                BitEnum::new(),
                Some(v_list(&[v_str("Ada")])),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        let mut tx = db.start_transaction();
        let base = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let edited = base
            .index_set_owned(&v_int(1), &v_str("ADA"), IndexMode::OneBased)
            .unwrap();
        tx.set_property(&object, property, edited.push(&v_int(7)).unwrap())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.stop().unwrap();
        drop(db);

        let reopened = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        let tx = reopened.start_transaction();
        let restored = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let items = restored.as_list().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[1], v_int(7));
        assert_eq!(items[0].as_string(), Some("ADA"));
    }

    #[test]
    fn property_adjacent_edits_with_an_append_survive_reopen() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "overlap test"),
            )
            .unwrap();
        let property = tx
            .define_property(
                &object,
                &object,
                Symbol::mk("values"),
                &object,
                BitEnum::new(),
                Some(v_list(&(0..4096).map(v_int).collect::<Vec<_>>())),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        // An edit at 1021 is stored, then an edit one item earlier is added to it and an item is
        // pushed on. The stored value and the candidate differ at 1020 and 1021, and the append
        // must keep both edits.
        let stored = db
            .start_transaction()
            .retrieve_property(&object, property)
            .unwrap()
            .0
            .unwrap();
        let later = stored
            .index_set_owned(&v_int(1021), &v_int(-1), IndexMode::ZeroBased)
            .unwrap();
        let mut tx = db.start_transaction();
        tx.set_property(&object, property, later.clone()).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        let mut tx = db.start_transaction();
        let earlier = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        assert_eq!(
            earlier
                .clone()
                .index_set_owned(&v_int(1021), &v_int(-1), IndexMode::ZeroBased),
            Ok(later.clone())
        );
        let longer = earlier
            .index_set_owned(&v_int(1020), &v_int(-2), IndexMode::ZeroBased)
            .unwrap();
        let candidate = longer.push(&v_int(-7)).unwrap();
        tx.set_property(&object, property, candidate.clone())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        db.stop().unwrap();
        drop(db);

        let reopened = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        let tx = reopened.start_transaction();
        let restored = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let items = restored.as_list().unwrap();
        assert_eq!(items.iter_ref().count(), 4097);
        assert_eq!(items[1020], v_int(-2));
        assert_eq!(items[1021], v_int(-1));
        assert_eq!(items[1022], v_int(1022));
        assert_eq!(items[4096], v_int(-7));
    }

    #[test]
    fn property_overlapping_slice_append_keeps_the_shorter_slices_items() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        // One item of the origin is 1; every other is 0. That item is at 1100, so it falls at
        // index 79 of the slice that starts at 1021 and at index 80 of the one that starts at
        // 1020. The two slices share the leaves they overlap.
        let origin = (0..2055)
            .map(|i| v_int(i64::from(i == 1100)))
            .collect::<moor_var::List>();
        let origin_var = moor_var::Var::from(origin.clone());
        let base = origin_var
            .range(&v_int(1021), &v_int(2054), IndexMode::ZeroBased)
            .unwrap();
        assert_eq!(base.as_list().unwrap()[79], v_int(1));

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "overlap test"),
            )
            .unwrap();
        let property = tx
            .define_property(
                &object,
                &object,
                Symbol::mk("values"),
                &object,
                BitEnum::new(),
                Some(base.clone()),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        // The candidate starts one item earlier, so the 1 is at index 80, and it appends.
        let candidate = origin_var
            .range(&v_int(1020), &v_int(2054), IndexMode::ZeroBased)
            .unwrap()
            .push_owned(&v_int(-7))
            .unwrap();
        let mut tx = db.start_transaction();
        tx.set_property(&object, property, candidate.clone())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        assert_eq!(
            db.create_snapshot()
                .unwrap()
                .get_property_value(&object, property)
                .unwrap()
                .0,
            Some(candidate.clone())
        );
        db.stop().unwrap();
        drop(db);

        let reopened = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        let tx = reopened.start_transaction();
        let restored = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let items = restored.as_list().unwrap();
        // The candidate is the base plus one item at the front and one at the end.
        assert_eq!(items.iter_ref().count(), 1036);
        assert_eq!(items[79], v_int(0));
        assert_eq!(items[80], v_int(1));
        assert_eq!(items[1035], v_int(-7));
    }

    #[test]
    fn property_front_drop_and_edit_survives_snapshot_export_and_reopen() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "front drop test"),
            )
            .unwrap();
        let property = tx
            .define_property(
                &object,
                &object,
                Symbol::mk("values"),
                &object,
                BitEnum::new(),
                Some(v_list(&(0..2056).map(v_int).collect::<Vec<_>>())),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        let mut tx = db.start_transaction();
        let base = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let shortened = base
            .remove_at_owned(&v_int(0), IndexMode::ZeroBased)
            .unwrap();
        tx.set_property(&object, property, shortened.clone())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        // Drop the first item, so the tree starts at slot one. Then change logical index 1023,
        // the last item of the leaf before the first branch both trees share, and append. The
        // append is made from the value the commit reads, as a verb reads the property back
        // before it pushes.
        let shortened = db
            .start_transaction()
            .retrieve_property(&object, property)
            .unwrap()
            .0
            .unwrap();
        let edited = shortened
            .clone()
            .index_set_owned(&v_int(1024), &v_int(-1), IndexMode::OneBased)
            .unwrap();
        let candidate = edited.push(&v_int(-7)).unwrap();
        let mut tx = db.start_transaction();
        let current = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        assert_eq!(current, shortened);
        tx.set_property(&object, property, candidate.clone())
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        let snapshot = db.create_snapshot().unwrap();
        assert_eq!(
            snapshot.get_property_value(&object, property).unwrap().0,
            Some(candidate.clone())
        );
        let mut export = snapshot.begin_export(&[]).unwrap();
        let exported = export.next_object().unwrap().unwrap();
        let exported_property = exported
            .properties
            .iter()
            .find(|definition| definition.definition.uuid() == property)
            .unwrap();
        assert_eq!(exported_property.value, Some(candidate.clone()));
        drop(export);
        drop(snapshot);

        db.stop().unwrap();
        drop(db);

        let reopened = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        let tx = reopened.start_transaction();
        let restored = tx.retrieve_property(&object, property).unwrap().0.unwrap();
        let items = restored.as_list().unwrap();
        assert_eq!(items.iter_ref().count(), 2056);
        assert_eq!(items[1023], v_int(-1));
        assert_eq!(items[1024], v_int(1025));
        assert_eq!(items[2055], v_int(-7));
    }

    #[test]
    fn property_value_provider_reads_match_the_seeded_index() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let mut properties = Vec::new();
        for name in ["first", "second"] {
            let object = tx
                .create_object(
                    ObjectKind::NextObjid,
                    ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), name),
                )
                .unwrap();
            for property in ["appended", "replaced", "cleared"] {
                let uuid = tx
                    .define_property(
                        &object,
                        &object,
                        Symbol::mk(property),
                        &object,
                        BitEnum::new(),
                        Some(v_list(&[v_int(1)])),
                    )
                    .unwrap();
                properties.push((object, property, uuid));
            }
        }
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        for value in 2..5 {
            let mut tx = db.start_transaction();
            for (object, property, uuid) in &properties {
                match *property {
                    "appended" => {
                        let current = tx.retrieve_property(object, *uuid).unwrap().0.unwrap();
                        tx.set_property(object, *uuid, current.push(&v_int(value)).unwrap())
                            .unwrap();
                    }
                    "replaced" => {
                        tx.set_property(object, *uuid, v_list(&[v_int(value * 10)]))
                            .unwrap();
                    }
                    _ => {}
                }
            }
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        }
        let mut tx = db.start_transaction();
        for (object, property, uuid) in &properties {
            if *property == "cleared" {
                tx.clear_property(object, *uuid).unwrap();
            }
        }
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.stop().unwrap();
        drop(db);

        let mut eager_reopen_cfg = DatabaseConfig::for_test();
        eager_reopen_cfg.lazy_load = Some(false);
        let reopened = MoorDB::try_open(Some(path), eager_reopen_cfg).unwrap().0;
        assert!(
            property_value_records(&reopened)
                .iter()
                .any(|record| record.2 == PropertyValueRecordKind::ListAppend)
        );
        let root = reopened.snapshot_planes.load_root();
        let provider = reopened.relations.object_propvalues.provider();
        for (object, property, uuid) in &properties {
            let key = PropertyKey::new(object, *uuid);
            let seeded = root
                .object_propvalues
                .index_lookup(&key)
                .map(|entry| (entry.ts, entry.value.clone()));
            assert_eq!(provider.get(&key).unwrap(), seeded, "{object}.{property}");
            assert_eq!(seeded.is_none(), *property == "cleared");
        }

        let mut scanned = provider.scan(&|_, _| true).unwrap();
        let mut seeded = root
            .object_propvalues
            .iter()
            .map(|(key, entry)| (entry.ts, key.clone(), entry.value.clone()))
            .collect::<Vec<_>>();
        scanned.sort_by_key(|(_, key, _)| (key.obj(), key.uuid()));
        seeded.sort_by_key(|(_, key, _)| (key.obj(), key.uuid()));
        assert_eq!(scanned, seeded);
        assert_eq!(scanned.len(), 4);
    }

    #[test]
    fn reopen_rejects_a_corrupt_property_value_chain() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;

        let mut tx = db.start_transaction();
        let object = tx
            .create_object(ObjectKind::NextObjid, ObjAttrs::default())
            .unwrap();
        tx.define_property(
            &object,
            &object,
            Symbol::mk("value"),
            &object,
            BitEnum::new(),
            Some(v_int(1)),
        )
        .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.stop().unwrap();
        drop(db);

        let engine = open_engine(path, &DatabaseConfig::for_test()).unwrap();
        let values = engine
            .open_table("object_propvalues", &TableConfig::default())
            .unwrap();
        let (key, _) = engine
            .range(values, KeyRange::All)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table: values,
                key,
                value: ByteView::from(&b"corrupt"[..]),
            }))
            .unwrap();
        engine.sync().unwrap();
        drop(engine);

        let mut eager_reopen_cfg = DatabaseConfig::for_test();
        eager_reopen_cfg.lazy_load = Some(false);
        let Err(error) = MoorDB::try_open(Some(path), eager_reopen_cfg) else {
            panic!("database with a corrupt property-value chain was accepted");
        };
        assert!(matches!(
            error,
            DatabaseOpenError::SeedRelation {
                relation: "object_propvalues",
                ..
            }
        ));
    }

    #[test]
    fn reopen_rejects_a_missing_database_format_marker() {
        let tempdir = tempfile::tempdir().unwrap();
        let path_buf = tempdir.path().join("world.db");
        let path = path_buf.as_path();
        let db = MoorDB::try_open(Some(path), DatabaseConfig::for_test())
            .unwrap()
            .0;
        db.stop().unwrap();
        drop(db);

        let engine = open_engine(path, &DatabaseConfig::for_test()).unwrap();
        let sequences = engine
            .open_table("sequences", &TableConfig::default())
            .unwrap();
        engine
            .commit(&mut std::iter::once(WriteOp::Delete {
                table: sequences,
                key: ByteView::from(&b"__db_version__"[..]),
            }))
            .unwrap();
        engine.sync().unwrap();
        drop(engine);

        let Err(error) = MoorDB::try_open(Some(path), DatabaseConfig::for_test()) else {
            panic!("database without a format marker was accepted");
        };
        assert!(matches!(error, DatabaseOpenError::Format { .. }));
    }

    #[test]
    fn relation_compaction_only_rotates_selected_relation() {
        let config = DatabaseConfig::for_test();
        let supports_compaction = matches!(config.engine, None | Some(crate::EngineKind::Fjall));
        let db = MoorDB::try_open(None, config).unwrap().0;
        let mut tx = db.start_transaction();
        let object = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "test"),
            )
            .unwrap();
        tx.define_property(
            &object,
            &object,
            Symbol::mk("value"),
            &object,
            PropFlag::all_flags(),
            Some(v_int(1)),
        )
        .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        let outcome = db.compact_relations(&[DatabaseRelation::ObjectPropvalues]);
        if !supports_compaction {
            assert!(
                outcome
                    .unwrap_err()
                    .contains("does not support relation compaction")
            );
        } else {
            let results = outcome.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].relation, DatabaseRelation::ObjectPropvalues);
            assert_eq!(results[0].error, None);
        }
    }

    #[test]
    fn relation_compaction_returns_one_ordered_result_per_selection() {
        let config = DatabaseConfig::for_test();
        let supports_compaction = matches!(config.engine, None | Some(crate::EngineKind::Fjall));
        let db = MoorDB::try_open(None, config).unwrap().0;
        let selected = [
            DatabaseRelation::ObjectPropvalues,
            DatabaseRelation::ObjectPropflags,
        ];

        let outcome = db.compact_relations(&selected);
        if !supports_compaction {
            assert!(
                outcome
                    .unwrap_err()
                    .contains("does not support relation compaction")
            );
        } else {
            let results = outcome.unwrap();
            assert_eq!(results.len(), selected.len());
            assert_eq!(results[0].relation, selected[0]);
            assert_eq!(results[1].relation, selected[1]);
        }
    }

    #[test]
    fn commit_admission_timeout_does_not_publish_transaction() {
        let db = MoorDB::try_open(None, DatabaseConfig::for_test())
            .unwrap()
            .0;
        db.set_commit_queue_policy(Duration::ZERO, Duration::from_millis(10));
        let admission = db.batch_writer.hold_all_admission();
        let root_version = db.snapshot_planes.load_root().commit_version;
        let object = Obj::mk_id(1);
        let mut tx = db.start_transaction();
        tx.set_object_name(&object, "rejected".to_string()).unwrap();

        let error = tx.commit().unwrap_err();

        assert!(matches!(error, WorldStateError::DatabaseOverloaded(_)));
        assert_eq!(db.snapshot_planes.load_root().commit_version, root_version);
        assert!(matches!(
            db.start_transaction().get_object_name(&object),
            Err(WorldStateError::ObjectNotFound(_))
        ));

        drop(admission);
        let mut tx = db.start_transaction();
        tx.set_object_name(&object, "accepted".to_string()).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        assert_eq!(
            db.start_transaction().get_object_name(&object).unwrap(),
            "accepted"
        );
    }

    fn all_engine_kinds() -> Vec<crate::EngineKind> {
        vec![
            #[cfg(feature = "engine-fjall")]
            crate::EngineKind::Fjall,
            #[cfg(feature = "engine-sqlite")]
            crate::EngineKind::Sqlite,
            #[cfg(feature = "engine-redb")]
            crate::EngineKind::Redb,
        ]
    }

    #[test]
    fn lazy_load_starts_empty_preserves_committed_ts_and_falls_back_on_legacy_db() {
        for engine_kind in all_engine_kinds() {
            let tempdir = tempfile::tempdir().unwrap();
            let path_buf = tempdir.path().join("world.db");
            let path = path_buf.as_path();

            let mut eager_cfg = DatabaseConfig::for_test();
            eager_cfg.engine = Some(engine_kind);
            let db = MoorDB::try_open(Some(path), eager_cfg).unwrap().0;

            let mut tx = db.start_transaction();
            let object = tx
                .create_object(
                    ObjectKind::NextObjid,
                    ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "lazy test"),
                )
                .unwrap();
            let prop_uuid = tx
                .define_property(
                    &object,
                    &object,
                    Symbol::mk("greeting"),
                    &object,
                    BitEnum::new(),
                    Some(v_str("hello")),
                )
                .unwrap();
            let CommitResult::Success {
                timestamp: commit_ts,
                ..
            } = tx.commit().unwrap()
            else {
                panic!("initial commit failed");
            };
            db.stop().unwrap();
            drop(db);

            // Reopen with lazy_load = true: object_propvalues and object_verbs start empty,
            // committed_ts is restored from persisted COMMITTED_TS_KEY.
            let mut lazy_cfg = DatabaseConfig::for_test();
            lazy_cfg.engine = Some(engine_kind);
            lazy_cfg.lazy_load = Some(true);
            let reopened = MoorDB::try_open(Some(path), lazy_cfg.clone()).unwrap().0;
            {
                let root = reopened.snapshot_planes.load_root();
                assert_eq!(root.object_propvalues.len(), 0);
                assert_eq!(root.object_verbs.len(), 0);
                assert!(!root.object_propvalues.is_provider_fully_loaded());
                assert!(!root.object_verbs.is_provider_fully_loaded());
                assert_eq!(root.committed_ts, Timestamp(commit_ts));
            }
            let snapshot = reopened.create_snapshot().unwrap();
            assert_eq!(
                snapshot.get_property_value(&object, prop_uuid).unwrap().0,
                Some(v_str("hello"))
            );
            drop(snapshot);
            let tx = reopened.start_transaction();
            assert_eq!(
                tx.retrieve_property(&object, prop_uuid).unwrap().0,
                Some(v_str("hello"))
            );
            drop(tx);
            reopened.stop().unwrap();
            drop(reopened);

            // Simulate a pre-E2 legacy DB by deleting COMMITTED_TS_KEY from sequences.
            let engine = open_engine(path, &lazy_cfg).unwrap();
            let sequences = engine
                .open_table("sequences", &TableConfig::default())
                .unwrap();
            engine
                .commit(&mut std::iter::once(WriteOp::Delete {
                    table: sequences,
                    key: ByteView::from(COMMITTED_TS_KEY),
                }))
                .unwrap();
            engine.sync().unwrap();
            drop(engine);

            // Reopen lazily: header-only fallback recovers committed_ts and re-persists it.
            let legacy = MoorDB::try_open(Some(path), lazy_cfg.clone()).unwrap().0;
            {
                let root = legacy.snapshot_planes.load_root();
                assert_eq!(root.object_propvalues.len(), 0);
                assert_eq!(root.object_verbs.len(), 0);
                assert_eq!(root.committed_ts, Timestamp(commit_ts));
            }
            let persisted_ts = legacy
                .engine
                .get(legacy.sequences_table, COMMITTED_TS_KEY)
                .unwrap()
                .expect("legacy fallback should persist COMMITTED_TS_KEY");
            assert_eq!(
                u64::from_le_bytes(persisted_ts.as_ref().try_into().unwrap()),
                commit_ts
            );
            legacy.stop().unwrap();
        }
    }

    #[test]
    fn lazy_load_list_append_overwrite_and_clear_maintain_clean_chains() {
        for engine_kind in all_engine_kinds() {
            let tempdir = tempfile::tempdir().unwrap();
            let path_buf = tempdir.path().join("world.db");
            let path = path_buf.as_path();

            let mut cfg = DatabaseConfig::for_test();
            cfg.engine = Some(engine_kind);
            cfg.lazy_load = Some(true);

            let db = MoorDB::try_open(Some(path), cfg.clone()).unwrap().0;
            let mut tx = db.start_transaction();
            let object = tx
                .create_object(
                    ObjectKind::NextObjid,
                    ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "append test"),
                )
                .unwrap();
            let prop_uuid = tx
                .define_property(
                    &object,
                    &object,
                    Symbol::mk("items"),
                    &object,
                    BitEnum::new(),
                    Some(v_list(&[v_int(1), v_int(2)])),
                )
                .unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
            db.stop().unwrap();
            drop(db);

            // Reopen lazily (cold property_value_chains cache and empty object_propvalues index).
            let reopened = MoorDB::try_open(Some(path), cfg.clone()).unwrap().0;
            assert_eq!(
                reopened.snapshot_planes.load_root().object_propvalues.len(),
                0
            );

            let mut tx = reopened.start_transaction();
            let current = tx.retrieve_property(&object, prop_uuid).unwrap().0.unwrap();
            let appended = current.push(&v_int(3)).unwrap();
            tx.set_property(&object, prop_uuid, appended.clone())
                .unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
            reopened.wait_for_persistence().unwrap();

            // Must have produced a ListAppend record (thanks to base_index overlay + lazy chain load).
            let records = property_value_records(&reopened);
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].2, PropertyValueRecordKind::Full);
            assert_eq!(records[1].2, PropertyValueRecordKind::ListAppend);
            assert!(records[1].1 > records[0].1);
            reopened.stop().unwrap();
            drop(reopened);

            // Reopen again lazily, verify reconstruction, then overwrite and ensure old chain is pruned.
            let reopened2 = MoorDB::try_open(Some(path), cfg.clone()).unwrap().0;
            let mut tx = reopened2.start_transaction();
            assert_eq!(
                tx.retrieve_property(&object, prop_uuid).unwrap().0,
                Some(appended)
            );
            tx.set_property(&object, prop_uuid, v_list(&[v_int(99)]))
                .unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
            reopened2.wait_for_persistence().unwrap();

            let records = property_value_records(&reopened2);
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].2, PropertyValueRecordKind::Full);
            reopened2.stop().unwrap();
            drop(reopened2);

            // Reopen lazily once more and clear property; no orphan records may remain.
            let reopened3 = MoorDB::try_open(Some(path), cfg).unwrap().0;
            let mut tx = reopened3.start_transaction();
            tx.clear_property(&object, prop_uuid).unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
            reopened3.wait_for_persistence().unwrap();
            assert!(property_value_records(&reopened3).is_empty());
            reopened3.stop().unwrap();
        }
    }
    #[test]
    fn in_memory_snapshot_isolates_concurrent_writes_and_exports_cleanly() {
        let db = MoorDB::try_open(None, DatabaseConfig::default()).unwrap().0;
        let meta_key = Symbol::mk("import_export_id");

        let mut tx = db.start_transaction();
        let parent = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "parent"),
            )
            .unwrap();
        let child = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, parent, NOTHING, BitEnum::new(), "child"),
            )
            .unwrap();
        let prop_uuid = tx
            .define_property(
                &parent,
                &parent,
                Symbol::mk("payload"),
                &parent,
                BitEnum::new(),
                Some(v_int(1)),
            )
            .unwrap();
        tx.set_property(&child, prop_uuid, v_int(2)).unwrap();
        tx.set_last_move_at(&child, parent, 123).unwrap();
        let last_move = tx.get_last_move(&child).unwrap();
        tx.set_max_object(100);
        tx.set_object_metadata(&parent, meta_key, v_int(100))
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

        let snapshot = db.create_snapshot().unwrap();

        // Mutate live state and run Fjall compaction while the snapshot is held.
        let mut tx = db.start_transaction();
        tx.set_object_name(&parent, "parent-mutated".to_string())
            .unwrap();
        tx.set_property(&parent, prop_uuid, v_int(10)).unwrap();
        tx.set_property(&child, prop_uuid, v_int(20)).unwrap();
        tx.set_max_object(101);
        tx.clear_object_metadata(&parent, meta_key).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        let compact = db
            .compact_relations(&[DatabaseRelation::ObjectPropvalues])
            .unwrap();
        assert_eq!(compact.len(), 1);
        assert_eq!(compact[0].error, None);

        // Held snapshot must still observe the pre-mutation state and export both objects.
        assert_eq!(
            snapshot.get_object(&parent).unwrap().name().as_deref(),
            Some("parent")
        );
        assert_eq!(
            snapshot.get_property_value(&parent, prop_uuid).unwrap().0,
            Some(v_int(1))
        );
        assert_eq!(
            snapshot.get_property_value(&child, prop_uuid).unwrap().0,
            Some(v_int(2))
        );
        let mut export = snapshot.begin_export(&[meta_key]).unwrap();
        assert_eq!(export.object_count(), 2);
        let mut exported = Vec::new();
        while let Some(obj) = export.next_object().unwrap() {
            exported.push(obj);
        }
        let exp_parent = exported.iter().find(|o| o.oid == parent).unwrap();
        assert_eq!(exp_parent.name, "parent");
        assert_eq!(exp_parent.metadata, vec![(meta_key, v_int(100))]);
        assert_eq!(
            exp_parent
                .properties
                .iter()
                .find(|p| p.definition.uuid() == prop_uuid)
                .unwrap()
                .value,
            Some(v_int(1))
        );
        let exp_child = exported.iter().find(|o| o.oid == child).unwrap();
        assert_eq!(exp_child.name, "child");
        assert_eq!(exp_child.last_move, Some(last_move));
        assert_eq!(snapshot.max_object().unwrap(), Obj::mk_id(100));
        assert_eq!(
            exp_child
                .properties
                .iter()
                .find(|p| p.definition.uuid() == prop_uuid)
                .unwrap()
                .value,
            Some(v_int(2))
        );
    }
}

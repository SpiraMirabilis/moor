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

//! Background evictor, tombstone GC, and paging counters for `object_propvalues` and `object_verbs`.
//!
//! Safety invariants enforced on every eviction and tombstone removal:
//! 1. `commit_version <= batch_writer.completed_version()` (persisted on disk).
//! 2. `commit_version <= active_tx_registry.oldest_live_commit_version(root.commit_version)`
//!    (no live transaction snapshot can still need this entry or tombstone).
//! 3. Inside `root_state.rcu(...)`, each victim key's exact `commit_version` is re-verified so an
//!    intervening write to that key is never accidentally evicted.

use super::active_tx::ActiveTxRegistry;
use super::recency::RecencyTable;
use super::snapshot_planes::{PagedFaultIns, SnapshotPlanes};
use crate::model::{PropertyKey, VerbKey};
use crate::tx::PagedEntryMeta;
use ahash::AHashMap;
use moor_var::ByteSized;
use rand::RngExt;
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::thread::JoinHandle;
use std::time::Duration;
use tracing::{debug, warn};

const MAX_VICTIMS_PER_RCU: usize = 512;
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);
const THRASH_WINDOW_SECS: u32 = 60;
const THRASH_WARN_COOLDOWN_SECS: u32 = 3600;
const MAX_RECENTLY_EVICTED_TRACKED: usize = 65_536;

/// Snapshot of paging and eviction metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PagingStats {
    pub paged_loads: u64,
    pub evictions: u64,
    pub evicted_bytes: u64,
    pub reloads: u64,
    pub tombstones_gc: u64,
    pub cached_propvalue_bytes: usize,
    pub cached_verb_bytes: usize,
    pub cached_propvalues: usize,
    pub cached_verbs: usize,
    pub propvalue_tombstones: usize,
    pub verb_tombstones: usize,
}

/// Atomic counters for paged loads, evictions, reloads, and tombstone GC.
#[derive(Default)]
pub(crate) struct PagingCounters {
    pub(crate) paged_loads: AtomicU64,
    pub(crate) evictions: AtomicU64,
    pub(crate) evicted_bytes: AtomicU64,
    pub(crate) reloads: AtomicU64,
    pub(crate) tombstones_gc: AtomicU64,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
enum EvictedKey {
    PropValue(PropertyKey),
    Verb(VerbKey),
}

struct ThrashTracker {
    recently_evicted: AHashMap<EvictedKey, u32>,
    window_start_sec: u32,
    reloaded_bytes_in_window: usize,
    last_warn_sec: Option<u32>,
}

impl ThrashTracker {
    fn new() -> Self {
        Self {
            recently_evicted: AHashMap::new(),
            window_start_sec: 0,
            reloaded_bytes_in_window: 0,
            last_warn_sec: None,
        }
    }

    fn record_evictions(&mut self, keys: impl IntoIterator<Item = EvictedKey>, now_sec: u32) {
        self.prune(now_sec);
        for key in keys {
            if self.recently_evicted.len() >= MAX_RECENTLY_EVICTED_TRACKED {
                break;
            }
            self.recently_evicted.insert(key, now_sec);
        }
    }

    fn prune(&mut self, now_sec: u32) {
        if self.recently_evicted.is_empty() {
            return;
        }
        self.recently_evicted
            .retain(|_, evict_sec| now_sec.saturating_sub(*evict_sec) <= THRASH_WINDOW_SECS);
    }

    fn check_reloads(
        &mut self,
        fault_ins: &PagedFaultIns,
        now_sec: u32,
        limit_bytes: usize,
    ) -> u64 {
        if self.recently_evicted.is_empty() {
            return 0;
        }
        if now_sec.saturating_sub(self.window_start_sec) > THRASH_WINDOW_SECS {
            self.window_start_sec = now_sec;
            self.reloaded_bytes_in_window = 0;
        }

        let mut reload_count = 0_u64;
        for (key, entry) in &fault_ins.object_propvalues {
            let ek = EvictedKey::PropValue(key.clone());
            if let Some(evict_sec) = self.recently_evicted.remove(&ek)
                && now_sec.saturating_sub(evict_sec) <= THRASH_WINDOW_SECS
            {
                reload_count += 1;
                self.reloaded_bytes_in_window = self
                    .reloaded_bytes_in_window
                    .saturating_add(entry.value.size_bytes());
            }
        }
        for (key, entry) in &fault_ins.object_verbs {
            let ek = EvictedKey::Verb(key.clone());
            if let Some(evict_sec) = self.recently_evicted.remove(&ek)
                && now_sec.saturating_sub(evict_sec) <= THRASH_WINDOW_SECS
            {
                reload_count += 1;
                self.reloaded_bytes_in_window = self
                    .reloaded_bytes_in_window
                    .saturating_add(entry.value.size_bytes());
            }
        }

        if limit_bytes > 0
            && self.reloaded_bytes_in_window >= limit_bytes / 4
            && self
                .last_warn_sec
                .is_none_or(|last| now_sec.saturating_sub(last) >= THRASH_WARN_COOLDOWN_SECS)
        {
            self.last_warn_sec = Some(now_sec);
            warn!(
                reloaded_bytes = self.reloaded_bytes_in_window,
                limit_bytes,
                "Paged database cache thrashing detected: reloaded {} KiB within {}s of eviction (limit {} MiB); consider increasing db_cache_mb",
                self.reloaded_bytes_in_window / 1024,
                THRASH_WINDOW_SECS,
                limit_bytes / (1024 * 1024),
            );
        }

        reload_count
    }
}

struct WakeState {
    stopped: bool,
    signaled: bool,
}

/// Optional aggressive eviction mode controlled by `MOOR_TEST_EVICT_MODE` (`all` or `random`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TestEvictMode {
    None,
    All,
    Random,
}

impl TestEvictMode {
    pub(crate) fn from_env() -> Self {
        match std::env::var("MOOR_TEST_EVICT_MODE")
            .ok()
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("all") => Self::All,
            Some("random") => Self::Random,
            _ => Self::None,
        }
    }
}

/// Shared state accessed by both `MoorDB` hot paths and the background evictor thread.
pub(crate) struct EvictorShared {
    snapshot_planes: Arc<SnapshotPlanes>,
    active_tx_registry: Arc<ActiveTxRegistry>,
    recency: Arc<RecencyTable>,
    completed_version: Arc<AtomicU64>,
    counters: Arc<PagingCounters>,
    /// Memory budget in bytes (`0` = disabled). Takes precedence over `cache_seconds`.
    limit_bytes: AtomicUsize,
    /// Idle eviction age in seconds (`0` = disabled; ignored when `limit_bytes > 0`).
    cache_seconds: AtomicU64,
    /// Aggressive test eviction mode from `MOOR_TEST_EVICT_MODE`.
    test_evict_mode: TestEvictMode,
    /// Fast-path flag avoiding thrash-tracker lock when nothing has been evicted recently.
    has_recently_evicted: AtomicBool,
    thrash: Mutex<ThrashTracker>,
    wake_lock: Mutex<WakeState>,
    wake_cv: Condvar,
}

impl EvictorShared {
    #[inline]
    pub(crate) fn limit_bytes(&self) -> usize {
        self.limit_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn cache_seconds(&self) -> u64 {
        self.cache_seconds.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn has_active_policy(&self) -> bool {
        self.limit_bytes() > 0
            || self.cache_seconds() > 0
            || self.test_evict_mode != TestEvictMode::None
    }

    /// Record faulted-in paged entries for counters, thrash tracking, and immediate eviction wake.
    pub(crate) fn record_fault_ins(&self, fault_ins: &PagedFaultIns) {
        let loaded = (fault_ins.object_propvalues.len() + fault_ins.object_verbs.len()) as u64;
        if loaded == 0 {
            return;
        }
        self.counters
            .paged_loads
            .fetch_add(loaded, Ordering::Relaxed);

        if self.has_recently_evicted.load(Ordering::Acquire) {
            let now_sec = self.recency.now_sec();
            let limit_bytes = self.limit_bytes();
            let mut thrash = self.thrash.lock().expect("thrash lock");
            let reloads = thrash.check_reloads(fault_ins, now_sec, limit_bytes);
            if thrash.recently_evicted.is_empty() {
                self.has_recently_evicted.store(false, Ordering::Release);
            }
            drop(thrash);
            if reloads > 0 {
                self.counters.reloads.fetch_add(reloads, Ordering::Relaxed);
            }
        }

        self.maybe_notify_pressure();
    }

    /// Wake the evictor if cached bytes currently exceed `limit_bytes` (or if aggressive test
    /// eviction mode is active).
    pub(crate) fn maybe_notify_pressure(&self) {
        if self.test_evict_mode != TestEvictMode::None {
            self.notify();
            return;
        }
        let limit = self.limit_bytes();
        if limit == 0 {
            return;
        }
        let root = self.snapshot_planes.load_root();
        let total = root.object_propvalues.total_bytes() + root.object_verbs.total_bytes();
        if total > limit {
            self.notify();
        }
    }

    pub(crate) fn notify(&self) {
        let mut wake = self.wake_lock.lock().expect("evictor wake lock");
        if !wake.signaled {
            wake.signaled = true;
            self.wake_cv.notify_one();
        }
    }

    /// Update runtime cache limits (`None` or `Some(0)` disables a limit).
    pub(crate) fn update_limits(&self, cache_mb: Option<usize>, cache_seconds: Option<u64>) {
        let limit_bytes = cache_mb
            .unwrap_or(0)
            .saturating_mul(1024)
            .saturating_mul(1024);
        let idle_secs = cache_seconds.unwrap_or(0);
        if limit_bytes > 0 && idle_secs > 0 {
            warn!(
                db_cache_mb = cache_mb.unwrap_or(0),
                db_cache_seconds = idle_secs,
                "Both db_cache_mb and db_cache_seconds are set; db_cache_mb takes precedence"
            );
        }
        self.limit_bytes.store(limit_bytes, Ordering::Relaxed);
        self.cache_seconds.store(idle_secs, Ordering::Relaxed);
        if limit_bytes > 0 || idle_secs > 0 {
            self.notify();
        }
    }

    fn safe_version(&self, root_commit_version: u64) -> u64 {
        let persisted = self.completed_version.load(Ordering::Acquire);
        let oldest_live = self
            .active_tx_registry
            .oldest_live_commit_version(root_commit_version);
        persisted.min(oldest_live)
    }

    /// Run one full GC + policy-based eviction pass synchronously.
    /// Returns the number of evicted present entries (excluding GC'd tombstones).
    pub(crate) fn run_sweep(&self) -> usize {
        self.gc_tombstones_all();

        let limit_bytes = self.limit_bytes();
        if limit_bytes > 0 {
            return self.evict_for_memory_limit(limit_bytes);
        }

        let idle_secs = self.cache_seconds();
        if idle_secs > 0 {
            return self.evict_for_idle_time(idle_secs);
        }

        0
    }

    /// Synchronously evict ALL eligible `Present` entries (ignoring `REF_BIT` and cache limits)
    /// and GC all eligible tombstones. Used by E8 evict-all testing.
    pub(crate) fn evict_all_eligible(&self) -> usize {
        self.gc_tombstones_all();
        let mut total_evicted = 0;

        loop {
            let root = self.snapshot_planes.load_root();
            let safe_v = self.safe_version(root.commit_version);

            let mut prop_victims: Vec<(PropertyKey, u64)> = Vec::new();
            for (k, meta) in root.object_propvalues.iter_paged_meta() {
                if prop_victims.len() >= MAX_VICTIMS_PER_RCU {
                    break;
                }
                if let PagedEntryMeta::Present { commit_version, .. } = meta
                    && commit_version <= safe_v
                {
                    prop_victims.push((k.clone(), commit_version));
                }
            }

            let mut verb_victims: Vec<(VerbKey, u64)> = Vec::new();
            let remaining = MAX_VICTIMS_PER_RCU.saturating_sub(prop_victims.len());
            if remaining > 0 {
                for (k, meta) in root.object_verbs.iter_paged_meta() {
                    if verb_victims.len() >= remaining {
                        break;
                    }
                    if let PagedEntryMeta::Present { commit_version, .. } = meta
                        && commit_version <= safe_v
                    {
                        verb_victims.push((k.clone(), commit_version));
                    }
                }
            }

            if prop_victims.is_empty() && verb_victims.is_empty() {
                break;
            }

            let evicted = self.apply_eviction_batch(&prop_victims, &verb_victims);
            if evicted == 0 {
                break;
            }
            total_evicted += evicted;
        }

        total_evicted
    }

    /// Synchronously evict a random `fraction` (in `[0.0, 1.0]`) of eligible `Present` entries
    /// and GC eligible tombstones. Used by E8 randomized eviction stress tests.
    pub(crate) fn evict_random_eligible(&self, fraction: f64) -> usize {
        self.gc_tombstones_all();
        let fraction = fraction.clamp(0.0, 1.0);
        if fraction == 0.0 {
            return 0;
        }

        let root = self.snapshot_planes.load_root();
        let safe_v = self.safe_version(root.commit_version);
        let mut rng = rand::rng();

        let mut prop_victims = Vec::new();
        for (k, meta) in root.object_propvalues.iter_paged_meta() {
            if let PagedEntryMeta::Present { commit_version, .. } = meta
                && commit_version <= safe_v
                && rng.random_bool(fraction)
            {
                prop_victims.push((k.clone(), commit_version));
            }
        }

        let mut verb_victims = Vec::new();
        for (k, meta) in root.object_verbs.iter_paged_meta() {
            if let PagedEntryMeta::Present { commit_version, .. } = meta
                && commit_version <= safe_v
                && rng.random_bool(fraction)
            {
                verb_victims.push((k.clone(), commit_version));
            }
        }

        let mut total_evicted = 0;
        for chunk in prop_victims.chunks(MAX_VICTIMS_PER_RCU) {
            total_evicted += self.apply_eviction_batch(chunk, &[]);
        }
        for chunk in verb_victims.chunks(MAX_VICTIMS_PER_RCU) {
            total_evicted += self.apply_eviction_batch(&[], chunk);
        }
        total_evicted
    }

    fn gc_tombstones_all(&self) {
        loop {
            let root = self.snapshot_planes.load_root();
            if root.object_propvalues.tombstone_count() == 0
                && root.object_verbs.tombstone_count() == 0
            {
                return;
            }
            let safe_v = self.safe_version(root.commit_version);

            let mut prop_tombstones = Vec::new();
            if root.object_propvalues.tombstone_count() > 0 {
                for (k, meta) in root.object_propvalues.iter_paged_meta() {
                    if prop_tombstones.len() >= MAX_VICTIMS_PER_RCU {
                        break;
                    }
                    if let PagedEntryMeta::Tombstone { commit_version } = meta
                        && commit_version <= safe_v
                    {
                        prop_tombstones.push((k.clone(), commit_version));
                    }
                }
            }

            let mut verb_tombstones = Vec::new();
            let remaining = MAX_VICTIMS_PER_RCU.saturating_sub(prop_tombstones.len());
            if remaining > 0 && root.object_verbs.tombstone_count() > 0 {
                for (k, meta) in root.object_verbs.iter_paged_meta() {
                    if verb_tombstones.len() >= remaining {
                        break;
                    }
                    if let PagedEntryMeta::Tombstone { commit_version } = meta
                        && commit_version <= safe_v
                    {
                        verb_tombstones.push((k.clone(), commit_version));
                    }
                }
            }

            if prop_tombstones.is_empty() && verb_tombstones.is_empty() {
                return;
            }

            let mut removed = 0_u64;
            self.snapshot_planes.update_non_write_root(|current| {
                let mut local_removed = 0_u64;
                let next_props = if !prop_tombstones.is_empty() {
                    let mut idx = current.object_propvalues.fork();
                    let mut any = false;
                    for (k, cv) in &prop_tombstones {
                        if idx.gc_tombstone_if_version(k, *cv) {
                            any = true;
                            local_removed += 1;
                        }
                    }
                    any.then(|| Arc::from(idx))
                } else {
                    None
                };
                let next_verbs = if !verb_tombstones.is_empty() {
                    let mut idx = current.object_verbs.fork();
                    let mut any = false;
                    for (k, cv) in &verb_tombstones {
                        if idx.gc_tombstone_if_version(k, *cv) {
                            any = true;
                            local_removed += 1;
                        }
                    }
                    any.then(|| Arc::from(idx))
                } else {
                    None
                };
                if next_props.is_none() && next_verbs.is_none() {
                    removed = 0;
                    return None;
                }
                removed = local_removed;
                let mut next = (**current).clone();
                if let Some(p) = next_props {
                    next.object_propvalues = p;
                }
                if let Some(v) = next_verbs {
                    next.object_verbs = v;
                }
                Some(next)
            });

            if removed == 0 {
                return;
            }
            self.counters
                .tombstones_gc
                .fetch_add(removed, Ordering::Relaxed);
        }
    }

    fn evict_for_memory_limit(&self, limit_bytes: usize) -> usize {
        let root = self.snapshot_planes.load_root();
        let initial_total = root.object_propvalues.total_bytes() + root.object_verbs.total_bytes();
        if initial_total <= limit_bytes {
            return 0;
        }
        // 10% hysteresis below limit_bytes to avoid continuous micro-evictions.
        let low_watermark = limit_bytes - (limit_bytes / 10);
        let mut total_evicted = 0;

        // Up to two clock passes: pass 0 gives referenced objects a second chance by clearing
        // REF_BIT; pass 1 evicts entries whose REF_BIT was cleared if still above low_watermark.
        for _pass in 0..2 {
            loop {
                let root = self.snapshot_planes.load_root();
                let current_total =
                    root.object_propvalues.total_bytes() + root.object_verbs.total_bytes();
                if current_total <= low_watermark {
                    return total_evicted;
                }
                let bytes_to_free = current_total - low_watermark;
                let safe_v = self.safe_version(root.commit_version);

                let mut prop_victims = Vec::new();
                let mut verb_victims = Vec::new();
                let mut planned_bytes = 0_usize;

                for (k, meta) in root.object_propvalues.iter_paged_meta() {
                    if prop_victims.len() >= MAX_VICTIMS_PER_RCU || planned_bytes >= bytes_to_free {
                        break;
                    }
                    if let PagedEntryMeta::Present {
                        commit_version,
                        approx_bytes,
                    } = meta
                        && commit_version <= safe_v
                        && !self.recency.check_and_clear_ref(&k.obj())
                    {
                        prop_victims.push((k.clone(), commit_version));
                        planned_bytes = planned_bytes.saturating_add(approx_bytes);
                    }
                }

                let remaining = MAX_VICTIMS_PER_RCU.saturating_sub(prop_victims.len());
                if remaining > 0 && planned_bytes < bytes_to_free {
                    for (k, meta) in root.object_verbs.iter_paged_meta() {
                        if verb_victims.len() >= remaining || planned_bytes >= bytes_to_free {
                            break;
                        }
                        if let PagedEntryMeta::Present {
                            commit_version,
                            approx_bytes,
                        } = meta
                            && commit_version <= safe_v
                            && !self.recency.check_and_clear_ref(&k.obj())
                        {
                            verb_victims.push((k.clone(), commit_version));
                            planned_bytes = planned_bytes.saturating_add(approx_bytes);
                        }
                    }
                }

                if prop_victims.is_empty() && verb_victims.is_empty() {
                    break;
                }

                let evicted = self.apply_eviction_batch(&prop_victims, &verb_victims);
                if evicted == 0 {
                    break;
                }
                total_evicted += evicted;
            }
        }

        total_evicted
    }

    fn evict_for_idle_time(&self, idle_secs: u64) -> usize {
        let now_sec = self.recency.now_sec();
        let mut total_evicted = 0;

        loop {
            let root = self.snapshot_planes.load_root();
            let safe_v = self.safe_version(root.commit_version);

            let mut prop_victims = Vec::new();
            for (k, meta) in root.object_propvalues.iter_paged_meta() {
                if prop_victims.len() >= MAX_VICTIMS_PER_RCU {
                    break;
                }
                if let PagedEntryMeta::Present { commit_version, .. } = meta
                    && commit_version <= safe_v
                    && self.recency.idle_seconds(&k.obj(), now_sec) >= idle_secs
                {
                    prop_victims.push((k.clone(), commit_version));
                }
            }

            let mut verb_victims = Vec::new();
            let remaining = MAX_VICTIMS_PER_RCU.saturating_sub(prop_victims.len());
            if remaining > 0 {
                for (k, meta) in root.object_verbs.iter_paged_meta() {
                    if verb_victims.len() >= remaining {
                        break;
                    }
                    if let PagedEntryMeta::Present { commit_version, .. } = meta
                        && commit_version <= safe_v
                        && self.recency.idle_seconds(&k.obj(), now_sec) >= idle_secs
                    {
                        verb_victims.push((k.clone(), commit_version));
                    }
                }
            }

            if prop_victims.is_empty() && verb_victims.is_empty() {
                break;
            }

            let evicted = self.apply_eviction_batch(&prop_victims, &verb_victims);
            if evicted == 0 {
                break;
            }
            total_evicted += evicted;
        }

        total_evicted
    }

    fn apply_eviction_batch(
        &self,
        prop_victims: &[(PropertyKey, u64)],
        verb_victims: &[(VerbKey, u64)],
    ) -> usize {
        if prop_victims.is_empty() && verb_victims.is_empty() {
            return 0;
        }

        let mut evicted_count = 0_usize;
        let mut evicted_bytes = 0_usize;
        let mut actually_evicted_keys: Vec<EvictedKey> = Vec::new();

        self.snapshot_planes.update_non_write_root(|current| {
            let mut local_count = 0_usize;
            let mut local_bytes = 0_usize;
            let mut local_keys = Vec::new();

            let next_props = if !prop_victims.is_empty() {
                let mut idx = current.object_propvalues.fork();
                let mut any = false;
                for (k, cv) in prop_victims {
                    if let Some(bytes) = idx.evict_if_version(k, *cv) {
                        any = true;
                        local_count += 1;
                        local_bytes = local_bytes.saturating_add(bytes);
                        local_keys.push(EvictedKey::PropValue(k.clone()));
                    }
                }
                any.then(|| Arc::from(idx))
            } else {
                None
            };

            let next_verbs = if !verb_victims.is_empty() {
                let mut idx = current.object_verbs.fork();
                let mut any = false;
                for (k, cv) in verb_victims {
                    if let Some(bytes) = idx.evict_if_version(k, *cv) {
                        any = true;
                        local_count += 1;
                        local_bytes = local_bytes.saturating_add(bytes);
                        local_keys.push(EvictedKey::Verb(k.clone()));
                    }
                }
                any.then(|| Arc::from(idx))
            } else {
                None
            };

            if next_props.is_none() && next_verbs.is_none() {
                evicted_count = 0;
                evicted_bytes = 0;
                actually_evicted_keys.clear();
                return None;
            }

            evicted_count = local_count;
            evicted_bytes = local_bytes;
            actually_evicted_keys = local_keys;
            let mut next = (**current).clone();
            if let Some(p) = next_props {
                next.object_propvalues = p;
            }
            if let Some(v) = next_verbs {
                next.object_verbs = v;
            }
            Some(next)
        });

        if evicted_count > 0 {
            self.counters
                .evictions
                .fetch_add(evicted_count as u64, Ordering::Relaxed);
            self.counters
                .evicted_bytes
                .fetch_add(evicted_bytes as u64, Ordering::Relaxed);
            let now_sec = self.recency.now_sec();
            let mut thrash = self.thrash.lock().expect("thrash lock");
            thrash.record_evictions(actually_evicted_keys, now_sec);
            self.has_recently_evicted.store(true, Ordering::Release);
            debug!(
                evicted_count,
                evicted_bytes, "Evicted paged relation entries"
            );
        }

        evicted_count
    }
}

/// Handle to the background evictor thread owned by `MoorDB`.
pub(crate) struct Evictor {
    shared: Arc<EvictorShared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Evictor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        snapshot_planes: Arc<SnapshotPlanes>,
        active_tx_registry: Arc<ActiveTxRegistry>,
        recency: Arc<RecencyTable>,
        completed_version: Arc<AtomicU64>,
        counters: Arc<PagingCounters>,
        cache_mb: Option<usize>,
        cache_seconds: Option<u64>,
        test_evict_mode: TestEvictMode,
    ) -> Self {
        let shared = Arc::new(EvictorShared {
            snapshot_planes,
            active_tx_registry,
            recency,
            completed_version,
            counters,
            limit_bytes: AtomicUsize::new(0),
            cache_seconds: AtomicU64::new(0),
            test_evict_mode,
            has_recently_evicted: AtomicBool::new(false),
            thrash: Mutex::new(ThrashTracker::new()),
            wake_lock: Mutex::new(WakeState {
                stopped: false,
                signaled: false,
            }),
            wake_cv: Condvar::new(),
        });
        shared.update_limits(cache_mb, cache_seconds);

        let worker_shared = Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("moor-db-evictor".to_string())
            .spawn(move || Self::worker_loop(worker_shared))
            .expect("failed to spawn moor-db-evictor thread");

        Self {
            shared,
            thread: Mutex::new(Some(handle)),
        }
    }

    pub(crate) fn shared(&self) -> &Arc<EvictorShared> {
        &self.shared
    }

    fn worker_loop(shared: Arc<EvictorShared>) {
        loop {
            {
                let mut wake = shared.wake_lock.lock().expect("evictor wake lock");
                if wake.stopped {
                    return;
                }
                if !wake.signaled {
                    let has_work_policy = shared.has_active_policy() || {
                        let root = shared.snapshot_planes.load_root();
                        root.object_propvalues.tombstone_count() > 0
                            || root.object_verbs.tombstone_count() > 0
                    };
                    if has_work_policy {
                        let interval = if shared.test_evict_mode != TestEvictMode::None {
                            Duration::from_millis(5)
                        } else {
                            SWEEP_INTERVAL
                        };
                        let (guard, _) = shared
                            .wake_cv
                            .wait_timeout(wake, interval)
                            .expect("evictor condvar wait");
                        wake = guard;
                    } else {
                        wake = shared.wake_cv.wait(wake).expect("evictor condvar wait");
                    }
                    if wake.stopped {
                        return;
                    }
                }
                wake.signaled = false;
            }

            match shared.test_evict_mode {
                TestEvictMode::All => {
                    shared.evict_all_eligible();
                }
                TestEvictMode::Random => {
                    shared.evict_random_eligible(0.5);
                }
                TestEvictMode::None => {
                    shared.run_sweep();
                }
            }
        }
    }

    /// Stop the background evictor thread cleanly and join it.
    pub(crate) fn stop(&self) {
        {
            let mut wake = self.shared.wake_lock.lock().expect("evictor wake lock");
            wake.stopped = true;
            wake.signaled = true;
            self.shared.wake_cv.notify_all();
        }
        let handle = self.thread.lock().expect("evictor thread lock").take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

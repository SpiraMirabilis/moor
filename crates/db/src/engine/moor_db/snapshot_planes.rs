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

use super::active_tx::ActiveTxGuard;
use super::commit_pipeline::RootPublication;
use super::recency::RecencyTable;
use super::{Caches, Relations, SequenceState, WorldStateSnapshot};
use crate::model::{PropertyKey, VerbKey};
use crate::tx::{Entry, RelationCodomain, RelationDomain, RelationIndex, Tx};
use arc_swap::ArcSwap;
use moor_var::{Var, program::ProgramType};
use std::sync::Arc;

/// Read-mostly cache publication metadata.
///
/// `commit_version` tracks the world snapshot commit version that the cache publication is
/// valid for, so startup can avoid mixing caches across snapshot commit versions.
struct CachePublication {
    commit_version: u64,
    caches: Arc<Caches>,
}

/// Paged relation entries faulted in from disk during a transaction.
#[derive(Default)]
pub(crate) struct PagedFaultIns {
    pub(crate) object_propvalues: Vec<(PropertyKey, Entry<Var>)>,
    pub(crate) object_verbs: Vec<(VerbKey, Entry<ProgramType>)>,
}

impl PagedFaultIns {
    pub(crate) fn is_empty(&self) -> bool {
        self.object_propvalues.is_empty() && self.object_verbs.is_empty()
    }
}

/// Insert faulted-in entries into a paged index without overwriting existing `Present` or
/// `Tombstone` entries. Returns the original `Arc` untouched when nothing was inserted.
pub(crate) fn fold_fault_ins_into_index<Domain, Codomain>(
    index: Arc<dyn RelationIndex<Domain, Codomain>>,
    fault_ins: &[(Domain, Entry<Codomain>)],
) -> Arc<dyn RelationIndex<Domain, Codomain>>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    if fault_ins.is_empty() {
        return index;
    }
    let mut forked = index.fork();
    let mut inserted_any = false;
    for (domain, entry) in fault_ins {
        if forked.insert_fault_in(entry.ts, domain.clone(), entry.value.clone()) {
            inserted_any = true;
        }
    }
    if inserted_any {
        Arc::from(forked)
    } else {
        index
    }
}

/// Result of attempting to publish a write root snapshot via CAS.
pub(super) enum PublishOutcome {
    /// Both `commit_version` and `root_generation` matched; write root published.
    Published,
    /// `commit_version` matched, but `root_generation` changed (intervening fault-in,
    /// eviction, or tombstone GC). Writer can cheaply rebuild on this newer root without
    /// conflict checking or consuming a rebase attempt.
    NonWriteRace(Arc<WorldStateSnapshot>),
    /// `commit_version` changed; another writer committed first. Full rebase required.
    WriteRace,
}

/// Coordinates publication and consumption of world snapshot state.
///
/// We keep root indexes/version and read-mostly resolution caches in separate
/// atomic planes so read-only cache commits can publish without rewriting the
/// root snapshot pointer.
pub(crate) struct SnapshotPlanes {
    root_state: ArcSwap<WorldStateSnapshot>,
    cache_publication: ArcSwap<CachePublication>,
}

impl SnapshotPlanes {
    /// Initialize both publication planes from the same initial root snapshot.
    pub(super) fn new(initial_root: Arc<WorldStateSnapshot>) -> Self {
        initial_root.caches.record_published_sizes();
        let initial_cache_publication = Arc::new(CachePublication {
            commit_version: initial_root.commit_version,
            caches: initial_root.caches.clone(),
        });
        Self {
            root_state: ArcSwap::new(initial_root),
            cache_publication: ArcSwap::new(initial_cache_publication),
        }
    }

    /// Load a consistent startup snapshot and the caches a new transaction will fork from.
    ///
    /// If the cache sidecar matches the root snapshot commit version, use it. Otherwise,
    /// fall back to caches embedded in the root snapshot.
    pub(super) fn acquire_seed_caches(&self) -> (Arc<WorldStateSnapshot>, Arc<Caches>) {
        let snapshot = self.root_state.load();
        let cache_publication = self.cache_publication.load();
        let base_caches = if cache_publication.commit_version == snapshot.commit_version {
            &cache_publication.caches
        } else {
            &snapshot.caches
        };
        (Arc::clone(&snapshot), Arc::clone(base_caches))
    }

    /// Publish read-only cache updates for the given snapshot commit version.
    pub(super) fn publish_read_only_cache(&self, snapshot_version: u64, combined_caches: Caches) {
        if !combined_caches.has_changed() {
            return;
        }

        let current_root = self.root_state.load();
        if current_root.commit_version != snapshot_version {
            return;
        }

        combined_caches.record_published_sizes();
        self.cache_publication.store(Arc::new(CachePublication {
            commit_version: snapshot_version,
            caches: Arc::new(combined_caches),
        }));
    }

    /// Publish faulted-in paged entries into the live root snapshot via insert-if-absent RCU.
    ///
    /// Callers MUST invoke this while their `ActiveTxGuard` is still held so any intervening
    /// write or delete newer than the transaction's snapshot still has a `Present` or
    /// `Tombstone` entry in `root_state`, preventing resurrection of deleted keys.
    ///
    /// Preserves `commit_version`, `commit_bloom`, and `bloom_since_version`; bumps
    /// `root_generation` only when at least one entry is inserted.
    pub(super) fn publish_fault_ins(&self, fault_ins: &PagedFaultIns) {
        if fault_ins.is_empty() {
            return;
        }
        self.root_state.rcu(|current| {
            let next_propvalues = fold_fault_ins_into_index(
                Arc::clone(&current.object_propvalues),
                &fault_ins.object_propvalues,
            );
            let next_verbs = fold_fault_ins_into_index(
                Arc::clone(&current.object_verbs),
                &fault_ins.object_verbs,
            );
            if Arc::ptr_eq(&next_propvalues, &current.object_propvalues)
                && Arc::ptr_eq(&next_verbs, &current.object_verbs)
            {
                return Arc::clone(current);
            }
            let mut next = (**current).clone();
            next.root_generation += 1;
            next.object_propvalues = next_propvalues;
            next.object_verbs = next_verbs;
            Arc::new(next)
        });
    }

    /// Attempt to publish a new write root snapshot via CAS.
    ///
    /// Succeeds only if both `commit_version` and `root_generation` match the checked root.
    pub(super) fn try_publish_write_root(publication: RootPublication<'_>) -> PublishOutcome {
        let (planes, expected_commit_version, expected_root_generation, next_root) =
            publication.into_parts();
        let mut outcome = PublishOutcome::WriteRace;
        let next_cache = Arc::new(CachePublication {
            commit_version: next_root.commit_version,
            caches: next_root.caches.clone(),
        });
        planes.root_state.rcu(|current| {
            if current.commit_version == expected_commit_version
                && current.root_generation == expected_root_generation
            {
                outcome = PublishOutcome::Published;
                next_root.clone()
            } else if current.commit_version == expected_commit_version {
                outcome = PublishOutcome::NonWriteRace(Arc::clone(current));
                Arc::clone(current)
            } else {
                outcome = PublishOutcome::WriteRace;
                Arc::clone(current)
            }
        });
        if matches!(outcome, PublishOutcome::Published) {
            planes.cache_publication.store(next_cache);
            next_root.caches.record_published_sizes();
        }
        outcome
    }

    pub(crate) fn load_root(&self) -> Arc<WorldStateSnapshot> {
        self.root_state.load_full()
    }

    /// Update only provider-loading metadata, preserving the published world state.
    pub(super) fn mark_all_fully_loaded(&self, relations: &Relations, lazy_load: bool) {
        self.root_state
            .rcu(|root| relations.snapshot_with_all_fully_loaded(root, lazy_load));
    }

    /// Atomically transform the current root snapshot (used by eviction and tombstone GC).
    ///
    /// The closure returns `Some(next_root)` to publish (with `root_generation` bumped and
    /// `commit_version` preserved), or `None` to leave the root unchanged.
    pub(super) fn update_non_write_root<F>(&self, mut transform: F) -> bool
    where
        F: FnMut(&Arc<WorldStateSnapshot>) -> Option<WorldStateSnapshot>,
    {
        let mut updated = false;
        self.root_state.rcu(|current| match transform(current) {
            Some(mut next) => {
                debug_assert_eq!(next.commit_version, current.commit_version);
                next.root_generation = current.root_generation + 1;
                updated = true;
                Arc::new(next)
            }
            None => {
                updated = false;
                Arc::clone(current)
            }
        });
        updated
    }
}

/// Startup context for constructing a `WorldStateTransaction`.
pub(crate) struct TxSeed {
    pub(crate) tx: Tx,
    pub(crate) snapshot: Arc<WorldStateSnapshot>,
    pub(crate) snapshot_planes: Arc<SnapshotPlanes>,
    pub(crate) sequences: Arc<SequenceState>,
    pub(crate) caches: Arc<Caches>,
    pub(crate) recency: Arc<RecencyTable>,
    pub(crate) active_tx_guard: ActiveTxGuard,
}

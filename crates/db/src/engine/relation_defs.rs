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

/// Result of checking whether prepared writes can be rebased onto a CAS winner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RebaseCheck {
    /// The cumulative bloom filter proves the write sets are disjoint.
    BloomDisjoint,
    /// Snapshot indexes prove the write sets are disjoint after a bloom hit.
    ExactlyDisjoint,
    /// At least one written key changed after the transaction was prepared.
    ActualOverlap(moor_common::model::ConflictInfo),
}

/// Return whether a key has the same authoritative state in two relation indexes.
///
/// For eager relations (`!is_paged()`), both indexes must be `provider_fully_loaded` and hold
/// the same optional timestamp.
///
/// For paged relations (`is_paged()`), the transaction holds an `ActiveTxGuard` pinning
/// `v_pin <= checked_commit_version`, which guarantees no write or delete with
/// `commit_version > checked_commit_version` can be evicted or tombstone-GC'd from `winner`.
/// Therefore intervening fault-ins (`cv <= checked_commit_version`), evictions, and tombstone
/// GCs of older entries are safely treated as unchanged.
pub(crate) fn relation_key_unchanged<Domain, Codomain>(
    checked: &dyn crate::tx::RelationIndex<Domain, Codomain>,
    winner: &dyn crate::tx::RelationIndex<Domain, Codomain>,
    key: &Domain,
    checked_commit_version: u64,
) -> bool
where
    Domain: crate::tx::RelationDomain,
    Codomain: crate::tx::RelationCodomain,
{
    if checked.is_paged() && winner.is_paged() {
        use crate::tx::IndexLookup;
        return match (checked.lookup_state(key), winner.lookup_state(key)) {
            (IndexLookup::NotLoaded, IndexLookup::NotLoaded) => true,
            (IndexLookup::NotLoaded, IndexLookup::Present { commit_version, .. }) => {
                commit_version <= checked_commit_version
            }
            (IndexLookup::Present { commit_version, .. }, IndexLookup::NotLoaded) => {
                commit_version <= checked_commit_version
            }
            (
                IndexLookup::Present {
                    entry: checked_entry,
                    commit_version: checked_cv,
                },
                IndexLookup::Present {
                    entry: winner_entry,
                    commit_version: winner_cv,
                },
            ) => {
                winner_cv <= checked_commit_version
                    && checked_cv == winner_cv
                    && checked_entry.ts == winner_entry.ts
            }
            (
                IndexLookup::Tombstone {
                    ts: checked_ts,
                    commit_version: checked_cv,
                },
                IndexLookup::Tombstone {
                    ts: winner_ts,
                    commit_version: winner_cv,
                },
            ) => {
                winner_cv <= checked_commit_version
                    && checked_cv == winner_cv
                    && checked_ts == winner_ts
            }
            (IndexLookup::Tombstone { commit_version, .. }, IndexLookup::NotLoaded) => {
                commit_version <= checked_commit_version
            }
            (IndexLookup::NotLoaded, IndexLookup::Tombstone { commit_version, .. }) => {
                commit_version <= checked_commit_version
            }
            (IndexLookup::Present { .. }, IndexLookup::Tombstone { .. })
            | (IndexLookup::Tombstone { .. }, IndexLookup::Present { .. }) => false,
        };
    }

    // Snapshot indexes are normally fully loaded. If that invariant is ever
    // relaxed, absence is not authoritative and exact rebase must fail safe.
    if !checked.is_provider_fully_loaded() || !winner.is_provider_fully_loaded() {
        return false;
    }

    let checked_ts = checked.index_lookup(key).map(|entry| entry.ts);
    let winner_ts = winner.index_lookup(key).map(|entry| entry.ts);
    checked_ts == winner_ts
}

/// Generates database relation boilerplate code.
///
/// This macro takes a list of relation definitions and generates all the necessary
/// boilerplate code including:
/// - `Relations` wrapper struct with helper methods
/// - `RelationCheckers` for transaction commit processing
/// - `WorkingSets` for transaction working sets
/// - `RelationWorkingSets` for separating caches from working sets
/// - `WorldStateTransaction` struct definition
///
/// # Syntax
///
/// ```rust,ignore
/// define_relations! {
///     field_name => DomainType, CodomainType,      // Normal relation (primary index only)
///     field_name == DomainType, CodomainType,      // Bidirectional secondary indexed relation
///     field_name => DomainType, CodomainType [ProviderType], // Stored by ProviderType
///     // ... more relations
/// }
/// ```
///
/// # Generated Code
///
/// For each relation `field_name: Domain => Codomain`, the macro generates:
/// - A field in the `Relations` struct of type `Relation<Domain, Codomain, Provider>`, where
///   `Provider` is the bracketed provider type, or `KvProvider<Domain, Codomain>` if none is given
/// - A field in the `RelationCheckers` struct for commit checking
/// - A field in the `WorkingSets` struct for transaction working sets
/// - A field in the `WorldStateTransaction` struct for relation transactions
///
/// # Generated Methods
///
/// ## Relations
/// - `init(keyspace, config)` - Initialize all relations from keyspace and config
/// - `stop_all()` - Stop all relation providers
/// - `begin_check_all()` - Begin checking phase for all relations
/// - `start_transaction(...)` - Create a new WorldStateTransaction
///
/// ## RelationCheckers
/// - `check_all(ws)` - Check all relations for conflicts
/// - `all_clean()` - Check if any relations are dirty
/// - `apply_all(ws)` - Apply all working sets to relations
/// - `commit_all(relations)` - Commit all changes with appropriate locking
///
/// ## WorkingSets
/// - `total_tuples()` - Count total tuples across all working sets
/// - `extract_relation_working_sets()` - Separate relation working sets from caches
///
/// # Example
///
/// ```rust,ignore
/// define_relations! {
///     object_location == Obj, Obj,
///     object_contents => Obj, ObjSet,
///     object_flags => Obj, BitEnum<ObjFlag>,
/// }
/// ```
///
/// This generates all the necessary boilerplate for three relations, eliminating
/// hundreds of lines of repetitive code that would otherwise need to be maintained
/// manually.
///
/// # Providers
///
/// A relation's provider stores its tuples. The provider type must implement
/// `Provider<Domain, Codomain>` and have `new(relation_name, engine, table)` and `table()`.
///
/// # Dependencies
///
/// The macro requires the `pastey` crate for token concatenation to generate
/// unique variable names for each relation during initialization.
macro_rules! define_relations {
    // The provider a relation declares in brackets, or `KvProvider` by default.
    (@provider_type [$provider:ty], $domain:ty, $codomain:ty) => { $provider };
    (@provider_type [], $domain:ty, $codomain:ty) => { KvProvider<$domain, $codomain> };

    // Entry point: parse all items
    (
        $(
            $field:ident $arrow:tt $domain:ty, $codomain:ty $([$provider:ty])?
        ),* $(,)?
    ) => {
        define_relations!(@process [ $( ($field, $domain, $codomain, $arrow, [$($provider)?]) ),* ]);
    };

    // Main processing rule
    (@process [ $( ($field:ident, $domain:ty, $codomain:ty, $arrow:tt, $provider:tt) ),* ]) => {
        pastey::paste! {

            /// Stable identifier for a persisted database relation.
            #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
            pub enum DatabaseRelation {
                $( [<$field:camel>], )*
            }

            impl DatabaseRelation {
                pub const ALL: &'static [Self] = &[
                    $( Self::[<$field:camel>], )*
                ];

                #[must_use]
                pub const fn as_str(self) -> &'static str {
                    match self {
                        $( Self::[<$field:camel>] => stringify!($field), )*
                    }
                }

                #[must_use]
                pub fn named(name: &str) -> Option<Self> {
                    match name {
                        $( stringify!($field) => Some(Self::[<$field:camel>]), )*
                        _ => None,
                    }
                }
            }

            /// Wrapper struct containing all database relations.
            ///
            /// This struct groups all relations together and provides convenience
            /// methods for operations that need to be performed across all relations.
            pub(crate) struct Relations {
                $( pub(crate) $field: Relation<$domain, $codomain, define_relations!(@provider_type $provider, $domain, $codomain)>, )*
            }

            /// What one transaction's relations borrow their indexes and sources from.
            pub(crate) struct TransactionRelations {
                snapshot: std::sync::Arc<WorldStateSnapshot>,
                snapshot_planes: std::sync::Arc<crate::engine::moor_db::SnapshotPlanes>,
                relations: std::sync::Arc<Relations>,
                caches: std::sync::Arc<crate::engine::moor_db::Caches>,
            }

            /// Wrapper struct for relation checkers during transaction commit.
            ///
            /// This struct holds the checking state for all relations during the
            /// commit process, allowing batch operations across all relations.
            pub(crate) struct RelationCheckers {
                $( $field: Option<CheckRelation<$domain, $codomain, define_relations!(@provider_type $provider, $domain, $codomain)>>, )*
            }

            #[derive(Clone)]
            pub(crate) struct WorldStateSnapshot {
                /// Strictly contiguous version incremented only on write commits.
                pub(crate) commit_version: u64,
                /// Monotonic generation incremented on every root replacement (writes, fault-ins,
                /// evictions, tombstone GC, and provider-loaded flag updates).
                pub(crate) root_generation: u64,
                pub(crate) committed_ts: crate::tx::Timestamp,
                pub(crate) caches: std::sync::Arc<crate::engine::moor_db::Caches>,
                $( pub(crate) $field: std::sync::Arc<dyn crate::tx::RelationIndex<$domain, $codomain>>, )*
                /// Cumulative bloom filter of keys modified since `bloom_since_version`.
                /// Used for fast conflict detection: if a transaction's written keys
                /// don't intersect this bloom, check_all can be skipped entirely.
                /// Also used for key-level rebase after CAS failure.
                pub(crate) commit_bloom: Option<crate::tx::CommitBloom>,
                /// The snapshot version from which `commit_bloom` has been accumulating.
                /// A transaction with `snapshot_version >= bloom_since_version` can trust
                /// the bloom filter covers all intervening commits. Otherwise, fall back
                /// to check_all.
                pub(crate) bloom_since_version: u64,
            }

            /// Trait defining the interface for processing transaction commits.
            ///
            /// This trait decouples the WorldStateTransaction from the concrete
            /// database implementation, allowing for different commit backends
            /// (e.g., real database vs. mock/in-memory for testing).
            pub(crate) trait TransactionContext: Send + Sync {
                /// Commit a write transaction with its working sets.
                fn commit_writes(
                    &self,
                    ws: Box<WorkingSets>,
                    enqueued_at: Instant,
                ) -> Result<moor_common::model::CommitResult, moor_common::model::WorldStateError>;
                /// Commit a read-only transaction, potentially updating caches and faulted-in paged entries.
                fn commit_read_only(
                    &self,
                    snapshot_version: u64,
                    caches: Option<crate::engine::moor_db::Caches>,
                    fault_ins: crate::engine::moor_db::PagedFaultIns,
                );
                /// Get the current database disk usage in bytes.
                fn usage_bytes(&self) -> usize;
                /// Acquire a point-in-time storage snapshot containing all writes through
                /// `snapshot_version` for streaming scans over paged relations.
                fn snapshot_for_tx(
                    &self,
                    snapshot_version: u64,
                ) -> Result<Box<dyn crate::storage::EngineSnapshot>, moor_common::model::WorldStateError>;
            }

            // Instantiate these private methods inside the commit state module.
            // The outer pipeline cannot check and build snapshots independently.
            macro_rules! define_relation_commit_methods {
                () => {
                    impl RelationCheckers {
                        /// Check all relations for conflicts with the given working sets.
                        ///
                        /// Returns `Ok(())` if all relations pass conflict checking,
                        /// `Err(ConflictInfo)` if any relation has a conflict.
                        fn check_all(&mut self, ws: &mut RelationWorkingSets) -> Result<(), moor_common::model::ConflictInfo> {
                            $(
                                if !ws.$field.is_empty() {
                                    let checker = self.$field.as_mut().expect("nonempty working set must have a checker");
                                    if let Err(e) = define_relations!(@check_relation $field, checker, ws) {
                                        if let crate::tx::Error::Conflict(info) = e {
                                            return Err(info);
                                        }
                                        // For other errors, create a generic conflict info
                                        return Err(moor_common::model::ConflictInfo {
                                            relation_name: checker.relation_name(),
                                            domain_key: "<unknown>".to_string(),
                                            target: None,
                                            conflict_type: moor_common::model::ConflictType::ConcurrentWrite,
                                        });
                                    }
                                }
                            )*
                            Ok(())
                        }

                        /// Update imbl indexes from working sets without touching providers.
                        /// Returns a bloom filter of modified keys for fast rebase conflict detection.
                        fn prepare_apply_all(
                            &mut self,
                            ws: &RelationWorkingSets,
                            commit_version: u64,
                        ) -> crate::tx::CommitBloom {
                            let mut bloom = crate::tx::CommitBloom::new();
                            $(
                                if !ws.$field.is_empty() {
                                    // Insert all keys from this relation into the bloom filter
                                    for key in ws.$field.tuples_ref().keys() {
                                        bloom.insert(key);
                                    }
                                    self.$field
                                        .as_mut()
                                        .expect("nonempty working set must have a checker")
                                        .prepare_indexes_versioned(&ws.$field, commit_version);
                                }
                            )*
                            bloom
                        }

                        /// Build a candidate snapshot from the updated indexes without consuming self.
                        /// The bloom filter is cumulative: this commit's keys OR'd with the
                        /// previous snapshot's bloom, covering all commits since `bloom_since_version`.
                        /// Resets when the bloom has accumulated too many versions (saturation guard).
                        fn build_snapshot(
                            &self,
                            current_root: &std::sync::Arc<WorldStateSnapshot>,
                            committed_ts: crate::tx::Timestamp,
                            combined_caches: crate::engine::moor_db::Caches,
                            mut bloom: crate::tx::CommitBloom,
                            fault_ins: &crate::engine::moor_db::PagedFaultIns,
                        ) -> std::sync::Arc<WorldStateSnapshot> {
                            // Decide whether to accumulate or reset the bloom.
                            // Reset if the previous bloom covers more than 32 versions —
                            // beyond that, most bits are set and the filter is useless.
                            // After reset, bloom_since_version advances to current_root.commit_version,
                            // meaning only transactions newer than that can use the bloom skip.
                            const MAX_BLOOM_SPAN: u64 = 32;
                            let bloom_since_version = if let Some(ref prev_bloom) = current_root.commit_bloom {
                                let span = current_root.commit_version.saturating_sub(current_root.bloom_since_version);
                                if span < MAX_BLOOM_SPAN {
                                    bloom.merge(prev_bloom);
                                    current_root.bloom_since_version
                                } else {
                                    // Reset: bloom covers only this commit
                                    current_root.commit_version
                                }
                            } else {
                                // No previous bloom (initial snapshot). Start fresh.
                                current_root.commit_version
                            };

                            let caches = if combined_caches.has_changed() {
                                std::sync::Arc::new(combined_caches)
                            } else {
                                current_root.caches.clone()
                            };

                            std::sync::Arc::new(WorldStateSnapshot {
                                commit_version: current_root.commit_version + 1,
                                root_generation: current_root.root_generation + 1,
                                committed_ts: current_root.committed_ts.max(committed_ts),
                                caches,
                                $( $field: {
                                    let idx = self.$field.as_ref().map_or_else(
                                        || current_root.$field.clone(),
                                        |checker| checker.snapshot_index_or(&current_root.$field),
                                    );
                                    define_relations!(@fold_fault_ins $field, idx, fault_ins)
                                }, )*
                                commit_bloom: Some(bloom),
                                bloom_since_version,
                            })
                        }

                        /// Determine whether prepared operations can be rebased after a CAS loss.
                        ///
                        /// A bloom miss proves disjointness without index lookups. On a bloom hit
                        /// or unavailable coverage, compare the written keys in the snapshot that
                        /// was checked with the CAS winner. This exact fallback is read-only and
                        /// does not clone or rewrite the working set.
                        fn rebase_check(
                            &self,
                            ws: &RelationWorkingSets,
                            checked: &std::sync::Arc<WorldStateSnapshot>,
                            winner: &std::sync::Arc<WorldStateSnapshot>,
                        ) -> $crate::engine::relation_defs::RebaseCheck {
                            if let Err(info) = ws.check_property_policies(winner) {
                                return $crate::engine::relation_defs::RebaseCheck::ActualOverlap(info);
                            }
                            let bloom_proves_disjoint = checked.commit_version >= winner.bloom_since_version
                                && winner.commit_bloom.as_ref().is_some_and(|winner_bloom| {
                                    true $(&& ws.$field.tuples_ref().keys().all(|key| {
                                        !winner_bloom.might_contain(key)
                                    }))*
                                });

                            if bloom_proves_disjoint {
                                return $crate::engine::relation_defs::RebaseCheck::BloomDisjoint;
                            }

                            $(
                                for key in ws.$field.tuples_ref().keys() {
                                    if define_relations!(@can_clobber $field, ws, key) {
                                        continue;
                                    }
                                    if !$crate::engine::relation_defs::relation_key_unchanged(
                                        &*checked.$field,
                                        &*winner.$field,
                                        key,
                                        checked.commit_version,
                                    ) {
                                        return $crate::engine::relation_defs::RebaseCheck::ActualOverlap(
                                            $crate::tx::make_conflict_info(
                                                self.$field
                                                    .as_ref()
                                                    .expect("nonempty working set must have a checker")
                                                    .relation_name(),
                                                key,
                                                moor_common::model::ConflictType::ConcurrentWrite,
                                            ),
                                        );
                                    }
                                }
                            )*

                            $crate::engine::relation_defs::RebaseCheck::ExactlyDisjoint
                        }

                        /// Rebuild prepared indexes on top of a winner proven disjoint from the
                        /// transaction's working set (or a newer root from a non-write CAS race).
                        fn build_rebased_snapshot(
                            &self,
                            ws: &RelationWorkingSets,
                            winner: &std::sync::Arc<WorldStateSnapshot>,
                            committed_ts: crate::tx::Timestamp,
                            combined_caches: crate::engine::moor_db::Caches,
                            our_bloom: &crate::tx::CommitBloom,
                            fault_ins: &crate::engine::moor_db::PagedFaultIns,
                        ) -> std::sync::Arc<WorldStateSnapshot> {
                            // Apply the same span guard as build_snapshot: if the winner's
                            // bloom has accumulated too many versions, reset instead of merging.
                            const MAX_BLOOM_SPAN: u64 = 32;
                            let span = winner.commit_version.saturating_sub(winner.bloom_since_version);
                            let (merged_bloom, bloom_since_version) = if span < MAX_BLOOM_SPAN {
                                let mut merged = our_bloom.clone();
                                if let Some(ref winner_bloom) = winner.commit_bloom {
                                    merged.merge(winner_bloom);
                                }
                                (merged, winner.bloom_since_version)
                            } else {
                                // Reset: bloom covers only our commit
                                (our_bloom.clone(), winner.commit_version)
                            };

                            let caches = if combined_caches.has_changed() {
                                std::sync::Arc::new(combined_caches)
                            } else {
                                winner.caches.clone()
                            };

                            let next_commit_version = winner.commit_version + 1;
                            std::sync::Arc::new(WorldStateSnapshot {
                                commit_version: next_commit_version,
                                root_generation: winner.root_generation + 1,
                                committed_ts: winner.committed_ts.max(committed_ts),
                                caches,
                                $( $field: {
                                    let idx = self.$field.as_ref().map_or_else(
                                        || winner.$field.clone(),
                                        |checker| checker.rebased_snapshot_index_versioned(
                                            &winner.$field,
                                            &ws.$field,
                                            next_commit_version,
                                        ),
                                    );
                                    define_relations!(@fold_fault_ins $field, idx, fault_ins)
                                }, )*
                                commit_bloom: Some(merged_bloom),
                                bloom_since_version,
                            })
                        }
                    }

                };
            }

            impl Relations {
                /// Initialize all relations from the given storage engine and configuration.
                ///
                /// This method opens tables, providers, and relations for each
                /// defined relation.
                fn init(
                    engine: &std::sync::Arc<dyn crate::storage::StorageEngine>,
                    config: &DatabaseConfig,
                    db_path: &std::path::Path,
                ) -> Result<Self, crate::DatabaseOpenError> {
                    let default_table_config = crate::TableConfig::default();
                    $(
                        let [<$field _table>] = engine
                            .open_table(
                                stringify!($field),
                                config.$field.as_ref().unwrap_or(&default_table_config),
                            )
                            .map_err(|e| crate::DatabaseOpenError::Keyspace {
                                path: db_path.to_path_buf(),
                                keyspace: stringify!($field),
                                detail: e.to_string(),
                            })?;

                        // Create the provider for this relation table.
                        let [<$field _provider>] = <define_relations!(@provider_type $provider, $domain, $codomain)>::new(
                            stringify!($field),
                            engine.clone(),
                            [<$field _table>],
                        );

                        // Create relation with symbolized field name
                        let [<$field _relation>] = define_relations!(@create_relation $arrow, $field, [<$field _provider>]);

                    )*

                    let relations = Relations {
                        $( $field: [<$field _relation>], )*
                    };
                    Ok(relations)
                }

                fn snapshot(
                    &self,
                    version: u64,
                    committed_ts: crate::tx::Timestamp,
                    caches: std::sync::Arc<crate::engine::moor_db::Caches>,
                    db_path: &std::path::Path,
                    lazy_load: bool,
                    scan_lazy_timestamps: bool,
                ) -> Result<WorldStateSnapshot, crate::DatabaseOpenError> {
                    let mut committed_ts = committed_ts;
                    $(
                        let ([<$field _index>], max_timestamp) = if lazy_load
                            && matches!(
                                DatabaseRelation::[<$field:camel>],
                                DatabaseRelation::ObjectPropvalues | DatabaseRelation::ObjectVerbs
                            ) {
                            let max_ts = if scan_lazy_timestamps {
                                self.$field
                                    .max_timestamp_from_provider()
                                    .map_err(|e| crate::DatabaseOpenError::SeedRelation {
                                        path: db_path.to_path_buf(),
                                        relation: stringify!($field),
                                        detail: e.to_string(),
                                    })?
                            } else {
                                crate::tx::Timestamp(0)
                            };
                            (self.$field.empty_lazy_index(), max_ts)
                        } else {
                            self.$field
                                .seeded_index_with_max_timestamp()
                                .map_err(|e| crate::DatabaseOpenError::SeedRelation {
                                    path: db_path.to_path_buf(),
                                    relation: stringify!($field),
                                    detail: e.to_string(),
                                })?
                        };
                        committed_ts = committed_ts.max(max_timestamp);
                    )*

                    Ok(WorldStateSnapshot {
                        commit_version: version,
                        root_generation: 0,
                        committed_ts,
                        caches,
                        $( $field: std::sync::Arc::from([<$field _index>]), )*
                        commit_bloom: None,
                        bloom_since_version: 0,
                    })
                }

                fn snapshot_with_all_fully_loaded(
                    &self,
                    current_root: &std::sync::Arc<WorldStateSnapshot>,
                    lazy_load: bool,
                ) -> std::sync::Arc<WorldStateSnapshot> {
                    std::sync::Arc::new(WorldStateSnapshot {
                        commit_version: current_root.commit_version,
                        root_generation: current_root.root_generation + 1,
                        committed_ts: current_root.committed_ts,
                        caches: current_root.caches.clone(),
                        $(
                            $field: if lazy_load
                                && matches!(
                                    DatabaseRelation::[<$field:camel>],
                                    DatabaseRelation::ObjectPropvalues | DatabaseRelation::ObjectVerbs
                                ) {
                                current_root.$field.clone()
                            } else {
                                let mut index = current_root.$field.fork();
                                index.set_provider_fully_loaded(true);
                                std::sync::Arc::from(index)
                            },
                        )*
                        commit_bloom: current_root.commit_bloom.clone(),
                        bloom_since_version: current_root.bloom_since_version,
                    })
                }

                fn compact_relations(
                    &self,
                    engine: &dyn crate::storage::StorageEngine,
                    relations: &[DatabaseRelation],
                ) -> Result<Vec<crate::RelationCompactionResult>, String> {
                    relations
                        .iter()
                        .copied()
                        .map(|relation| {
                            let table = match relation {
                                $(
                                    DatabaseRelation::[<$field:camel>] => self.$field.provider().table(),
                                )*
                            };
                            match engine.compact(table).map_err(|e| e.to_string())? {
                                crate::storage::CompactionOutcome::Completed {
                                    bytes_before,
                                    bytes_after,
                                } => Ok(crate::RelationCompactionResult::completed(
                                    relation,
                                    bytes_before,
                                    bytes_after,
                                )),
                                crate::storage::CompactionOutcome::Failed {
                                    bytes_before,
                                    bytes_after,
                                    error,
                                } => Ok(crate::RelationCompactionResult::failed(
                                    relation,
                                    bytes_before,
                                    bytes_after,
                                    error,
                                )),
                                crate::storage::CompactionOutcome::Unsupported => Err(
                                    "Storage engine does not support relation compaction"
                                        .to_string(),
                                ),
                            }
                        })
                        .collect()
                }

                /// Consume published working sets into a storage commit batch.
                fn working_sets_to_batch(
                    &self,
                    working_sets: RelationWorkingSets,
                    version: u64,
                    timestamp: crate::tx::Timestamp,
                ) -> Result<crate::provider::batch_writer::CommitBatch, crate::tx::Error> {
                    let mut all_ops = Vec::new();
                    $(
                        if !working_sets.$field.is_empty() {
                            all_ops.extend(crate::provider::RelationStorage::encode_working_set(
                                self.$field.provider(),
                                working_sets.$field,
                            )?);
                        }
                    )*
                    Ok(crate::provider::batch_writer::CommitBatch::from_ops(
                        version,
                        timestamp,
                        all_ops,
                    ))
                }

                /// Stop all relation providers.
                ///
                /// This method stops background processing for all relation providers.
                /// Should be called during database shutdown.
                fn stop_all(&self) {
                    $( self.$field.stop_provider().unwrap(); )*
                }

                /// Begin the checking phase for all relations.
                ///
                /// Creates RelationCheckers for all relations, which can then be used
                /// to check for conflicts during transaction commit.
                fn begin_check_all(
                    &self,
                    snapshot: &WorldStateSnapshot,
                    working_sets: &RelationWorkingSets,
                ) -> RelationCheckers {
                    RelationCheckers {
                        $( $field: (!working_sets.$field.is_empty()).then(|| {
                            self.$field.begin_check_from_index(&*snapshot.$field)
                        }), )*
                    }
                }

                /// Start a new transaction across all relations.
                ///
                /// Creates a WorldStateTransaction with relation transactions for all
                /// defined relations, along with the necessary caches.
                ///
                /// # Parameters
                /// - `db`: Database handle used for direct commit processing
                /// - `seed`: Transaction startup context with tx metadata, snapshot, sequences,
                ///   and forked resolution caches.
                fn start_transaction(
                    self: &std::sync::Arc<Self>,
                    db: std::sync::Arc<dyn TransactionContext>,
                    seed: crate::engine::moor_db::TxSeed,
                ) -> WorldStateTransaction {
                    let crate::engine::moor_db::TxSeed {
                        tx,
                        snapshot,
                        snapshot_planes,
                        sequences,
                        caches,
                        recency,
                        active_tx_guard,
                    } = seed;
                    let owner = std::sync::Arc::new(TransactionRelations {
                        snapshot,
                        snapshot_planes,
                        relations: self.clone(),
                        caches,
                    });
                    WorldStateTransaction {
                        tx,
                        db,
                        $( $field: self.$field.start_borrowed(
                            &tx,
                            &owner,
                            |owner| &owner.snapshot.$field,
                            |owner| owner.relations.$field.shared_source(),
                            define_relations!(@live_root_lookup $field),
                        ), )*
                        sequences,
                        verb_resolution_cache: crate::engine::moor_db::LazyCacheFork::new(
                            owner.clone(),
                            |caches| &caches.verb_resolution_cache,
                        ),
                        prop_resolution_cache: crate::engine::moor_db::LazyCacheFork::new(
                            owner.clone(),
                            |caches| &caches.prop_resolution_cache,
                        ),
                        ancestry_cache: crate::engine::moor_db::LazyCacheFork::new(
                            owner,
                            |caches| &caches.ancestry_cache,
                        ),
                        prop_perm_memo: crate::engine::ws_transaction::PropertyPermMemo::new(),
                        inherited_policy_reads: std::collections::HashSet::new(),
                        owner_change_reads: std::collections::HashSet::new(),
                        verb_program_revision: 0,
                        recency,
                        last_touched_obj: std::cell::Cell::new(None),
                        active_tx_guard,
                    }
                }
            }

            /// Working sets for all relations, including caches.
            ///
            /// This struct contains the working sets for all relations along with
            /// the resolution caches used during transaction processing.
            pub(crate) struct WorkingSets {
                pub(crate) owner_change_reads: std::collections::HashSet<moor_var::Obj>,
                pub(crate) inherited_policy_reads: std::collections::HashSet<crate::model::PropertyKey>,
                #[allow(dead_code)]
                pub(crate) tx: Tx,
                $( pub(crate) $field: WorkingSet<$domain, $codomain>, )*
                pub(crate) verb_resolution_cache: VerbResolutionCache,
                pub(crate) prop_resolution_cache: PropResolutionCache,
                pub(crate) ancestry_cache: AncestryCache,
                pub(crate) has_mutations: bool,
                /// Bloom filter of all keys written in this transaction.
                pub(crate) tx_bloom: crate::tx::CommitBloom,
                /// Unmutated paged entries faulted in from disk during this transaction.
                pub(crate) fault_ins: crate::engine::moor_db::PagedFaultIns,
                /// Keeps this transaction's `commit_version` pinned in `ActiveTxRegistry`
                /// until commit publication or abort finishes.
                pub(crate) active_tx_guard: crate::engine::moor_db::ActiveTxGuard,
            }

            impl WorkingSets {
                /// Count the total number of tuples across all working sets.
                ///
                /// This is useful for logging and performance monitoring during commits.
                pub fn total_tuples(&self) -> usize {
                    0 $( + self.$field.len() )*
                }

                /// Extract relation working sets from caches, fault-ins, and the active-tx guard.
                fn extract_relation_working_sets(
                    self,
                ) -> (
                    RelationWorkingSets,
                    VerbResolutionCache,
                    PropResolutionCache,
                    AncestryCache,
                    crate::engine::moor_db::PagedFaultIns,
                    crate::engine::moor_db::ActiveTxGuard,
                ) {
                    let ws = RelationWorkingSets {
                        owner_change_reads: self.owner_change_reads,
                        inherited_policy_reads: self.inherited_policy_reads,
                        $( $field: self.$field, )*
                    };
                    (
                        ws,
                        self.verb_resolution_cache,
                        self.prop_resolution_cache,
                        self.ancestry_cache,
                        self.fault_ins,
                        self.active_tx_guard,
                    )
                }
            }

            /// Working sets for relations only, without caches.
            ///
            /// This struct contains only the working sets for relations, with caches
            /// separated out to handle ownership during commit processing.
            pub(crate) struct RelationWorkingSets {
                pub(crate) owner_change_reads: std::collections::HashSet<moor_var::Obj>,
                pub(crate) inherited_policy_reads: std::collections::HashSet<crate::model::PropertyKey>,
                $( $field: WorkingSet<$domain, $codomain>, )*
            }

            /// Transaction state for all database relations.
            ///
            /// This struct represents an active transaction that can read from and write to
            /// all defined database relations. It contains relation transactions for each
            /// relation, along with caches needed for transaction processing.
            pub struct WorldStateTransaction {
                /// Invalidates executable program lookups independently of resolution cache fills.
                pub(crate) verb_program_revision: u64,
                pub(crate) owner_change_reads: std::collections::HashSet<moor_var::Obj>,
                pub(crate) inherited_policy_reads: std::collections::HashSet<crate::model::PropertyKey>,
                #[allow(dead_code)]
                pub(crate) tx: Tx,
                /// Database handle used for direct commit processing.
                pub(crate) db: std::sync::Arc<dyn TransactionContext>,
                /// Relation transactions for each defined relation
                $( pub(crate) $field: RelationTransaction<$domain, $codomain, define_relations!(@provider_type $provider, $domain, $codomain), TransactionRelations>, )*
                /// Array of sequence counters for object ID generation
                pub(crate) sequences: Arc<crate::engine::moor_db::SequenceState>,
                /// Local fork of the verb resolution cache
                pub(crate) verb_resolution_cache: crate::engine::moor_db::LazyCacheFork<VerbResolutionCache>,
                /// Local fork of the property resolution cache
                pub(crate) prop_resolution_cache: crate::engine::moor_db::LazyCacheFork<PropResolutionCache>,
                /// Local fork of the ancestry cache
                pub(crate) ancestry_cache: crate::engine::moor_db::LazyCacheFork<AncestryCache>,
                /// Per-transaction memo state for property permission lookups.
                pub(crate) prop_perm_memo: crate::engine::ws_transaction::PropertyPermMemo,
                /// Per-object recency table for paged eviction.
                pub(crate) recency: std::sync::Arc<crate::engine::moor_db::RecencyTable>,
                /// 1-entry deduplicator avoiding repeated recency table lookups on the same object.
                pub(crate) last_touched_obj: std::cell::Cell<Option<moor_var::Obj>>,
                /// RAII guard pinning this transaction's snapshot version in `ActiveTxRegistry`.
                pub(crate) active_tx_guard: crate::engine::moor_db::ActiveTxGuard,
            }

            /// A mutation view cannot perform cached resolution while its caches are borrowed.
            pub(crate) struct WorldStateEdit<'a> {
                // Generate the whole relation view, including relations without cached readers.
                $( #[allow(dead_code)] pub(crate) $field: &'a mut RelationTransaction<$domain, $codomain, define_relations!(@provider_type $provider, $domain, $codomain), TransactionRelations>, )*
                _invalidation: crate::engine::ws_transaction::edit::EditInvalidation<'a>,
            }

            impl WorldStateTransaction {
                pub(crate) fn has_mutations(&self) -> bool {
                    false $( || self.$field.has_mutations() )*
                }

                pub(crate) fn edit(&mut self, scope: crate::engine::ws_transaction::edit::EditScope) -> WorldStateEdit<'_> {
                    use crate::engine::ws_transaction::edit::EditScope;
                    if matches!(&scope, EditScope::Verbs(_) | EditScope::Remove { .. } | EditScope::Renumber { .. }) {
                        self.verb_program_revision = self.verb_program_revision.checked_add(1)
                            .expect("verb program revision exhausted");
                    }
                    WorldStateEdit {
                        $( $field: &mut self.$field, )*
                        _invalidation: crate::engine::ws_transaction::edit::EditInvalidation::new(
                            scope,
                            self.verb_resolution_cache.get_mut(),
                            self.prop_resolution_cache.get_mut(),
                            self.ancestry_cache.get_mut(),
                            &mut self.prop_perm_memo,
                        ),
                    }
                }

                /// Extract working sets from all relation transactions.
                ///
                /// This method collects the working sets from all relation transactions
                /// and packages them into a WorkingSets struct for commit processing.
                ///
                /// # Errors
                /// Returns an error if any relation transaction fails to produce a working set.
                pub(crate) fn into_working_sets(self) -> Result<Box<WorkingSets>, moor_common::model::WorldStateError> {
                    let has_mutations = self.has_mutations();
                    let mut fault_ins = crate::engine::moor_db::PagedFaultIns::default();
                    $(
                        let $field = define_relations!(@into_working_set $field, self.$field, fault_ins)?;
                    )*

                    // Build bloom filter from all written keys across all relations.
                    let mut tx_bloom = crate::tx::CommitBloom::new();
                    $(
                        for key in $field.tuples_ref().keys() {
                            tx_bloom.insert(key);
                        }
                    )*

                    let ws = Box::new(WorkingSets {
                        owner_change_reads: self.owner_change_reads,
                        inherited_policy_reads: self.inherited_policy_reads,
                        tx: self.tx,
                        $( $field, )*
                        verb_resolution_cache: self.verb_resolution_cache.into_inner(),
                        prop_resolution_cache: self.prop_resolution_cache.into_inner(),
                        ancestry_cache: self.ancestry_cache.into_inner(),
                        has_mutations,
                        tx_bloom,
                        fault_ins,
                        active_tx_guard: self.active_tx_guard,
                    });

                    Ok(ws)
                }
            }

            /// Sequence constant for maximum object ID tracking.
            ///
            /// This constant identifies the sequence used to track the highest object ID
            /// that has been allocated, used for generating new unique object IDs.
            pub const SEQUENCE_MAX_OBJECT: usize = 0;
        }
    };

    // Only property values can opt out of write-conflict rejection.
    (@check_relation object_propvalues, $checker:ident, $ws:ident) => {{
        let flags = &$ws.object_propflags;
        $checker.check_with_resolver(&mut $ws.object_propvalues, |conflict: &$crate::tx::PotentialConflict<crate::model::PropertyKey, moor_var::Var>| {
            if property_can_clobber(flags, &conflict.domain) {
                Ok($crate::tx::Resolution::Accept)
            } else {
                Err($crate::tx::Error::Conflict(conflict.info.clone()))
            }
        })
    }};
    (@check_relation $field:ident, $checker:ident, $ws:ident) => {
        $checker.check(&mut $ws.$field)
    };
    (@can_clobber object_propvalues, $ws:ident, $key:ident) => {
        property_can_clobber(&$ws.object_propflags, $key)
    };
    (@can_clobber $field:ident, $ws:ident, $key:ident) => { false };

    // Fold faulted-in paged entries into candidate snapshots (no-op for eager relations).
    (@fold_fault_ins object_propvalues, $idx:ident, $fault_ins:ident) => {
        crate::engine::moor_db::fold_fault_ins_into_index($idx, &$fault_ins.object_propvalues)
    };
    (@fold_fault_ins object_verbs, $idx:ident, $fault_ins:ident) => {
        crate::engine::moor_db::fold_fault_ins_into_index($idx, &$fault_ins.object_verbs)
    };
    (@fold_fault_ins $field:ident, $idx:ident, $fault_ins:ident) => {
        $idx
    };

    // Collect faulted-in entries when converting paged relation transactions into WorkingSets.
    (@into_working_set object_propvalues, $rel_tx:expr, $fault_ins:ident) => {{
        $rel_tx.working_set_with_fault_ins().map(|(ws, fi)| {
            $fault_ins.object_propvalues = fi;
            ws
        })
    }};
    (@into_working_set object_verbs, $rel_tx:expr, $fault_ins:ident) => {{
        $rel_tx.working_set_with_fault_ins().map(|(ws, fi)| {
            $fault_ins.object_verbs = fi;
            ws
        })
    }};
    (@into_working_set $field:ident, $rel_tx:expr, $fault_ins:ident) => {
        $rel_tx.working_set()
    };

    // Live-root lookup callback for sound disk-then-check on paged relations.
    (@live_root_lookup object_propvalues) => {
        Some(|owner: &TransactionRelations, domain: &crate::model::PropertyKey| {
            let root = owner.snapshot_planes.load_root();
            match root.object_propvalues.lookup_state(domain) {
                crate::tx::IndexLookup::Present { commit_version, .. }
                | crate::tx::IndexLookup::Tombstone { commit_version, .. } => Some(commit_version),
                crate::tx::IndexLookup::NotLoaded => None,
            }
        })
    };
    (@live_root_lookup object_verbs) => {
        Some(|owner: &TransactionRelations, domain: &crate::model::VerbKey| {
            let root = owner.snapshot_planes.load_root();
            match root.object_verbs.lookup_state(domain) {
                crate::tx::IndexLookup::Present { commit_version, .. }
                | crate::tx::IndexLookup::Tombstone { commit_version, .. } => Some(commit_version),
                crate::tx::IndexLookup::NotLoaded => None,
            }
        })
    };
    (@live_root_lookup $field:ident) => {
        None
    };

    // Helper rule to create a relation based on arrow type (paged for object_propvalues & object_verbs).
    (@create_relation =>, object_propvalues, $provider:ident) => {
        Relation::new_paged(
            Symbol::mk("object_propvalues"),
            Arc::new($provider),
            crate::engine::moor_db::propvalue_approx_bytes,
        )
    };
    (@create_relation =>, object_verbs, $provider:ident) => {
        Relation::new_paged(
            Symbol::mk("object_verbs"),
            Arc::new($provider),
            crate::engine::moor_db::verb_program_approx_bytes,
        )
    };
    (@create_relation =>, $field:ident, $provider:ident) => {
        Relation::new(Symbol::mk(stringify!($field)), Arc::new($provider))
    };

    (@create_relation ==, $field:ident, $provider:ident) => {
        Relation::new_with_secondary(
            Symbol::mk(stringify!($field)),
            Arc::new($provider)
        )
    };
}

// Re-export the macro for use in other modules
pub(crate) use define_relations;

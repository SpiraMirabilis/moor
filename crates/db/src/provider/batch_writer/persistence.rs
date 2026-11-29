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

//! A storage batch and its metadata advance together through consuming states.

use super::*;
use crate::storage::{CommitStats, StorageEngine, WriteOp};

pub(super) struct PreparedPersistence<'a> {
    engine: &'a dyn StorageEngine,
    state: &'a mut WriterState,
    write_ops: Vec<WriteOp>,
    last_version: u64,
    transaction: u64,
    property_value_changes: Vec<PropertyValueChainChange>,
    next_property_value_record_version: u64,
    encoding: EncodingStats,
}

/// Only a successful storage commit can create a completion capability.
pub(super) struct PersistedBatch<'a> {
    engine: &'a dyn StorageEngine,
    state: &'a mut WriterState,
    last_version: u64,
}

struct CoalescedWriteOps {
    ops: Vec<Option<WriteOp>>,
    /// Maps `(table, key)` -> `(index_in_ops, created_in_group)`.
    ///
    /// `created_in_group` is `true` only for fresh property-value record keys created within this
    /// group (`record_version >= initial_record_version`), which were never persisted before this
    /// group and can be elided completely if a later batch in the same group deletes them.
    index: Option<AHashMap<(TableId, ByteView), (usize, bool)>>,
}

impl CoalescedWriteOps {
    fn new(estimated_ops: usize, coalesce: bool) -> Self {
        Self {
            ops: Vec::with_capacity(estimated_ops),
            index: coalesce.then(|| AHashMap::with_capacity(estimated_ops)),
        }
    }

    fn push_put(&mut self, table: TableId, key: ByteView, value: ByteView, created_in_group: bool) {
        if let Some(index) = self.index.as_mut() {
            if let Some(&(idx, _)) = index.get(&(table, key.clone())) {
                self.ops[idx] = Some(WriteOp::Put { table, key, value });
            } else {
                let idx = self.ops.len();
                self.ops.push(Some(WriteOp::Put {
                    table,
                    key: key.clone(),
                    value,
                }));
                index.insert((table, key), (idx, created_in_group));
            }
        } else {
            self.ops.push(Some(WriteOp::Put { table, key, value }));
        }
    }

    fn push_delete(&mut self, table: TableId, key: ByteView) {
        if let Some(index) = self.index.as_mut() {
            if let Some((idx, created_in_group)) = index.get(&(table, key.clone())).copied() {
                if created_in_group {
                    self.ops[idx] = None;
                    index.remove(&(table, key));
                } else {
                    self.ops[idx] = Some(WriteOp::Delete { table, key });
                }
            } else {
                let idx = self.ops.len();
                self.ops.push(Some(WriteOp::Delete {
                    table,
                    key: key.clone(),
                }));
                index.insert((table, key), (idx, false));
            }
        } else {
            self.ops.push(Some(WriteOp::Delete { table, key }));
        }
    }

    fn into_vec(self) -> Vec<WriteOp> {
        self.ops.into_iter().flatten().collect()
    }
}

impl<'a> PreparedPersistence<'a> {
    #[cfg(test)]
    pub(super) fn prepare(
        engine: &'a dyn StorageEngine,
        batch: EncodedCommitBatch,
        state: &'a mut WriterState,
        rollup_encoder: &RollupEncoder,
    ) -> Result<Self, String> {
        Self::prepare_group(engine, vec![batch], state, rollup_encoder)
    }

    pub(super) fn prepare_group(
        engine: &'a dyn StorageEngine,
        batches: Vec<EncodedCommitBatch>,
        state: &'a mut WriterState,
        rollup_encoder: &RollupEncoder,
    ) -> Result<Self, String> {
        if batches.is_empty() {
            return Err("cannot prepare an empty persistence batch group".to_string());
        }

        let coalesce = batches.len() > 1;
        let estimated_ops: usize = batches.iter().map(|batch| batch.operations.len()).sum();
        let mut write_ops = CoalescedWriteOps::new(estimated_ops, coalesce);
        let mut property_value_changes = Vec::new();
        let mut staged_chains: AHashMap<PropertyKey, Option<PropertyValueChain>> = AHashMap::new();
        let mut staged_record_version = state.next_property_value_record_version;
        let mut last_version = state.next_version;
        let mut last_transaction = 0u64;
        let mut combined_encoding = EncodingStats {
            elapsed: Duration::ZERO,
            encoded_bytes: 0,
            slowest: None,
        };

        for (expected_version, batch) in (state.next_version..).zip(batches) {
            if batch.version != expected_version {
                return Err(format!(
                    "expected persistence version {}, got {}",
                    expected_version, batch.version
                ));
            }
            let EncodedCommitBatch {
                version,
                timestamp,
                operations,
                encoding,
            } = batch;
            last_version = version;
            last_transaction = timestamp.0;
            combined_encoding.elapsed += encoding.elapsed;
            combined_encoding.encoded_bytes += encoding.encoded_bytes;
            if let Some((source, elapsed, bytes)) = encoding.slowest
                && combined_encoding
                    .slowest
                    .as_ref()
                    .is_none_or(|(_, slowest_elapsed, _)| elapsed > *slowest_elapsed)
            {
                combined_encoding.slowest = Some((source, elapsed, bytes));
            }

            let property_value_record_version = staged_record_version;
            let changes_before = property_value_changes.len();

            for op in operations {
                let EncodedBatchOp { table, op_type } = op;
                match op_type {
                    EncodedBatchOpType::Insert { key, value } => {
                        write_ops.push_put(table, key, value, false);
                    }
                    EncodedBatchOpType::Delete { key } => {
                        write_ops.push_delete(table, key);
                    }
                    EncodedBatchOpType::PropertyValue(op) => {
                        let EncodedPropertyValueOp { property, mutation } = op;
                        let previous_chain = match staged_chains.get(&property) {
                            Some(entry) => entry.as_ref(),
                            None => state.property_value_chains.get(&property),
                        };
                        match mutation {
                            EncodedPropertyValueMutation::Replace { record } => {
                                let key = ByteView::from(
                                    &encode_property_value_record_key(
                                        &property,
                                        property_value_record_version,
                                    )[..],
                                );
                                write_ops.push_put(table, key, record, true);
                                if let Some(chain) = previous_chain {
                                    for old_version in chain.record_versions() {
                                        let key = ByteView::from(
                                            &encode_property_value_record_key(
                                                &property,
                                                old_version,
                                            )[..],
                                        );
                                        write_ops.push_delete(table, key);
                                        combined_encoding.encoded_bytes +=
                                            PROPERTY_RECORD_KEY_BYTES;
                                    }
                                }
                                if coalesce {
                                    staged_chains.insert(
                                        property.clone(),
                                        Some(PropertyValueChain::full(
                                            property_value_record_version,
                                        )),
                                    );
                                }
                                property_value_changes.push(PropertyValueChainChange::Reset {
                                    property,
                                    full_version: property_value_record_version,
                                });
                            }
                            EncodedPropertyValueMutation::AppendList {
                                record,
                                payload_bytes,
                                final_value,
                            } => {
                                let Some(chain) = previous_chain else {
                                    return Err(format!(
                                        "property-value append for {property} has no complete record"
                                    ));
                                };
                                if chain.reaches_limit(payload_bytes, state.property_value_limits) {
                                    let rollup = rollup_encoder.encode(final_value, timestamp)?;
                                    db_counters().timers_rare.record_elapsed(
                                        WorldStateTimerOp::PropertyValueRollupEncode,
                                        rollup.elapsed,
                                    );
                                    db_counters()
                                        .counters
                                        .inc(WorldStateCountOp::PropertyValueForegroundRollup);
                                    db_counters().counters.add(
                                        WorldStateCountOp::PropertyValueFullEncodedBytes,
                                        isize::try_from(rollup.record.len()).unwrap_or(isize::MAX),
                                    );
                                    combined_encoding.elapsed += rollup.elapsed;
                                    combined_encoding.encoded_bytes +=
                                        PROPERTY_RECORD_KEY_BYTES + rollup.record.len();
                                    let source = BatchOpSource::Property {
                                        relation: "object_propvalues",
                                        object: property.obj(),
                                        uuid: property.uuid(),
                                    };
                                    if combined_encoding.slowest.as_ref().is_none_or(
                                        |(_, slowest_elapsed, _)| rollup.elapsed > *slowest_elapsed,
                                    ) {
                                        combined_encoding.slowest = Some((
                                            source,
                                            rollup.elapsed,
                                            PROPERTY_RECORD_KEY_BYTES + rollup.record.len(),
                                        ));
                                    }

                                    let key = ByteView::from(
                                        &encode_property_value_record_key(
                                            &property,
                                            property_value_record_version,
                                        )[..],
                                    );
                                    write_ops.push_put(table, key, rollup.record, true);
                                    for old_version in chain.record_versions() {
                                        let key = ByteView::from(
                                            &encode_property_value_record_key(
                                                &property,
                                                old_version,
                                            )[..],
                                        );
                                        write_ops.push_delete(table, key);
                                        combined_encoding.encoded_bytes +=
                                            PROPERTY_RECORD_KEY_BYTES;
                                    }
                                    if coalesce {
                                        staged_chains.insert(
                                            property.clone(),
                                            Some(PropertyValueChain::full(
                                                property_value_record_version,
                                            )),
                                        );
                                    }
                                    property_value_changes.push(PropertyValueChainChange::Reset {
                                        property,
                                        full_version: property_value_record_version,
                                    });
                                } else {
                                    let key = ByteView::from(
                                        &encode_property_value_record_key(
                                            &property,
                                            property_value_record_version,
                                        )[..],
                                    );
                                    write_ops.push_put(table, key, record, true);
                                    if coalesce {
                                        let mut updated = chain.clone();
                                        updated.push_append(
                                            property_value_record_version,
                                            payload_bytes,
                                        );
                                        staged_chains.insert(property.clone(), Some(updated));
                                    }
                                    property_value_changes.push(PropertyValueChainChange::Append {
                                        property,
                                        record_version: property_value_record_version,
                                        payload_bytes,
                                    });
                                }
                            }
                            EncodedPropertyValueMutation::Delete => {
                                if let Some(chain) = previous_chain {
                                    for old_version in chain.record_versions() {
                                        let key = ByteView::from(
                                            &encode_property_value_record_key(
                                                &property,
                                                old_version,
                                            )[..],
                                        );
                                        write_ops.push_delete(table, key);
                                        combined_encoding.encoded_bytes +=
                                            PROPERTY_RECORD_KEY_BYTES;
                                    }
                                }
                                if coalesce {
                                    staged_chains.insert(property.clone(), None);
                                }
                                property_value_changes
                                    .push(PropertyValueChainChange::Delete(property));
                            }
                        }
                    }
                }
            }

            if property_value_changes.len() > changes_before {
                staged_record_version = property_value_record_version
                    .checked_add(1)
                    .ok_or_else(|| "property-value record version exhausted".to_string())?;
            }
        }

        Ok(Self {
            engine,
            state,
            write_ops: write_ops.into_vec(),
            last_version,
            transaction: last_transaction,
            property_value_changes,
            next_property_value_record_version: staged_record_version,
            encoding: combined_encoding,
        })
    }

    pub(super) fn commit(self) -> Result<PersistedBatch<'a>, String> {
        let engine = self.engine;
        self.commit_with(|ops| {
            engine
                .commit(&mut ops.into_iter())
                .map_err(|error| error.to_string())
        })
    }

    fn commit_with(
        self,
        store: impl FnOnce(Vec<WriteOp>) -> Result<CommitStats, String>,
    ) -> Result<PersistedBatch<'a>, String> {
        let Self {
            engine,
            state,
            write_ops,
            last_version,
            transaction,
            property_value_changes,
            next_property_value_record_version,
            encoding,
        } = self;
        let op_count = write_ops.len();
        let activity_before = engine.maintenance_activity();
        let commit_start = Instant::now();
        store(write_ops)?;
        let commit_elapsed = commit_start.elapsed();
        db_counters()
            .timers_rare
            .record_elapsed(WorldStateTimerOp::BatchWriterCommit, commit_elapsed);
        for change in property_value_changes {
            match change {
                PropertyValueChainChange::Reset {
                    property,
                    full_version,
                } => {
                    state
                        .property_value_chains
                        .insert(property, PropertyValueChain::full(full_version));
                }
                PropertyValueChainChange::Append {
                    property,
                    record_version,
                    payload_bytes,
                } => {
                    state
                        .property_value_chains
                        .get_mut(&property)
                        .expect("validated property-value append chain")
                        .push_append(record_version, payload_bytes);
                }
                PropertyValueChainChange::Delete(property) => {
                    state.property_value_chains.remove(&property);
                }
            }
        }
        state.next_property_value_record_version = next_property_value_record_version;

        if encoding.elapsed > ENCODE_WARNING_DURATION
            && let Some((slowest_target, slowest_encode_elapsed, slowest_encoded_bytes)) =
                encoding.slowest
        {
            let activity_after = engine.maintenance_activity();
            warn!(
                op_count,
                encoded_bytes = encoding.encoded_bytes,
                version = last_version,
                transaction,
                encode_elapsed = ?encoding.elapsed,
                ?commit_elapsed,
                slowest_target = %slowest_target,
                ?slowest_encode_elapsed,
                slowest_encoded_bytes,
                outstanding_flushes_before = activity_before.map(|(f, _)| f),
                outstanding_flushes_after = activity_after.map(|(f, _)| f),
                active_compactions_before = activity_before.map(|(_, c)| c),
                active_compactions_after = activity_after.map(|(_, c)| c),
                "Slow batch encoding. This value used the most encoding time. Split large property values across properties."
            );
        } else if commit_elapsed > WRITE_WARNING_DURATION {
            let activity_after = engine.maintenance_activity();
            warn!(
                op_count,
                encoded_bytes = encoding.encoded_bytes,
                version = last_version,
                transaction,
                encode_elapsed = ?encoding.elapsed,
                ?commit_elapsed,
                outstanding_flushes_before = activity_before.map(|(f, _)| f),
                outstanding_flushes_after = activity_after.map(|(f, _)| f),
                active_compactions_before = activity_before.map(|(_, c)| c),
                active_compactions_after = activity_after.map(|(_, c)| c),
                "Slow storage batch commit"
            );
        }

        Ok(PersistedBatch {
            engine,
            state,
            last_version,
        })
    }
}

impl PersistedBatch<'_> {
    pub(super) fn complete(self, completed_version: &AtomicU64) {
        completed_version.store(self.last_version, Ordering::Release);
        self.state.next_version = self.last_version + 1;
        BatchWriter::reply_ready_barriers(self.state, self.last_version);
        BatchWriter::reply_ready_snapshots(self.engine, self.state, self.last_version);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TableConfig, storage::open_engine};
    use moor_var::v_int;

    #[test]
    fn storage_failure_preserves_metadata_and_success_completes_waiters() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("persist.db");
        let engine = open_engine(&path, &crate::DatabaseConfig::for_test()).unwrap();
        let table = engine
            .open_table("values", &TableConfig::default())
            .unwrap();
        let property = PropertyKey::new(&Obj::mk_id(42), Uuid::from_u128(7));
        let mut state = WriterState::new(AHashMap::new(), PROPERTY_VALUE_CHAIN_LIMITS);
        let completed = AtomicU64::new(0);
        let (sender, _receiver) = flume::bounded(1);
        let rollup = RollupEncoder { sender };
        let record =
            encode_full_record(&mut planus::Builder::new(), &v_int(42), Timestamp(1)).unwrap();
        let batch = || EncodedCommitBatch {
            version: 1,
            timestamp: Timestamp(1),
            operations: vec![EncodedBatchOp {
                table,
                op_type: EncodedBatchOpType::PropertyValue(EncodedPropertyValueOp {
                    property: property.clone(),
                    mutation: EncodedPropertyValueMutation::Replace {
                        record: record.clone(),
                    },
                }),
            }],
            encoding: EncodingStats {
                elapsed: Duration::ZERO,
                encoded_bytes: record.len(),
                slowest: None,
            },
        };
        let (reply, barrier) = oneshot::channel();
        state.barrier_waiters.push((1, reply));
        let (reply, snapshot) = oneshot::channel();
        state.snapshot_waiters.push((1, reply));
        let result = PreparedPersistence::prepare(engine.as_ref(), batch(), &mut state, &rollup)
            .unwrap()
            .commit_with(|_| Err("injected storage error".to_string()));
        assert!(matches!(result, Err(ref e) if e == "injected storage error"));
        drop(result);
        assert_eq!(state.next_version, 1);
        assert_eq!(state.next_property_value_record_version, 1);
        assert!(state.property_value_chains.is_empty());
        assert_eq!(completed.load(Ordering::Acquire), 0);
        assert!(barrier.try_recv().is_err());
        assert!(snapshot.try_recv().is_err());
        let key = encode_property_value_record_key(&property, 1);
        assert!(engine.get(table, &key).unwrap().is_none());

        let persisted = PreparedPersistence::prepare(engine.as_ref(), batch(), &mut state, &rollup)
            .unwrap()
            .commit()
            .unwrap();
        // Acceptance and metadata updates precede publication to waiters.
        assert_eq!(completed.load(Ordering::Acquire), 0);
        assert!(barrier.try_recv().is_err());
        persisted.complete(&completed);
        assert_eq!(completed.load(Ordering::Acquire), 1);
        assert_eq!(state.next_version, 2);
        assert_eq!(state.next_property_value_record_version, 2);
        assert_eq!(
            state.property_value_chains[&property],
            PropertyValueChain::full(1)
        );
        barrier.recv().unwrap().unwrap();
        let snapshot = snapshot.recv().unwrap().unwrap();
        assert_eq!(
            snapshot.get(table, &key).unwrap().unwrap().as_ref(),
            record.as_ref()
        );
    }
}

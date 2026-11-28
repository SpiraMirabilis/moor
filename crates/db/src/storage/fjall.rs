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

//! Fjall implementation of [`StorageEngine`].

use super::{
    CommitStats, CompactionOutcome, EngineSnapshot, KeyRange, KvIter, StorageEngine, TableId,
    WriteOp,
};
use crate::{DatabaseOpenError, Error, StorageMaintenanceStats, TableConfig};
use byteview::ByteView;
use fjall::{KeyspaceCreateOptions, PersistMode, Readable};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

pub(crate) struct FjallEngine {
    db: fjall::Database,
    path: PathBuf,
    tables: RwLock<Vec<fjall::Keyspace>>,
    table_index: Mutex<HashMap<&'static str, TableId>>,
}

struct FjallIter(fjall::Iter);

impl Iterator for FjallIter {
    type Item = Result<(ByteView, ByteView), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|guard| {
            guard
                .into_inner()
                .map(|(k, v)| (ByteView::from(k), ByteView::from(v)))
                .map_err(|error| Error::RetrievalFailure(error.to_string()))
        })
    }
}

struct FjallSnapshot {
    snapshot: fjall::Snapshot,
    tables: Vec<fjall::Keyspace>,
}

impl FjallSnapshot {
    fn keyspace(&self, table: TableId) -> Result<&fjall::Keyspace, Error> {
        self.tables
            .get(table.0 as usize)
            .ok_or_else(|| Error::RetrievalFailure(format!("unknown table id {}", table.0)))
    }
}

impl EngineSnapshot for FjallSnapshot {
    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let keyspace = self.keyspace(table)?;
        self.snapshot
            .get(keyspace, key)
            .map(|opt| opt.map(ByteView::from))
            .map_err(|error| Error::RetrievalFailure(error.to_string()))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let keyspace = self.keyspace(table)?;
        let iter: Box<dyn KvIter + 'a> = match bounds {
            KeyRange::All => Box::new(FjallIter(self.snapshot.iter(keyspace))),
            KeyRange::Inclusive(start, end) => {
                if start > end {
                    Box::new(std::iter::empty())
                } else {
                    Box::new(FjallIter(self.snapshot.range(keyspace, start..=end)))
                }
            }
            KeyRange::Prefix(prefix) => {
                if prefix.is_empty() {
                    Box::new(FjallIter(self.snapshot.iter(keyspace)))
                } else {
                    Box::new(FjallIter(self.snapshot.prefix(keyspace, prefix)))
                }
            }
        };
        Ok(iter)
    }
}

impl FjallEngine {
    pub(crate) fn open(path: &Path) -> Result<Self, DatabaseOpenError> {
        let db =
            fjall::Database::builder(path)
                .open()
                .map_err(|error| DatabaseOpenError::Open {
                    path: path.to_path_buf(),
                    detail: error.to_string(),
                })?;
        Ok(Self {
            db,
            path: path.to_path_buf(),
            tables: RwLock::new(Vec::new()),
            table_index: Mutex::new(HashMap::new()),
        })
    }

    fn keyspace_options(config: &TableConfig) -> KeyspaceCreateOptions {
        let mut opts = KeyspaceCreateOptions::default();
        if let Some(max_memtable_size) = config.max_memtable_size {
            opts = opts.max_memtable_size(max_memtable_size);
        }
        opts
    }

    fn keyspace(&self, table: TableId) -> Result<fjall::Keyspace, Error> {
        self.tables
            .read()
            .get(table.0 as usize)
            .cloned()
            .ok_or_else(|| Error::RetrievalFailure(format!("unknown table id {}", table.0)))
    }
}

impl StorageEngine for FjallEngine {
    fn open_table(&self, name: &'static str, options: &TableConfig) -> Result<TableId, Error> {
        let mut index = self.table_index.lock();
        if let Some(&id) = index.get(name) {
            return Ok(id);
        }

        let keyspace = self
            .db
            .keyspace(name, || Self::keyspace_options(options))
            .map_err(|error| Error::StorageFailure(error.to_string()))?;

        let mut tables = self.tables.write();
        let id = u16::try_from(tables.len())
            .map(TableId)
            .map_err(|_| Error::StorageFailure("too many open storage tables".to_string()))?;
        tables.push(keyspace);
        index.insert(name, id);
        Ok(id)
    }

    fn table_exists(&self, name: &str) -> bool {
        self.db.keyspace_exists(name)
    }

    fn table_count(&self) -> usize {
        self.db.keyspace_count()
    }

    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let keyspace = self.keyspace(table)?;
        keyspace
            .get(key)
            .map(|opt| opt.map(ByteView::from))
            .map_err(|error| Error::RetrievalFailure(error.to_string()))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let keyspace = self.keyspace(table)?;
        let iter: Box<dyn KvIter + 'a> = match bounds {
            KeyRange::All => Box::new(FjallIter(keyspace.iter())),
            KeyRange::Inclusive(start, end) => {
                if start > end {
                    Box::new(std::iter::empty())
                } else {
                    Box::new(FjallIter(keyspace.range(start..=end)))
                }
            }
            KeyRange::Prefix(prefix) => {
                if prefix.is_empty() {
                    Box::new(FjallIter(keyspace.iter()))
                } else {
                    Box::new(FjallIter(keyspace.prefix(prefix)))
                }
            }
        };
        Ok(iter)
    }

    fn commit(&self, ops: &mut dyn Iterator<Item = WriteOp>) -> Result<CommitStats, Error> {
        let mut batch = self.db.batch();
        let mut op_count = 0usize;
        {
            let tables = self.tables.read();
            for op in ops {
                op_count += 1;
                match op {
                    WriteOp::Put { table, key, value } => {
                        let keyspace = tables.get(table.0 as usize).ok_or_else(|| {
                            Error::StorageFailure(format!("unknown table id {}", table.0))
                        })?;
                        batch.insert(keyspace, key, value);
                    }
                    WriteOp::Delete { table, key } => {
                        let keyspace = tables.get(table.0 as usize).ok_or_else(|| {
                            Error::StorageFailure(format!("unknown table id {}", table.0))
                        })?;
                        batch.remove(keyspace, key);
                    }
                }
            }
        }
        batch.commit().map_err(|error| {
            Error::StorageFailure(format!("failed to commit Fjall write batch: {error}"))
        })?;
        Ok(CommitStats { op_count })
    }

    fn sync(&self) -> Result<(), Error> {
        self.db
            .persist(PersistMode::SyncAll)
            .map_err(|error| Error::StorageFailure(error.to_string()))
    }

    fn snapshot(&self) -> Result<Box<dyn EngineSnapshot>, Error> {
        let tables = self.tables.read().clone();
        let snapshot = self.db.snapshot();
        Ok(Box::new(FjallSnapshot { snapshot, tables }))
    }

    fn disk_bytes(&self) -> u64 {
        self.db.disk_space().unwrap_or_default()
    }

    fn storage_paths(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn maintenance_stats(&self) -> Option<StorageMaintenanceStats> {
        Some(StorageMaintenanceStats {
            write_buffer_bytes: self.db.write_buffer_size(),
            outstanding_flushes: self.db.outstanding_flushes(),
            active_compactions: self.db.active_compactions(),
            compactions_completed: self.db.compactions_completed(),
            compaction_time: self.db.time_compacting(),
            journal_count: self.db.journal_count(),
            journal_bytes: self.db.journal_disk_space().unwrap_or_default(),
            disk_bytes: self.db.disk_space().unwrap_or_default(),
        })
    }

    fn maintenance_activity(&self) -> Option<(usize, usize)> {
        Some((self.db.outstanding_flushes(), self.db.active_compactions()))
    }

    fn compact(&self, table: TableId) -> Result<CompactionOutcome, Error> {
        let keyspace = self.keyspace(table)?;
        let bytes_before_flush = keyspace.disk_space();

        // TODO(fjall#313): This adapter is temporary. Replace it with Fjall's supported public API
        // for flushing and major-compacting a live keyspace when that API exists.
        // https://github.com/fjall-rs/fjall/issues/313
        if let Err(error) = keyspace.rotate_memtable_and_wait() {
            return Ok(CompactionOutcome::Failed {
                bytes_before: bytes_before_flush,
                bytes_after: bytes_before_flush,
                error: error.to_string(),
            });
        }
        let bytes_before = keyspace.disk_space();
        if let Err(error) = keyspace.major_compact() {
            return Ok(CompactionOutcome::Failed {
                bytes_before,
                bytes_after: keyspace.disk_space(),
                error: error.to_string(),
            });
        }

        Ok(CompactionOutcome::Completed {
            bytes_before,
            bytes_after: keyspace.disk_space(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::contract_tests::run_storage_engine_contract_tests;
    use std::sync::Arc;

    #[test]
    fn fjall_engine_passes_contract_tests() {
        run_storage_engine_contract_tests(|path| {
            Arc::new(FjallEngine::open(path).expect("open fjall engine"))
        });
    }

    #[test]
    fn fjall_compact_rotates_only_selected_keyspace() {
        let dir = tempfile::tempdir().unwrap();
        let engine = FjallEngine::open(dir.path()).unwrap();
        let selected_id = engine
            .open_table("selected", &TableConfig::default())
            .unwrap();
        let unrelated_id = engine
            .open_table("unrelated", &TableConfig::default())
            .unwrap();
        engine
            .commit(
                &mut [
                    WriteOp::Put {
                        table: selected_id,
                        key: ByteView::from(&b"k1"[..]),
                        value: ByteView::from(&b"v1"[..]),
                    },
                    WriteOp::Put {
                        table: unrelated_id,
                        key: ByteView::from(&b"k2"[..]),
                        value: ByteView::from(&b"v2"[..]),
                    },
                ]
                .into_iter(),
            )
            .unwrap();

        let selected_ks = engine.keyspace(selected_id).unwrap();
        let unrelated_ks = engine.keyspace(unrelated_id).unwrap();
        let selected_before = selected_ks.table_count();
        let unrelated_before = unrelated_ks.table_count();

        let outcome = engine.compact(selected_id).unwrap();
        assert!(matches!(outcome, CompactionOutcome::Completed { .. }));
        assert!(selected_ks.table_count() > selected_before);
        assert_eq!(unrelated_ks.table_count(), unrelated_before);
    }
}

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

//! `redb` implementation of [`StorageEngine`] and [`EngineSnapshot`].
//!
//! Uses a single copy-on-write B-tree file with native MVCC read transactions and zero-copy
//! `OwnedRange` iterators.

use crate::{
    DatabaseOpenError, Error, RedbConfig, StorageMaintenanceStats, TableConfig,
    storage::{
        CommitStats, CompactionOutcome, EngineSnapshot, KeyRange, KvIter, StorageEngine, TableId,
        WriteOp,
    },
};
use byteview::ByteView;
use parking_lot::RwLock;
use redb::{
    Builder, Database, Durability, OwnedRange, ReadOnlyTable, ReadableDatabase, ReadableTable,
    TableDefinition, TableError,
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

const DEFAULT_CACHE_SIZE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB

type RawTableDef = TableDefinition<'static, &'static [u8], &'static [u8]>;

fn table_def(name: &'static str) -> RawTableDef {
    TableDefinition::new(name)
}

fn prefix_exclusive_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

struct RedbKvIter {
    inner: OwnedRange<&'static [u8], &'static [u8]>,
}

impl Iterator for RedbKvIter {
    type Item = Result<(ByteView, ByteView), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let entry = self.inner.next()?;
        Some(
            entry
                .map(|(k, v)| (ByteView::from(k.value()), ByteView::from(v.value())))
                .map_err(|e| Error::RetrievalFailure(format!("redb range read failed: {e}"))),
        )
    }
}

fn range_on_table<'a>(
    table: &ReadOnlyTable<&'static [u8], &'static [u8]>,
    bounds: KeyRange,
) -> Result<Box<dyn KvIter + 'a>, Error> {
    let owned = match bounds {
        KeyRange::All => table
            .range_owned(..)
            .map_err(|e| Error::RetrievalFailure(format!("redb range_owned failed: {e}")))?,
        KeyRange::Inclusive(start, end) => {
            if start.as_ref() > end.as_ref() {
                return Ok(Box::new(std::iter::empty()));
            }
            table
                .range_owned(start.as_ref()..=end.as_ref())
                .map_err(|e| Error::RetrievalFailure(format!("redb range_owned failed: {e}")))?
        }
        KeyRange::Prefix(prefix) => {
            if prefix.is_empty() {
                table
                    .range_owned(..)
                    .map_err(|e| Error::RetrievalFailure(format!("redb range_owned failed: {e}")))?
            } else if let Some(upper) = prefix_exclusive_upper_bound(prefix.as_ref()) {
                table
                    .range_owned(prefix.as_ref()..upper.as_slice())
                    .map_err(|e| Error::RetrievalFailure(format!("redb range_owned failed: {e}")))?
            } else {
                table
                    .range_owned(prefix.as_ref()..)
                    .map_err(|e| Error::RetrievalFailure(format!("redb range_owned failed: {e}")))?
            }
        }
    };
    Ok(Box::new(RedbKvIter { inner: owned }))
}

struct TableRegistry {
    by_id: Vec<&'static str>,
    by_name: HashMap<&'static str, TableId>,
}

impl TableRegistry {
    fn new() -> Self {
        Self {
            by_id: Vec::new(),
            by_name: HashMap::new(),
        }
    }
}

/// Point-in-time MVCC snapshot backed by a `redb::ReadTransaction` and pre-opened tables.
pub(crate) struct RedbSnapshot {
    tables: Vec<Option<ReadOnlyTable<&'static [u8], &'static [u8]>>>,
}

impl EngineSnapshot for RedbSnapshot {
    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let Some(Some(tbl)) = self.tables.get(table.0 as usize) else {
            return Err(Error::RetrievalFailure(format!(
                "unknown redb table id {}",
                table.0
            )));
        };
        let value = tbl
            .get(key)
            .map_err(|e| Error::RetrievalFailure(format!("redb snapshot get failed: {e}")))?;
        Ok(value.map(|guard| ByteView::from(guard.value())))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let Some(Some(tbl)) = self.tables.get(table.0 as usize) else {
            return Err(Error::RetrievalFailure(format!(
                "unknown redb table id {}",
                table.0
            )));
        };
        range_on_table(tbl, bounds)
    }
}

/// Pure-Rust copy-on-write B-tree storage engine backed by `redb`.
pub(crate) struct RedbEngine {
    path: PathBuf,
    db: Database,
    tables: RwLock<TableRegistry>,
    durable_commits: bool,
}

impl RedbEngine {
    pub(crate) fn open(path: &Path, config: RedbConfig) -> Result<Self, DatabaseOpenError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to create parent directory: {error}"),
            })?;
        }

        let cache_size = config.cache_size_bytes.unwrap_or(DEFAULT_CACHE_SIZE_BYTES);
        let durable_commits = config.durable_commits.unwrap_or(true);

        let db = Builder::new()
            .set_cache_size(cache_size)
            .create(path)
            .map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to open redb database: {error}"),
            })?;

        Ok(Self {
            path: path.to_path_buf(),
            db,
            tables: RwLock::new(TableRegistry::new()),
            durable_commits,
        })
    }

    fn table_name(&self, table: TableId) -> Result<&'static str, Error> {
        self.tables
            .read()
            .by_id
            .get(table.0 as usize)
            .copied()
            .ok_or_else(|| Error::RetrievalFailure(format!("unknown redb table id {}", table.0)))
    }
}

impl StorageEngine for RedbEngine {
    fn open_table(&self, name: &'static str, _options: &TableConfig) -> Result<TableId, Error> {
        if let Some(&id) = self.tables.read().by_name.get(name) {
            return Ok(id);
        }

        let mut registry = self.tables.write();
        if let Some(&id) = registry.by_name.get(name) {
            return Ok(id);
        }

        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| Error::StorageFailure(format!("redb begin_write failed: {e}")))?;
        {
            let _table = write_txn.open_table(table_def(name)).map_err(|e| {
                Error::StorageFailure(format!("redb open_table({name}) failed: {e}"))
            })?;
        }
        write_txn.commit().map_err(|e| {
            Error::StorageFailure(format!("redb commit open_table({name}) failed: {e}"))
        })?;

        let id = TableId(
            u16::try_from(registry.by_id.len())
                .map_err(|_| Error::StorageFailure("redb table limit exceeded".to_string()))?,
        );
        registry.by_id.push(name);
        registry.by_name.insert(name, id);
        Ok(id)
    }

    fn table_exists(&self, name: &str) -> bool {
        let Ok(read_txn) = self.db.begin_read() else {
            return false;
        };
        let def: TableDefinition<'_, &'static [u8], &'static [u8]> = TableDefinition::new(name);
        match read_txn.open_table(def) {
            Ok(_) => true,
            Err(TableError::TableDoesNotExist(_)) => false,
            Err(_) => false,
        }
    }

    fn table_count(&self) -> usize {
        let Ok(read_txn) = self.db.begin_read() else {
            return 0;
        };
        read_txn.list_tables().map_or(0, Iterator::count)
    }

    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let name = self.table_name(table)?;
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| Error::RetrievalFailure(format!("redb begin_read failed: {e}")))?;
        let tbl = read_txn
            .open_table(table_def(name))
            .map_err(|e| Error::RetrievalFailure(format!("redb open_table({name}) failed: {e}")))?;
        let value = tbl
            .get(key)
            .map_err(|e| Error::RetrievalFailure(format!("redb get failed: {e}")))?;
        Ok(value.map(|guard| ByteView::from(guard.value())))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let name = self.table_name(table)?;
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| Error::RetrievalFailure(format!("redb begin_read failed: {e}")))?;
        let tbl = read_txn
            .open_table(table_def(name))
            .map_err(|e| Error::RetrievalFailure(format!("redb open_table({name}) failed: {e}")))?;
        range_on_table(&tbl, bounds)
    }

    fn commit(&self, ops: &mut dyn Iterator<Item = WriteOp>) -> Result<CommitStats, Error> {
        let table_names: Vec<&'static str> = self.tables.read().by_id.clone();
        let mut write_txn = self
            .db
            .begin_write()
            .map_err(|e| Error::StorageFailure(format!("redb begin_write failed: {e}")))?;
        if !self.durable_commits {
            write_txn
                .set_durability(Durability::None)
                .map_err(|e| Error::StorageFailure(format!("redb set_durability failed: {e}")))?;
        }

        let mut op_count = 0usize;
        {
            let mut opened: Vec<Option<redb::Table<'_, &'static [u8], &'static [u8]>>> =
                (0..table_names.len()).map(|_| None).collect();

            for op in ops {
                let (table_id, key, maybe_value) = match op {
                    WriteOp::Put { table, key, value } => (table, key, Some(value)),
                    WriteOp::Delete { table, key } => (table, key, None),
                };
                let idx = table_id.0 as usize;
                let Some(&name) = table_names.get(idx) else {
                    return Err(Error::StorageFailure(format!(
                        "unknown redb table id {}",
                        table_id.0
                    )));
                };
                let slot = &mut opened[idx];
                let tbl = match slot {
                    Some(tbl) => tbl,
                    None => {
                        let opened_tbl = write_txn.open_table(table_def(name)).map_err(|e| {
                            Error::StorageFailure(format!("redb open_table({name}) failed: {e}"))
                        })?;
                        slot.insert(opened_tbl)
                    }
                };
                if let Some(value) = maybe_value {
                    tbl.insert(key.as_ref(), value.as_ref())
                        .map_err(|e| Error::StorageFailure(format!("redb insert failed: {e}")))?;
                } else {
                    tbl.remove(key.as_ref())
                        .map_err(|e| Error::StorageFailure(format!("redb remove failed: {e}")))?;
                }
                op_count += 1;
            }
        }

        write_txn
            .commit()
            .map_err(|e| Error::StorageFailure(format!("redb commit failed: {e}")))?;
        Ok(CommitStats { op_count })
    }

    fn sync(&self) -> Result<(), Error> {
        let mut write_txn = self
            .db
            .begin_write()
            .map_err(|e| Error::StorageFailure(format!("redb sync begin_write failed: {e}")))?;
        write_txn
            .set_durability(Durability::Immediate)
            .map_err(|e| Error::StorageFailure(format!("redb sync set_durability failed: {e}")))?;
        write_txn
            .commit()
            .map_err(|e| Error::StorageFailure(format!("redb sync commit failed: {e}")))?;
        Ok(())
    }

    fn snapshot(&self) -> Result<Box<dyn EngineSnapshot>, Error> {
        let table_names: Vec<&'static str> = self.tables.read().by_id.clone();
        let read_txn = self.db.begin_read().map_err(|e| {
            Error::RetrievalFailure(format!("redb snapshot begin_read failed: {e}"))
        })?;
        let mut tables = Vec::with_capacity(table_names.len());
        for name in table_names {
            match read_txn.open_table(table_def(name)) {
                Ok(tbl) => tables.push(Some(tbl)),
                Err(TableError::TableDoesNotExist(_)) => tables.push(None),
                Err(e) => {
                    return Err(Error::RetrievalFailure(format!(
                        "redb snapshot open_table({name}) failed: {e}"
                    )));
                }
            }
        }
        Ok(Box::new(RedbSnapshot { tables }))
    }

    fn disk_bytes(&self) -> u64 {
        std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    fn storage_paths(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn maintenance_stats(&self) -> Option<StorageMaintenanceStats> {
        None
    }

    fn compact(&self, _table: TableId) -> Result<CompactionOutcome, Error> {
        Ok(CompactionOutcome::Unsupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::contract_tests::run_storage_engine_contract_tests;
    use std::sync::Arc;

    #[test]
    fn redb_engine_passes_contract_tests() {
        run_storage_engine_contract_tests(|path| {
            Arc::new(RedbEngine::open(path, RedbConfig::default()).expect("open redb engine"))
        });
    }

    #[test]
    fn redb_storage_paths_and_disk_bytes_report_single_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("world.db");
        let engine = RedbEngine::open(&path, RedbConfig::default()).unwrap();
        let t = engine.open_table("items", &TableConfig::default()).unwrap();
        engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table: t,
                key: ByteView::from(&b"k"[..]),
                value: ByteView::from(&b"v"[..]),
            }))
            .unwrap();
        engine.sync().unwrap();

        assert_eq!(engine.storage_paths(), vec![path]);
        assert!(engine.disk_bytes() > 0);
        assert!(engine.maintenance_stats().is_none());
        assert_eq!(engine.compact(t).unwrap(), CompactionOutcome::Unsupported);
    }
}

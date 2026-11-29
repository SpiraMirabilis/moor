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

//! SQLite implementation of [`StorageEngine`] backed by bundled `rusqlite`.
//!
//! Large-blob relations (`object_propvalues`, `object_verbs`) use regular ROWID tables to avoid
//! `WITHOUT ROWID` B-tree fanout degradation; small fixed-size relations and `sequences` use
//! `WITHOUT ROWID`. Snapshots pin a dedicated WAL read transaction and expose `Send` cursors via
//! chunked keyset pagination (`WHERE k > ? ORDER BY k LIMIT N`).

use super::{
    CommitStats, CompactionOutcome, EngineSnapshot, KeyRange, KvIter, StorageEngine, TableId,
    WriteOp,
};
use crate::{DatabaseOpenError, Error, SqliteConfig, StorageMaintenanceStats, TableConfig};
use byteview::ByteView;
use parking_lot::{Mutex, RwLock};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};

const DEFAULT_CACHE_SIZE: i64 = -65_536; // 64 MiB
const DEFAULT_MMAP_SIZE: u64 = 256 * 1024 * 1024; // 256 MiB
const BUSY_TIMEOUT_MS: u32 = 5_000;
const MAX_READER_POOL: usize = 8;
const KEYSET_CHUNK_SIZE: i64 = 512;

fn is_large_blob_table(name: &str) -> bool {
    matches!(name, "object_propvalues" | "object_verbs")
}

fn validate_table_name(name: &str) -> Result<(), Error> {
    if !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        Ok(())
    } else {
        Err(Error::StorageFailure(format!(
            "invalid SQLite table name {name:?}"
        )))
    }
}

fn sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// Compute the exclusive upper bound for a byte prefix scan, or `None` if `prefix` is empty or
/// consists solely of `0xff` bytes (meaning there is no upper bound).
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

#[derive(Clone)]
struct TableMeta {
    name: &'static str,
    put_sql: String,
    del_sql: String,
    get_sql: String,
}

impl TableMeta {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            put_sql: format!(r#"INSERT OR REPLACE INTO "{name}" (k, v) VALUES (?1, ?2)"#),
            del_sql: format!(r#"DELETE FROM "{name}" WHERE k = ?1"#),
            get_sql: format!(r#"SELECT v FROM "{name}" WHERE k = ?1"#),
        }
    }
}

struct ReaderPool {
    path: PathBuf,
    config: SqliteConfig,
    idle: Mutex<Vec<Connection>>,
}

struct PooledReader<'a> {
    pool: &'a ReaderPool,
    conn: Option<Connection>,
}

impl PooledReader<'_> {
    fn conn(&self) -> &Connection {
        self.conn.as_ref().expect("pooled connection present")
    }
}

impl Drop for PooledReader<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut idle = self.pool.idle.lock();
            if idle.len() < MAX_READER_POOL {
                idle.push(conn);
            }
        }
    }
}

impl ReaderPool {
    fn open_reader_conn(path: &Path, config: &SqliteConfig) -> Result<Connection, Error> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags).map_err(|error| {
            Error::RetrievalFailure(format!("SQLite reader open failed: {error}"))
        })?;
        let cache_size = config.cache_size.unwrap_or(DEFAULT_CACHE_SIZE);
        let mmap_size = config.mmap_size.unwrap_or(DEFAULT_MMAP_SIZE);
        conn.execute_batch(&format!(
            "PRAGMA query_only = ON;\
             PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};\
             PRAGMA cache_size = {cache_size};\
             PRAGMA mmap_size = {mmap_size};"
        ))
        .map_err(|error| {
            Error::RetrievalFailure(format!("SQLite reader pragma failed: {error}"))
        })?;
        Ok(conn)
    }

    fn checkout(&self) -> Result<PooledReader<'_>, Error> {
        let conn = { self.idle.lock().pop() };
        let conn = match conn {
            Some(conn) => conn,
            None => Self::open_reader_conn(&self.path, &self.config)?,
        };
        Ok(PooledReader {
            pool: self,
            conn: Some(conn),
        })
    }
}

/// Owns a dedicated read-only connection holding an open WAL read transaction.
///
/// Dropping the last `Arc<SnapshotConn>` rolls back the read transaction and releases the WAL
/// read mark so subsequent checkpoints can truncate the WAL.
struct SnapshotConn {
    conn: Mutex<Connection>,
}

impl SnapshotConn {
    fn open(path: &Path, config: &SqliteConfig) -> Result<Self, Error> {
        let conn = ReaderPool::open_reader_conn(path, config)?;
        // Pin the WAL read mark immediately on snapshot creation; `BEGIN DEFERRED` alone does not
        // acquire a read snapshot until the first SELECT runs.
        conn.execute_batch("BEGIN DEFERRED;").map_err(|error| {
            Error::RetrievalFailure(format!("SQLite snapshot begin failed: {error}"))
        })?;
        let _: Option<i64> = conn
            .query_row("SELECT 1 FROM sqlite_master LIMIT 1", [], |row| row.get(0))
            .optional()
            .map_err(|error| {
                Error::RetrievalFailure(format!("SQLite snapshot pin failed: {error}"))
            })?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }
}

impl Drop for SnapshotConn {
    fn drop(&mut self) {
        let _ = self.conn.get_mut().execute_batch("ROLLBACK;");
    }
}

enum KeysetBounds {
    All,
    Inclusive { start: ByteView, end: ByteView },
    PrefixBounded { prefix: ByteView, upper: Vec<u8> },
    PrefixUnbounded { prefix: ByteView },
}

struct SqliteKeysetIter {
    snapshot: Arc<SnapshotConn>,
    table_name: &'static str,
    bounds: KeysetBounds,
    last_key: Option<ByteView>,
    buffer: std::vec::IntoIter<(ByteView, ByteView)>,
    done: bool,
}

impl SqliteKeysetIter {
    fn new(snapshot: Arc<SnapshotConn>, table_name: &'static str, range: KeyRange) -> Self {
        let (bounds, done) = match range {
            KeyRange::All => (KeysetBounds::All, false),
            KeyRange::Inclusive(start, end) => {
                let empty = start > end;
                (KeysetBounds::Inclusive { start, end }, empty)
            }
            KeyRange::Prefix(prefix) => {
                if prefix.is_empty() {
                    (KeysetBounds::All, false)
                } else if let Some(upper) = prefix_upper_bound(prefix.as_ref()) {
                    (KeysetBounds::PrefixBounded { prefix, upper }, false)
                } else {
                    (KeysetBounds::PrefixUnbounded { prefix }, false)
                }
            }
        };
        Self {
            snapshot,
            table_name,
            bounds,
            last_key: None,
            buffer: Vec::new().into_iter(),
            done,
        }
    }

    fn fetch_next_chunk(&mut self) -> Result<Vec<(ByteView, ByteView)>, Error> {
        let conn = self.snapshot.conn.lock();
        let table = self.table_name;
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<(ByteView, ByteView)> {
            let k: Vec<u8> = row.get(0)?;
            let v: Vec<u8> = row.get(1)?;
            Ok((ByteView::from(k), ByteView::from(v)))
        };

        let mut rows_out = Vec::with_capacity(KEYSET_CHUNK_SIZE as usize);
        match (&self.bounds, &self.last_key) {
            (KeysetBounds::All, None) => {
                let sql = format!(r#"SELECT k, v FROM "{table}" ORDER BY k LIMIT ?1"#);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::All, Some(last)) => {
                let sql = format!(r#"SELECT k, v FROM "{table}" WHERE k > ?1 ORDER BY k LIMIT ?2"#);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![last.as_ref(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::Inclusive { start, end }, None) => {
                let sql = format!(
                    r#"SELECT k, v FROM "{table}" WHERE k >= ?1 AND k <= ?2 ORDER BY k LIMIT ?3"#
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![start.as_ref(), end.as_ref(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::Inclusive { end, .. }, Some(last)) => {
                let sql = format!(
                    r#"SELECT k, v FROM "{table}" WHERE k > ?1 AND k <= ?2 ORDER BY k LIMIT ?3"#
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![last.as_ref(), end.as_ref(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::PrefixBounded { prefix, upper }, None) => {
                let sql = format!(
                    r#"SELECT k, v FROM "{table}" WHERE k >= ?1 AND k < ?2 ORDER BY k LIMIT ?3"#
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![
                        prefix.as_ref(),
                        upper.as_slice(),
                        KEYSET_CHUNK_SIZE
                    ])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::PrefixBounded { upper, .. }, Some(last)) => {
                let sql = format!(
                    r#"SELECT k, v FROM "{table}" WHERE k > ?1 AND k < ?2 ORDER BY k LIMIT ?3"#
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![last.as_ref(), upper.as_slice(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::PrefixUnbounded { prefix }, None) => {
                let sql =
                    format!(r#"SELECT k, v FROM "{table}" WHERE k >= ?1 ORDER BY k LIMIT ?2"#);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![prefix.as_ref(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
            (KeysetBounds::PrefixUnbounded { .. }, Some(last)) => {
                let sql = format!(r#"SELECT k, v FROM "{table}" WHERE k > ?1 ORDER BY k LIMIT ?2"#);
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                let mut rows = stmt
                    .query(params![last.as_ref(), KEYSET_CHUNK_SIZE])
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .map_err(|e| Error::RetrievalFailure(e.to_string()))?
                {
                    rows_out
                        .push(map_row(row).map_err(|e| Error::RetrievalFailure(e.to_string()))?);
                }
            }
        }
        Ok(rows_out)
    }
}

impl Iterator for SqliteKeysetIter {
    type Item = Result<(ByteView, ByteView), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.buffer.next() {
            return Some(Ok(item));
        }
        if self.done {
            return None;
        }
        match self.fetch_next_chunk() {
            Ok(chunk) => {
                if (chunk.len() as i64) < KEYSET_CHUNK_SIZE {
                    self.done = true;
                }
                if let Some((last_k, _)) = chunk.last() {
                    self.last_key = Some(last_k.clone());
                } else {
                    self.done = true;
                    return None;
                }
                self.buffer = chunk.into_iter();
                self.buffer.next().map(Ok)
            }
            Err(error) => {
                self.done = true;
                Some(Err(error))
            }
        }
    }
}

struct SqliteSnapshot {
    conn: Arc<SnapshotConn>,
    tables: Vec<TableMeta>,
}

impl SqliteSnapshot {
    fn table_meta(&self, table: TableId) -> Result<&TableMeta, Error> {
        self.tables
            .get(table.0 as usize)
            .ok_or_else(|| Error::RetrievalFailure(format!("unknown table id {}", table.0)))
    }
}

impl EngineSnapshot for SqliteSnapshot {
    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let meta = self.table_meta(table)?;
        let conn = self.conn.conn.lock();
        let mut stmt = conn
            .prepare(&meta.get_sql)
            .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
        let result: Option<Vec<u8>> = stmt
            .query_row(params![key], |row| row.get(0))
            .optional()
            .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
        Ok(result.map(ByteView::from))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let meta = self.table_meta(table)?;
        Ok(Box::new(SqliteKeysetIter::new(
            Arc::clone(&self.conn),
            meta.name,
            bounds,
        )))
    }
}

pub(crate) struct SqliteEngine {
    path: PathBuf,
    config: SqliteConfig,
    writer: Mutex<Connection>,
    readers: ReaderPool,
    tables: RwLock<Vec<TableMeta>>,
    table_index: Mutex<HashMap<&'static str, TableId>>,
}

impl SqliteEngine {
    pub(crate) fn open(path: &Path, config: SqliteConfig) -> Result<Self, DatabaseOpenError> {
        if path.is_dir() {
            return Err(DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: "SQLite storage engine requires a file path, not a directory".to_string(),
            });
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to create parent directory: {error}"),
            })?;
        }

        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn =
            Connection::open_with_flags(path, flags).map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: error.to_string(),
            })?;

        let mut pragmas = String::new();
        if let Some(page_size) = config.page_size {
            pragmas.push_str(&format!("PRAGMA page_size = {page_size};"));
        }
        let cache_size = config.cache_size.unwrap_or(DEFAULT_CACHE_SIZE);
        let mmap_size = config.mmap_size.unwrap_or(DEFAULT_MMAP_SIZE);
        pragmas.push_str(&format!(
            "PRAGMA journal_mode = WAL;\
             PRAGMA synchronous = NORMAL;\
             PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};\
             PRAGMA cache_size = {cache_size};\
             PRAGMA mmap_size = {mmap_size};\
             PRAGMA temp_store = MEMORY;"
        ));
        conn.execute_batch(&pragmas)
            .map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to configure SQLite pragmas: {error}"),
            })?;

        let path_buf = path.to_path_buf();
        Ok(Self {
            path: path_buf.clone(),
            config: config.clone(),
            writer: Mutex::new(conn),
            readers: ReaderPool {
                path: path_buf,
                config,
                idle: Mutex::new(Vec::new()),
            },
            tables: RwLock::new(Vec::new()),
            table_index: Mutex::new(HashMap::new()),
        })
    }

    fn table_meta(&self, table: TableId) -> Result<TableMeta, Error> {
        self.tables
            .read()
            .get(table.0 as usize)
            .cloned()
            .ok_or_else(|| Error::RetrievalFailure(format!("unknown table id {}", table.0)))
    }
}

impl StorageEngine for SqliteEngine {
    fn open_table(&self, name: &'static str, _options: &TableConfig) -> Result<TableId, Error> {
        validate_table_name(name)?;
        let mut index = self.table_index.lock();
        if let Some(&id) = index.get(name) {
            return Ok(id);
        }

        let ddl = if is_large_blob_table(name) {
            format!(r#"CREATE TABLE IF NOT EXISTS "{name}" (k BLOB PRIMARY KEY, v BLOB NOT NULL)"#)
        } else {
            format!(
                r#"CREATE TABLE IF NOT EXISTS "{name}" (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID"#
            )
        };
        {
            let writer = self.writer.lock();
            writer
                .execute_batch(&ddl)
                .map_err(|error| Error::StorageFailure(error.to_string()))?;
        }

        let mut tables = self.tables.write();
        let id = u16::try_from(tables.len())
            .map(TableId)
            .map_err(|_| Error::StorageFailure("too many open storage tables".to_string()))?;
        tables.push(TableMeta::new(name));
        index.insert(name, id);
        Ok(id)
    }

    fn table_exists(&self, name: &str) -> bool {
        let writer = self.writer.lock();
        writer
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1",
                params![name],
                |_| Ok(()),
            )
            .optional()
            .unwrap_or(None)
            .is_some()
    }

    fn table_count(&self) -> usize {
        let writer = self.writer.lock();
        writer
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| usize::try_from(count).unwrap_or(0))
            .unwrap_or(0)
    }

    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error> {
        let meta = self.table_meta(table)?;
        let reader = self.readers.checkout()?;
        let mut stmt = reader
            .conn()
            .prepare(&meta.get_sql)
            .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
        let result: Option<Vec<u8>> = stmt
            .query_row(params![key], |row| row.get(0))
            .optional()
            .map_err(|e| Error::RetrievalFailure(e.to_string()))?;
        Ok(result.map(ByteView::from))
    }

    fn range<'a>(
        &'a self,
        table: TableId,
        bounds: KeyRange,
    ) -> Result<Box<dyn KvIter + 'a>, Error> {
        let meta = self.table_meta(table)?;
        let snapshot = Arc::new(SnapshotConn::open(&self.path, &self.config)?);
        Ok(Box::new(SqliteKeysetIter::new(snapshot, meta.name, bounds)))
    }

    fn commit(&self, ops: &mut dyn Iterator<Item = WriteOp>) -> Result<CommitStats, Error> {
        let mut writer = self.writer.lock();
        let tables = self.tables.read();
        let tx = writer
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| {
                Error::StorageFailure(format!("failed to begin SQLite transaction: {error}"))
            })?;
        let mut put_stmts: Vec<Option<rusqlite::Statement<'_>>> =
            (0..tables.len()).map(|_| None).collect();
        let mut del_stmts: Vec<Option<rusqlite::Statement<'_>>> =
            (0..tables.len()).map(|_| None).collect();
        let mut op_count = 0usize;
        for op in ops {
            op_count += 1;
            match op {
                WriteOp::Put { table, key, value } => {
                    let idx = table.0 as usize;
                    let meta = tables.get(idx).ok_or_else(|| {
                        Error::StorageFailure(format!("unknown table id {}", table.0))
                    })?;
                    let stmt = match put_stmts[idx].as_mut() {
                        Some(stmt) => stmt,
                        None => {
                            let prepared = tx
                                .prepare(&meta.put_sql)
                                .map_err(|e| Error::StorageFailure(e.to_string()))?;
                            put_stmts[idx].insert(prepared)
                        }
                    };
                    stmt.execute(params![key.as_ref(), value.as_ref()])
                        .map_err(|e| Error::StorageFailure(e.to_string()))?;
                }
                WriteOp::Delete { table, key } => {
                    let idx = table.0 as usize;
                    let meta = tables.get(idx).ok_or_else(|| {
                        Error::StorageFailure(format!("unknown table id {}", table.0))
                    })?;
                    let stmt = match del_stmts[idx].as_mut() {
                        Some(stmt) => stmt,
                        None => {
                            let prepared = tx
                                .prepare(&meta.del_sql)
                                .map_err(|e| Error::StorageFailure(e.to_string()))?;
                            del_stmts[idx].insert(prepared)
                        }
                    };
                    stmt.execute(params![key.as_ref()])
                        .map_err(|e| Error::StorageFailure(e.to_string()))?;
                }
            }
        }
        drop(put_stmts);
        drop(del_stmts);
        drop(tables);
        tx.commit().map_err(|error| {
            Error::StorageFailure(format!("failed to commit SQLite transaction: {error}"))
        })?;
        Ok(CommitStats { op_count })
    }

    fn sync(&self) -> Result<(), Error> {
        let writer = self.writer.lock();
        writer
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .map_err(|error| {
                Error::StorageFailure(format!("SQLite WAL checkpoint failed: {error}"))
            })
    }

    fn snapshot(&self) -> Result<Box<dyn EngineSnapshot>, Error> {
        let tables = self.tables.read().clone();
        let conn = Arc::new(SnapshotConn::open(&self.path, &self.config)?);
        Ok(Box::new(SqliteSnapshot { conn, tables }))
    }

    fn disk_bytes(&self) -> u64 {
        let main = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let wal = std::fs::metadata(sidecar_path(&self.path, "-wal"))
            .map(|m| m.len())
            .unwrap_or(0);
        main.saturating_add(wal)
    }

    fn storage_paths(&self) -> Vec<PathBuf> {
        vec![
            self.path.clone(),
            sidecar_path(&self.path, "-wal"),
            sidecar_path(&self.path, "-shm"),
        ]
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

    #[test]
    fn sqlite_engine_passes_contract_tests() {
        run_storage_engine_contract_tests(|path| {
            Arc::new(SqliteEngine::open(path, SqliteConfig::default()).expect("open sqlite engine"))
        });
    }

    #[test]
    fn sqlite_uses_rowid_for_large_blob_tables_and_without_rowid_for_small_tables() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("world.db");
        let engine = SqliteEngine::open(&path, SqliteConfig::default()).unwrap();
        engine
            .open_table("object_propvalues", &TableConfig::default())
            .unwrap();
        engine
            .open_table("object_verbs", &TableConfig::default())
            .unwrap();
        engine
            .open_table("object_name", &TableConfig::default())
            .unwrap();
        engine
            .open_table("sequences", &TableConfig::default())
            .unwrap();

        let ddl_for = |name: &str| -> String {
            engine
                .writer
                .lock()
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1",
                    params![name],
                    |row| row.get(0),
                )
                .unwrap()
        };

        assert!(!ddl_for("object_propvalues").contains("WITHOUT ROWID"));
        assert!(!ddl_for("object_verbs").contains("WITHOUT ROWID"));
        assert!(ddl_for("object_name").contains("WITHOUT ROWID"));
        assert!(ddl_for("sequences").contains("WITHOUT ROWID"));
    }

    #[test]
    fn sqlite_keyset_pagination_handles_multi_chunk_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunks.db");
        let engine = SqliteEngine::open(&path, SqliteConfig::default()).unwrap();
        let table = engine.open_table("big", &TableConfig::default()).unwrap();

        let count: u32 = 1_300; // > 2 chunks of 512
        let ops: Vec<WriteOp> = (0..count)
            .map(|i| WriteOp::Put {
                table,
                key: ByteView::from(&i.to_be_bytes()[..]),
                value: ByteView::from(&i.to_le_bytes()[..]),
            })
            .collect();
        engine.commit(&mut ops.into_iter()).unwrap();

        let snap = engine.snapshot().unwrap();
        let all: Vec<(ByteView, ByteView)> = snap
            .range(table, KeyRange::All)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(all.len(), count as usize);
        for (i, (k, v)) in all.iter().enumerate() {
            assert_eq!(k.as_ref(), &(i as u32).to_be_bytes());
            assert_eq!(v.as_ref(), &(i as u32).to_le_bytes());
        }

        // Inclusive range spanning a chunk boundary
        let start = ByteView::from(&400u32.to_be_bytes()[..]);
        let end = ByteView::from(&1_100u32.to_be_bytes()[..]);
        let mid: Vec<(ByteView, ByteView)> = snap
            .range(table, KeyRange::Inclusive(start, end))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(mid.len(), 701);
        assert_eq!(mid.first().unwrap().0.as_ref(), &400u32.to_be_bytes());
        assert_eq!(mid.last().unwrap().0.as_ref(), &1_100u32.to_be_bytes());

        // Prefix scan on first 3 bytes = [0, 0, 2] -> 512..=767 (256 rows)
        let pref: Vec<(ByteView, ByteView)> = snap
            .range(table, KeyRange::Prefix(ByteView::from(&[0u8, 0, 2][..])))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(pref.len(), 256);
        assert_eq!(pref.first().unwrap().0.as_ref(), &512u32.to_be_bytes());
        assert_eq!(pref.last().unwrap().0.as_ref(), &767u32.to_be_bytes());
    }

    #[test]
    fn sqlite_storage_paths_include_sidecars_and_reports_disk_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("world.db");
        let engine = SqliteEngine::open(&path, SqliteConfig::default()).unwrap();
        let table = engine
            .open_table("sequences", &TableConfig::default())
            .unwrap();
        engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table,
                key: ByteView::from(&b"k"[..]),
                value: ByteView::from(&b"v"[..]),
            }))
            .unwrap();
        engine.sync().unwrap();

        let paths = engine.storage_paths();
        assert_eq!(paths.len(), 3);
        assert_eq!(paths[0], path);
        assert_eq!(paths[1], dir.path().join("world.db-wal"));
        assert_eq!(paths[2], dir.path().join("world.db-shm"));
        assert!(engine.disk_bytes() > 0);
        assert!(engine.maintenance_stats().is_none());
        assert_eq!(
            engine.compact(table).unwrap(),
            CompactionOutcome::Unsupported
        );
    }
}

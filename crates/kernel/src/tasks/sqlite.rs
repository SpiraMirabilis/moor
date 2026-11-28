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

//! SQLite client handle/cursor manager, path sandbox, per-connection worker threads,
//! parameter binding, and value conversion for the `sqlite_*()` built-in functions.
//!
//! # Concurrency & Invariants
//! - `Scheduler::lifecycle` and `SqliteManager::state` are strictly pure in-memory locks; neither
//!   is ever held across filesystem syscalls or SQLite calls.
//! - File-backed `Open` and `Delete` workers serialize path resolution, own-file protection,
//!   duplicate/open checks, and open/unlink calls under `SqliteManager::fs_op_lock`, which is
//!   never acquired from `admit()` or synchronous built-ins.
//! - Lock order is strictly acyclic:
//!   - Scheduler / sync reads: `Scheduler::lifecycle -> SqliteManager::state`
//!   - Worker Open / Delete: `SqliteManager::fs_op_lock -> SqliteManager::state` (brief check/update)
//!   - Completion callbacks: release all manager locks before invoking the callback.
//! - Each open SQLite handle is owned exclusively by one dedicated OS thread
//!   (`spawn_efficient("moor-sqlite-conn")`) together with all of its prepared cursor statements
//!   (`OwnedStmt`), finalized before the `rusqlite::Connection` drops.
//! - Every async job carries a per-job `cancelled: Arc<AtomicBool>` shared with
//!   `WakeCondition::Sqlite` and polled by SQLite's `progress_handler`, so killing a waiting task
//!   stops even an infinite recursive CTE promptly without disturbing other queued jobs.
//! - Every admitted job carries a `CompletionGuard` so its callback fires exactly once on every
//!   path, including errors, cancellation, send failure, shutdown, and worker panic.
//! - Worker threads hold `Weak<SqliteManager>`, so dropping the manager (or calling `close_all()`)
//!   interrupts every open handle, drops all channels, and tears down every worker thread cleanly.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

#[cfg(feature = "sqlite")]
use std::{collections::HashMap, sync::Weak};

#[cfg(feature = "sqlite")]
use moor_common::threading::spawn_efficient;
#[cfg(feature = "sqlite")]
use moor_var::ByteSized;
use moor_var::{
    E_EXEC, E_FILE, E_INVARG, E_NONE, E_PERM, E_QUOTA, E_TYPE, Error, ErrorCode, Obj, Var, Variant,
    v_binary, v_err, v_float, v_int, v_list, v_map, v_obj, v_str, v_string,
};
use moor_vm::{SqliteOpenMode, SqliteTaskOp};
use parking_lot::Mutex;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

#[cfg(feature = "sqlite")]
use std::{
    ffi::{CStr, c_char, c_int, c_void},
    sync::LazyLock,
    time::Duration,
};

#[cfg(feature = "sqlite")]
use rusqlite::{
    Connection, InterruptHandle, OpenFlags, ffi,
    functions::FunctionFlags,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
};

pub const DEFAULT_SQLITE_MAX_HANDLES: usize = 20;
pub const DEFAULT_SQLITE_MAX_CURSORS: usize = 64;
pub const DEFAULT_MAX_STRING_CONCAT: usize = 64_537_861;
pub const DEFAULT_MAX_LIST_VALUE_BYTES: usize = 64_537_861;

#[cfg(feature = "sqlite")]
const SQLITE_BUSY_MS: u64 = 1000;
#[cfg(feature = "sqlite")]
const PROGRESS_HANDLER_OPS: c_int = 1000;
#[cfg(feature = "sqlite")]
const MAX_REGEXP_CACHE_ENTRIES: usize = 256;

pub const SQLITE_PARSE_TYPES: u8 = 2;
pub const SQLITE_PARSE_OBJECTS: u8 = 4;
pub const SQLITE_SANITIZE_STRINGS: u8 = 8;
pub const DEFAULT_SQLITE_OPTIONS: u8 = SQLITE_PARSE_TYPES | SQLITE_PARSE_OBJECTS;

/// Limit categories accepted by `sqlite_limit(handle, category, value)`.
pub const LIMIT_CATEGORIES: &[(&str, i32)] = &[
    ("LIMIT_LENGTH", 0),
    ("LIMIT_SQL_LENGTH", 1),
    ("LIMIT_COLUMN", 2),
    ("LIMIT_EXPR_DEPTH", 3),
    ("LIMIT_COMPOUND_SELECT", 4),
    ("LIMIT_VDBE_OP", 5),
    ("LIMIT_FUNCTION_ARG", 6),
    ("LIMIT_ATTACHED", 7),
    ("LIMIT_LIKE_PATTERN_LENGTH", 8),
    ("LIMIT_VARIABLE_NUMBER", 9),
    ("LIMIT_TRIGGER_DEPTH", 10),
    ("LIMIT_WORKER_THREADS", 11),
];

const OWN_DB_SIDECAR_SUFFIXES: &[&str] = &[
    "",
    "-wal",
    "-shm",
    "-journal",
    "-lck",
    ".#new#",
    ".#new#-lck",
    ".#audit#",
    ".#audit#-lck",
    ".PANIC",
];

#[cfg(feature = "sqlite")]
const DELETE_SIDECAR_SUFFIXES: &[&str] = &["-wal", "-shm", "-journal"];

pub(crate) fn err_with_value(code: ErrorCode, msg: impl Into<String>, value: Var) -> Error {
    Error::new(code, Some(msg.into()), Some(value))
}

pub type SqliteCompletionCallback = Box<dyn FnOnce(u64, Result<Var, Error>) + Send + 'static>;

/// Guard that guarantees every admitted SQLite job invokes its completion callback exactly once,
/// even if the worker thread panics or exits early.
pub(crate) struct CompletionGuard {
    job_id: u64,
    callback: Option<SqliteCompletionCallback>,
}

impl CompletionGuard {
    fn new(job_id: u64, callback: SqliteCompletionCallback) -> Self {
        Self {
            job_id,
            callback: Some(callback),
        }
    }

    fn complete(mut self, outcome: Result<Var, Error>) {
        if let Some(cb) = self.callback.take() {
            cb(self.job_id, outcome);
        }
    }
}

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        if let Some(cb) = self.callback.take() {
            cb(
                self.job_id,
                Err(E_EXEC.msg("SQLite worker terminated unexpectedly")),
            );
        }
    }
}

/// Result of admitting a `SqliteTaskOp` after the calling task's transaction has committed.
pub enum AdmittedSqliteOp {
    /// Resolved immediately in `admit()` without spawning or waiting on a worker thread.
    Immediate(Result<Var, Error>),
    /// Admitted as an asynchronous job; park under `WakeCondition::Sqlite` and launch after
    /// dropping the scheduler lifecycle lock.
    Run(SqliteJob),
}

/// An admitted async SQLite job ready to launch after the scheduler releases its lifecycle lock.
pub struct SqliteJob {
    job_id: u64,
    cancelled: Arc<AtomicBool>,
    kind: SqliteJobKind,
}

impl SqliteJob {
    pub fn job_id(&self) -> u64 {
        self.job_id
    }

    pub fn cancelled_flag(&self) -> Arc<AtomicBool> {
        self.cancelled.clone()
    }
}

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) enum SqliteJobKind {
    Open {
        handle: i64,
        generation: u64,
        raw_path: String,
        display_path: String,
        options: u8,
        mode: SqliteOpenMode,
    },
    Command {
        handle: i64,
        generation: u64,
        cmd_tx: flume::Sender<ConnCommand>,
        request: ConnRequest,
    },
    Delete {
        raw_path: String,
    },
}

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) enum ConnCommand {
    Run {
        request: ConnRequest,
        cancelled: Arc<AtomicBool>,
        guard: CompletionGuard,
    },
    FinalizeCursor {
        cursor_id: i64,
    },
}

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
pub(crate) enum ConnRequest {
    Query {
        sql: String,
        include_headers: bool,
        options: u8,
        max_string_concat: usize,
        max_list_value_bytes: usize,
    },
    Execute {
        sql: String,
        params: Var,
        options: u8,
        max_string_concat: usize,
        max_list_value_bytes: usize,
    },
    Prepare {
        cursor_id: i64,
        sql: String,
        params: Option<Var>,
    },
    NextRow {
        cursor_id: i64,
        options: u8,
        max_string_concat: usize,
        max_list_value_bytes: usize,
    },
    Limit {
        category: i32,
        new_value: i32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

fn file_id_of_meta(_meta: &fs::Metadata) -> Option<FileId> {
    #[cfg(unix)]
    {
        Some(FileId {
            dev: _meta.dev(),
            ino: _meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

fn file_id_of(path: &Path) -> Option<FileId> {
    fs::metadata(path).ok().and_then(|m| file_id_of_meta(&m))
}

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
struct SqliteConnEntry {
    generation: u64,
    display_path: String,
    canonical_path: Option<PathBuf>,
    file_id: Option<FileId>,
    options: u8,
    readonly: bool,
    ready: bool,
    closing: bool,
    locks: usize,
    active_ops: usize,
    changes: i64,
    total_changes: i64,
    last_insert_rowid: i64,
    cmd_tx: Option<flume::Sender<ConnCommand>>,
    #[cfg(feature = "sqlite")]
    interrupt_handle: Option<Arc<InterruptHandle>>,
}

struct SqliteCursorEntry {
    handle: i64,
    generation: u64,
    options: u8,
    columns: Vec<String>,
    prepared: bool,
    busy: bool,
}

#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
struct PendingDelete {
    canonical_path: PathBuf,
    file_id: Option<FileId>,
}

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
struct SqliteManagerState {
    connections: BTreeMap<i64, SqliteConnEntry>,
    cursors: BTreeMap<i64, SqliteCursorEntry>,
    pending_deletes: BTreeMap<u64, PendingDelete>,
    next_handle: i64,
    next_cursor: i64,
    next_generation: u64,
    next_job_id: u64,
}

impl SqliteManagerState {
    fn new() -> Self {
        Self {
            connections: BTreeMap::new(),
            cursors: BTreeMap::new(),
            pending_deletes: BTreeMap::new(),
            next_handle: 1,
            next_cursor: 1,
            next_generation: 0,
            next_job_id: 0,
        }
    }

    fn next_job_id(&mut self) -> u64 {
        self.next_job_id = self.next_job_id.wrapping_add(1).max(1);
        self.next_job_id
    }

    fn next_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        self.next_generation
    }

    fn allocate_handle_id(&mut self) -> i64 {
        let id = self.next_handle;
        self.next_handle = self.next_handle.saturating_add(1);
        id
    }

    fn allocate_cursor_id(&mut self) -> i64 {
        let id = self.next_cursor;
        self.next_cursor = self.next_cursor.saturating_add(1);
        id
    }

    fn remove_handle(&mut self, handle: i64) -> Option<SqliteConnEntry> {
        let removed = self.connections.remove(&handle);
        if self.connections.is_empty() {
            self.next_handle = 1;
        }
        removed
    }

    fn remove_cursor(&mut self, cursor_id: i64) -> Option<SqliteCursorEntry> {
        let removed = self.cursors.remove(&cursor_id);
        if self.cursors.is_empty() {
            self.next_cursor = 1;
        }
        removed
    }

    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    fn find_open_by_path_or_id(
        &self,
        exclude_handle: Option<i64>,
        canonical_path: &Path,
        file_id: Option<FileId>,
    ) -> Option<i64> {
        for (&h, entry) in &self.connections {
            if exclude_handle == Some(h) || entry.closing {
                continue;
            }
            if entry.canonical_path.as_deref() == Some(canonical_path) {
                return Some(h);
            }
            if let (Some(a), Some(b)) = (file_id, entry.file_id)
                && a == b
            {
                return Some(h);
            }
        }
        None
    }

    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    fn has_pending_delete(&self, canonical_path: &Path, file_id: Option<FileId>) -> bool {
        self.pending_deletes.values().any(|pd| {
            pd.canonical_path == canonical_path
                || (file_id.is_some() && pd.file_id.is_some() && pd.file_id == file_id)
        })
    }
}

#[cfg(test)]
pub(crate) type TestSqliteLaunchHook =
    Box<dyn Fn(u64, &SqliteJobKind) -> Option<Result<Var, Error>> + Send + Sync>;

/// Scheduler-owned manager for all open SQLite client handles and prepared cursors.
pub struct SqliteManager {
    sqlite_dir: Option<PathBuf>,
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    protected_paths: Vec<PathBuf>,
    /// Serializes file-backed `Open` and `Delete` filesystem resolution, duplicate/open checks,
    /// and open/unlink syscalls. Never acquired under `Scheduler::lifecycle` or `self.state`.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    fs_op_lock: Mutex<()>,
    state: Mutex<SqliteManagerState>,
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    active_workers: Arc<AtomicUsize>,
    #[cfg(test)]
    launched_jobs: AtomicUsize,
    #[cfg(test)]
    test_hook: Mutex<Option<TestSqliteLaunchHook>>,
}

impl Default for SqliteManager {
    fn default() -> Self {
        Self::new(None, Vec::new())
    }
}

impl Drop for SqliteManager {
    fn drop(&mut self) {
        self.close_all();
    }
}

impl SqliteManager {
    pub fn new(sqlite_dir: Option<PathBuf>, protected_paths: Vec<PathBuf>) -> Self {
        Self {
            sqlite_dir,
            protected_paths,
            fs_op_lock: Mutex::new(()),
            state: Mutex::new(SqliteManagerState::new()),
            active_workers: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            launched_jobs: AtomicUsize::new(0),
            #[cfg(test)]
            test_hook: Mutex::new(None),
        }
    }

    pub const fn compiled_in() -> bool {
        cfg!(feature = "sqlite")
    }

    pub fn has_sqlite_dir(&self) -> bool {
        self.sqlite_dir.is_some()
    }

    pub fn active_worker_count(&self) -> usize {
        self.active_workers.load(Ordering::SeqCst)
    }

    /// List open, ready SQLite handle IDs in ascending order.
    pub fn list_handles(&self) -> Vec<i64> {
        let state = self.state.lock();
        state
            .connections
            .iter()
            .filter_map(|(&h, e)| (e.ready && !e.closing).then_some(h))
            .collect()
    }

    /// Return the `sqlite_info(handle)` / `sqlite_status(handle)` map.
    pub fn info(&self, handle: i64) -> Result<Var, Error> {
        let state = self.state.lock();
        let entry = state
            .connections
            .get(&handle)
            .filter(|e| e.ready && !e.closing)
            .ok_or_else(|| Error::from(E_INVARG))?;

        let cursors = state
            .cursors
            .values()
            .filter(|c| c.handle == handle && c.generation == entry.generation)
            .count() as i64;

        let pairs = vec![
            (v_str("path"), v_str(&entry.display_path)),
            (
                v_str("mode"),
                v_str(if entry.readonly { "ro" } else { "rw" }),
            ),
            (
                v_str("parse_types"),
                v_int(i64::from((entry.options & SQLITE_PARSE_TYPES) != 0)),
            ),
            (
                v_str("parse_objects"),
                v_int(i64::from((entry.options & SQLITE_PARSE_OBJECTS) != 0)),
            ),
            (
                v_str("sanitize_strings"),
                v_int(i64::from((entry.options & SQLITE_SANITIZE_STRINGS) != 0)),
            ),
            (v_str("locks"), v_int(entry.locks as i64)),
            (v_str("cursors"), v_int(cursors)),
            (v_str("changes"), v_int(entry.changes)),
            (v_str("total_changes"), v_int(entry.total_changes)),
            (v_str("last_insert_rowid"), v_int(entry.last_insert_rowid)),
        ];
        Ok(v_map(&pairs))
    }

    /// Return `last_insert_rowid` cached for `handle`.
    pub fn last_insert_row_id(&self, handle: i64) -> Result<i64, Error> {
        let state = self.state.lock();
        let entry = state
            .connections
            .get(&handle)
            .filter(|e| e.ready && !e.closing)
            .ok_or_else(|| Error::from(E_INVARG))?;
        Ok(entry.last_insert_rowid)
    }

    /// Return column names of a prepared cursor.
    pub fn column_names(&self, cursor_id: i64) -> Result<Var, Error> {
        let state = self.state.lock();
        let cursor = state
            .cursors
            .get(&cursor_id)
            .filter(|c| c.prepared)
            .ok_or_else(|| err_with_value(E_INVARG, "Invalid cursor", v_int(cursor_id)))?;
        let names: Vec<Var> = cursor.columns.iter().map(|s| v_str(s)).collect();
        Ok(v_list(&names))
    }

    /// Pre-commit read-only checks (pure in-memory, zero syscalls).
    pub fn validate_open_pre_commit(&self, path: &str, max_handles: usize) -> Result<(), Error> {
        if !Self::compiled_in() {
            return Err(E_PERM.msg("SQLite support is not compiled in"));
        }
        if !is_memory_or_temp(path) {
            let _ = normalize_lexical_rel_path(path)?;
            if self.sqlite_dir.is_none() {
                return Err(E_PERM.msg("No SQLite directory configured"));
            }
        }
        let state = self.state.lock();
        if state.connections.len() >= max_handles {
            return Err(E_QUOTA.msg("Too many database connections open."));
        }
        Ok(())
    }

    pub fn validate_handle_ready(&self, handle: i64) -> bool {
        let state = self.state.lock();
        state
            .connections
            .get(&handle)
            .is_some_and(|e| e.ready && !e.closing)
    }

    pub fn validate_close_pre_commit(&self, handle: i64) -> Result<(), Error> {
        let state = self.state.lock();
        let entry = state
            .connections
            .get(&handle)
            .filter(|e| e.ready && !e.closing)
            .ok_or_else(|| err_with_value(E_INVARG, "Invalid database handle", v_int(handle)))?;
        if entry.locks > 0 {
            return Err(E_PERM.msg(
                "Handle can't be closed until all worker threads are finished and its cursors are finalized",
            ));
        }
        Ok(())
    }

    pub fn validate_prepare_pre_commit(
        &self,
        handle: i64,
        max_cursors: usize,
    ) -> Result<(), Error> {
        let state = self.state.lock();
        if !state
            .connections
            .get(&handle)
            .is_some_and(|e| e.ready && !e.closing)
        {
            return Err(err_with_value(
                E_INVARG,
                "Invalid database handle",
                v_int(handle),
            ));
        }
        if state.cursors.len() >= max_cursors {
            return Err(E_QUOTA.msg("Too many SQLite cursors open"));
        }
        Ok(())
    }

    pub fn validate_cursor_idle_pre_commit(&self, cursor_id: i64) -> Result<(), Error> {
        let state = self.state.lock();
        let cursor = state
            .cursors
            .get(&cursor_id)
            .ok_or_else(|| err_with_value(E_INVARG, "Invalid cursor", v_int(cursor_id)))?;
        if cursor.busy || !cursor.prepared {
            return Err(E_PERM.msg("Cursor is in use by another task"));
        }
        Ok(())
    }

    pub fn validate_delete_pre_commit(&self, path: &str) -> Result<(), Error> {
        if !Self::compiled_in() {
            return Err(E_PERM.msg("SQLite support is not compiled in"));
        }
        if path.is_empty() || path == ":memory:" {
            return Err(err_with_value(E_INVARG, "Invalid pathname", v_str(path)));
        }
        if normalize_lexical_rel_path(path).is_err() {
            return Err(err_with_value(E_INVARG, "Invalid pathname", v_str(path)));
        }
        if self.sqlite_dir.is_none() {
            return Err(E_PERM.msg("No SQLite directory configured"));
        }
        Ok(())
    }

    /// Force-close every open handle and interrupt any running queries. Called on scheduler stop
    /// and `Drop`.
    pub fn close_all(&self) {
        let entries: Vec<SqliteConnEntry> = {
            let mut state = self.state.lock();
            state.cursors.clear();
            state.next_cursor = 1;
            let keys: Vec<i64> = state.connections.keys().copied().collect();
            let mut removed = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(mut entry) = state.connections.remove(&key) {
                    entry.closing = true;
                    removed.push(entry);
                }
            }
            state.next_handle = 1;
            removed
        };
        for entry in entries {
            #[cfg(feature = "sqlite")]
            if let Some(ih) = entry.interrupt_handle {
                ih.interrupt();
            }
            drop(entry.cmd_tx);
        }
    }

    /// Post-commit admission called from `Scheduler::handle_task_suspend()` under the scheduler
    /// lifecycle lock. Strictly pure in-memory: performs zero filesystem or SQLite syscalls.
    pub fn admit(&self, op: SqliteTaskOp) -> AdmittedSqliteOp {
        let mut state = self.state.lock();
        match op {
            SqliteTaskOp::Open {
                path,
                options,
                mode,
                max_handles,
            } => {
                if !Self::compiled_in() {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_PERM.msg("SQLite support is not compiled in")
                    ));
                }
                let display_path = if is_memory_or_temp(&path) {
                    path.clone()
                } else {
                    let normalized = match normalize_lexical_rel_path(&path) {
                        Ok(p) => p,
                        Err(e) => return AdmittedSqliteOp::Immediate(Err(e)),
                    };
                    if self.sqlite_dir.is_none() {
                        return AdmittedSqliteOp::Immediate(Err(
                            E_PERM.msg("No SQLite directory configured")
                        ));
                    }
                    normalized.to_string_lossy().into_owned()
                };

                if state.connections.len() >= max_handles {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_QUOTA.msg("Too many database connections open.")
                    ));
                }

                let handle = state.allocate_handle_id();
                let generation = state.next_generation();
                let job_id = state.next_job_id();

                let entry = SqliteConnEntry {
                    generation,
                    display_path: display_path.clone(),
                    canonical_path: None,
                    file_id: None,
                    options,
                    readonly: mode == SqliteOpenMode::ReadOnly,
                    ready: false,
                    closing: false,
                    locks: 1,
                    active_ops: 1,
                    changes: 0,
                    total_changes: 0,
                    last_insert_rowid: 0,
                    cmd_tx: None,
                    #[cfg(feature = "sqlite")]
                    interrupt_handle: None,
                };
                state.connections.insert(handle, entry);

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Open {
                        handle,
                        generation,
                        raw_path: path,
                        display_path,
                        options,
                        mode,
                    },
                })
            }
            SqliteTaskOp::Close { handle } => {
                let Some(entry) = state.connections.get(&handle) else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid database handle",
                        v_int(handle),
                    )));
                };
                if !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid database handle",
                        v_int(handle),
                    )));
                }
                if entry.locks > 0 {
                    return AdmittedSqliteOp::Immediate(Err(E_PERM.msg(
                        "Handle can't be closed until all worker threads are finished and its cursors are finalized",
                    )));
                }
                let removed = state.remove_handle(handle);
                drop(state);
                // Dropping cmd_tx outside lock signals the idle worker thread to close and exit.
                drop(removed);
                AdmittedSqliteOp::Immediate(Ok(v_int(0)))
            }
            SqliteTaskOp::Query {
                handle,
                sql,
                include_headers,
                max_string_concat,
                max_list_value_bytes,
            } => {
                let Some(entry) = state.connections.get_mut(&handle) else {
                    // ToastStunt parity: sqlite_query returns E_INVARG as a value on bad handle.
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                };
                if !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                }
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                };
                let generation = entry.generation;
                let options = entry.options;
                entry.locks += 1;
                entry.active_ops += 1;
                let job_id = state.next_job_id();

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Command {
                        handle,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Query {
                            sql,
                            include_headers,
                            options,
                            max_string_concat,
                            max_list_value_bytes,
                        },
                    },
                })
            }
            SqliteTaskOp::Execute {
                handle,
                sql,
                params,
                max_string_concat,
                max_list_value_bytes,
            } => {
                let Some(entry) = state.connections.get_mut(&handle) else {
                    // ToastStunt parity: sqlite_execute returns E_INVARG as a value on bad handle.
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                };
                if !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                }
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedSqliteOp::Immediate(Ok(v_err(E_INVARG)));
                };
                let generation = entry.generation;
                let options = entry.options;
                entry.locks += 1;
                entry.active_ops += 1;
                let job_id = state.next_job_id();

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Command {
                        handle,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Execute {
                            sql,
                            params,
                            options,
                            max_string_concat,
                            max_list_value_bytes,
                        },
                    },
                })
            }
            SqliteTaskOp::Prepare {
                handle,
                sql,
                params,
                max_cursors,
            } => {
                if !state
                    .connections
                    .get(&handle)
                    .is_some_and(|e| e.ready && !e.closing && e.cmd_tx.is_some())
                {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid database handle",
                        v_int(handle),
                    )));
                }
                if state.cursors.len() >= max_cursors {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_QUOTA.msg("Too many SQLite cursors open")
                    ));
                }

                let cursor_id = state.allocate_cursor_id();
                let job_id = state.next_job_id();
                let entry = state.connections.get_mut(&handle).unwrap();
                let generation = entry.generation;
                let options = entry.options;
                let cmd_tx = entry.cmd_tx.clone().unwrap();
                // +1 for the cursor, +1 for this prepare op (matching ToastStunt's locks += 2)
                entry.locks += 2;
                entry.active_ops += 1;

                state.cursors.insert(
                    cursor_id,
                    SqliteCursorEntry {
                        handle,
                        generation,
                        options,
                        columns: Vec::new(),
                        prepared: false,
                        busy: true,
                    },
                );

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Command {
                        handle,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Prepare {
                            cursor_id,
                            sql,
                            params,
                        },
                    },
                })
            }
            SqliteTaskOp::NextRow {
                cursor,
                max_string_concat,
                max_list_value_bytes,
            } => {
                let Some(cur) = state.cursors.get(&cursor) else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid cursor",
                        v_int(cursor),
                    )));
                };
                if cur.busy || !cur.prepared {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_PERM.msg("Cursor is in use by another task")
                    ));
                }
                let handle = cur.handle;
                let generation = cur.generation;
                let options = cur.options;

                let Some(entry) = state.connections.get(&handle) else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid cursor",
                        v_int(cursor),
                    )));
                };
                if entry.generation != generation || !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid cursor",
                        v_int(cursor),
                    )));
                }
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid cursor",
                        v_int(cursor),
                    )));
                };

                state.cursors.get_mut(&cursor).unwrap().busy = true;
                let entry = state.connections.get_mut(&handle).unwrap();
                entry.locks += 1;
                entry.active_ops += 1;
                let job_id = state.next_job_id();

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Command {
                        handle,
                        generation,
                        cmd_tx,
                        request: ConnRequest::NextRow {
                            cursor_id: cursor,
                            options,
                            max_string_concat,
                            max_list_value_bytes,
                        },
                    },
                })
            }
            SqliteTaskOp::Finalize { cursor } => {
                let Some(cur) = state.cursors.get(&cursor) else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid cursor",
                        v_int(cursor),
                    )));
                };
                if cur.busy || !cur.prepared {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_PERM.msg("Cursor is in use by another task")
                    ));
                }
                let handle = cur.handle;
                let generation = cur.generation;
                state.remove_cursor(cursor);
                let cmd_tx = if let Some(entry) = state.connections.get_mut(&handle)
                    && entry.generation == generation
                {
                    entry.locks = entry.locks.saturating_sub(1);
                    entry.cmd_tx.clone()
                } else {
                    None
                };
                drop(state);
                if let Some(tx) = cmd_tx {
                    let _ = tx.send(ConnCommand::FinalizeCursor { cursor_id: cursor });
                }
                AdmittedSqliteOp::Immediate(Ok(v_int(0)))
            }
            SqliteTaskOp::Delete { path } => {
                if !Self::compiled_in() {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_PERM.msg("SQLite support is not compiled in")
                    ));
                }
                if path.is_empty()
                    || path == ":memory:"
                    || normalize_lexical_rel_path(&path).is_err()
                {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid pathname",
                        v_str(&path),
                    )));
                }
                if self.sqlite_dir.is_none() {
                    return AdmittedSqliteOp::Immediate(Err(
                        E_PERM.msg("No SQLite directory configured")
                    ));
                }
                let job_id = state.next_job_id();
                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Delete { raw_path: path },
                })
            }
            SqliteTaskOp::Limit {
                handle,
                category,
                new_value,
            } => {
                let Some(entry) = state.connections.get_mut(&handle) else {
                    return AdmittedSqliteOp::Immediate(Err(Error::from(E_INVARG)));
                };
                if !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Err(Error::from(E_INVARG)));
                }
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedSqliteOp::Immediate(Err(Error::from(E_INVARG)));
                };
                let generation = entry.generation;
                entry.locks += 1;
                entry.active_ops += 1;
                let job_id = state.next_job_id();

                AdmittedSqliteOp::Run(SqliteJob {
                    job_id,
                    cancelled: Arc::new(AtomicBool::new(false)),
                    kind: SqliteJobKind::Command {
                        handle,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Limit {
                            category,
                            new_value,
                        },
                    },
                })
            }
            SqliteTaskOp::Interrupt { handle } => {
                let Some(entry) = state.connections.get(&handle) else {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid database handle",
                        v_int(handle),
                    )));
                };
                if !entry.ready || entry.closing {
                    return AdmittedSqliteOp::Immediate(Err(err_with_value(
                        E_INVARG,
                        "Invalid database handle",
                        v_int(handle),
                    )));
                }
                #[cfg(feature = "sqlite")]
                let ih = entry.interrupt_handle.clone();
                drop(state);
                #[cfg(feature = "sqlite")]
                if let Some(ih) = ih {
                    ih.interrupt();
                }
                AdmittedSqliteOp::Immediate(Ok(v_int(0)))
            }
        }
    }

    /// Launch an admitted job outside the scheduler lifecycle lock.
    pub fn launch_job(self: &Arc<Self>, job: SqliteJob, callback: SqliteCompletionCallback) {
        let job_id = job.job_id;
        let cancelled = job.cancelled;
        let guard = CompletionGuard::new(job_id, callback);

        #[cfg(test)]
        {
            self.launched_jobs.fetch_add(1, Ordering::SeqCst);
            if let Some(outcome) = self
                .test_hook
                .lock()
                .as_ref()
                .and_then(|hook| hook(job_id, &job.kind))
            {
                match &job.kind {
                    SqliteJobKind::Open {
                        handle, generation, ..
                    } => {
                        let mut state = self.state.lock();
                        if state
                            .connections
                            .get(handle)
                            .is_some_and(|e| e.generation == *generation)
                        {
                            if matches!(&outcome, Ok(v) if v.as_integer() == Some(*handle)) {
                                if let Some(entry) = state.connections.get_mut(handle) {
                                    entry.ready = true;
                                    entry.locks = 0;
                                    entry.active_ops = 0;
                                }
                            } else {
                                state.remove_handle(*handle);
                            }
                        }
                    }
                    SqliteJobKind::Command {
                        handle,
                        generation,
                        request,
                        ..
                    } => {
                        let mut state = self.state.lock();
                        match request {
                            ConnRequest::Prepare { cursor_id, .. } => {
                                let ok =
                                    matches!(&outcome, Ok(v) if v.as_integer() == Some(*cursor_id));
                                if ok {
                                    if let Some(c) = state.cursors.get_mut(cursor_id) {
                                        c.prepared = true;
                                        c.busy = false;
                                    }
                                    if let Some(e) = state.connections.get_mut(handle)
                                        && e.generation == *generation
                                    {
                                        e.locks = e.locks.saturating_sub(1);
                                        e.active_ops = e.active_ops.saturating_sub(1);
                                    }
                                } else {
                                    state.remove_cursor(*cursor_id);
                                    if let Some(e) = state.connections.get_mut(handle)
                                        && e.generation == *generation
                                    {
                                        e.locks = e.locks.saturating_sub(2);
                                        e.active_ops = e.active_ops.saturating_sub(1);
                                    }
                                }
                            }
                            ConnRequest::NextRow { cursor_id, .. } => {
                                if let Some(c) = state.cursors.get_mut(cursor_id) {
                                    c.busy = false;
                                }
                                if let Some(e) = state.connections.get_mut(handle)
                                    && e.generation == *generation
                                {
                                    e.locks = e.locks.saturating_sub(1);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                            }
                            _ => {
                                if let Some(e) = state.connections.get_mut(handle)
                                    && e.generation == *generation
                                {
                                    e.locks = e.locks.saturating_sub(1);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                            }
                        }
                    }
                    SqliteJobKind::Delete { .. } => {}
                }
                guard.complete(outcome);
                return;
            }
        }

        match job.kind {
            SqliteJobKind::Open {
                handle,
                generation,
                raw_path,
                display_path,
                options,
                mode,
            } => {
                #[cfg(feature = "sqlite")]
                {
                    let mgr_weak = Arc::downgrade(self);
                    let active_workers = self.active_workers.clone();
                    let spawn_res = spawn_efficient("moor-sqlite-conn", move || {
                        active_workers.fetch_add(1, Ordering::SeqCst);
                        struct WorkerCountGuard(Arc<AtomicUsize>);
                        impl Drop for WorkerCountGuard {
                            fn drop(&mut self) {
                                self.0.fetch_sub(1, Ordering::SeqCst);
                            }
                        }
                        let _worker_guard = WorkerCountGuard(active_workers);
                        run_connection_thread(
                            mgr_weak,
                            handle,
                            generation,
                            raw_path,
                            display_path,
                            options,
                            mode,
                            cancelled,
                            guard,
                        );
                    });
                    if let Err(err) = spawn_res {
                        let mut state = self.state.lock();
                        if state
                            .connections
                            .get(&handle)
                            .is_some_and(|e| e.generation == generation)
                        {
                            state.remove_handle(handle);
                        }
                        drop(state);
                        tracing::error!(?err, "Failed to spawn SQLite worker thread");
                    }
                }
                #[cfg(not(feature = "sqlite"))]
                {
                    let _ = (raw_path, display_path, options, mode, cancelled);
                    let mut state = self.state.lock();
                    if state
                        .connections
                        .get(&handle)
                        .is_some_and(|e| e.generation == generation)
                    {
                        state.remove_handle(handle);
                    }
                    drop(state);
                    guard.complete(Err(E_PERM.msg("SQLite support is not compiled in")));
                }
            }
            SqliteJobKind::Command {
                handle,
                generation,
                cmd_tx,
                request,
            } => {
                let cleanup_info = match &request {
                    ConnRequest::Prepare { cursor_id, .. } => (Some(*cursor_id), true),
                    ConnRequest::NextRow { cursor_id, .. } => (Some(*cursor_id), false),
                    _ => (None, false),
                };
                if let Err(send_err) = cmd_tx.send(ConnCommand::Run {
                    request,
                    cancelled,
                    guard,
                }) {
                    let ConnCommand::Run { guard, .. } = send_err.0 else {
                        unreachable!();
                    };
                    // Worker thread exited (e.g. handle closed/shutdown).
                    let mut state = self.state.lock();
                    match cleanup_info {
                        (Some(cursor_id), true) => {
                            state.remove_cursor(cursor_id);
                            if let Some(e) = state.connections.get_mut(&handle)
                                && e.generation == generation
                            {
                                e.locks = e.locks.saturating_sub(2);
                                e.active_ops = e.active_ops.saturating_sub(1);
                            }
                        }
                        (Some(cursor_id), false) => {
                            if let Some(c) = state.cursors.get_mut(&cursor_id) {
                                c.busy = false;
                            }
                            if let Some(e) = state.connections.get_mut(&handle)
                                && e.generation == generation
                            {
                                e.locks = e.locks.saturating_sub(1);
                                e.active_ops = e.active_ops.saturating_sub(1);
                            }
                        }
                        (None, _) => {
                            if let Some(e) = state.connections.get_mut(&handle)
                                && e.generation == generation
                            {
                                e.locks = e.locks.saturating_sub(1);
                                e.active_ops = e.active_ops.saturating_sub(1);
                            }
                        }
                    }
                    drop(state);
                    guard.complete(Err(E_INVARG.msg("SQLite handle closed")));
                }
            }
            SqliteJobKind::Delete { raw_path } => {
                #[cfg(feature = "sqlite")]
                {
                    let mgr_weak = Arc::downgrade(self);
                    let spawn_res = spawn_efficient("moor-sqlite-delete", move || {
                        run_delete_worker(mgr_weak, job_id, raw_path, cancelled, guard);
                    });
                    if let Err(err) = spawn_res {
                        tracing::error!(?err, "Failed to spawn SQLite delete thread");
                    }
                }
                #[cfg(not(feature = "sqlite"))]
                {
                    let _ = (raw_path, cancelled);
                    guard.complete(Err(E_PERM.msg("SQLite support is not compiled in")));
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_hook(&self, hook: Option<TestSqliteLaunchHook>) {
        *self.test_hook.lock() = hook;
    }

    #[cfg(test)]
    pub(crate) fn launched_job_count(&self) -> usize {
        self.launched_jobs.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn insert_test_handle(
        &self,
        handle: i64,
        cmd_tx: flume::Sender<ConnCommand>,
    ) -> u64 {
        let mut state = self.state.lock();
        let generation = state.next_generation();
        state.connections.insert(
            handle,
            SqliteConnEntry {
                generation,
                display_path: ":memory:".to_string(),
                canonical_path: None,
                file_id: None,
                options: DEFAULT_SQLITE_OPTIONS,
                readonly: false,
                ready: true,
                closing: false,
                locks: 0,
                active_ops: 0,
                changes: 0,
                total_changes: 0,
                last_insert_rowid: 0,
                cmd_tx: Some(cmd_tx),
                #[cfg(feature = "sqlite")]
                interrupt_handle: None,
            },
        );
        if state.next_handle <= handle {
            state.next_handle = handle + 1;
        }
        generation
    }
}

/**** Path sandboxing & own-database protection ****/

pub fn is_memory_or_temp(path: &str) -> bool {
    path == ":memory:" || path.is_empty()
}

/// Pure lexical normalization of a relative path inside `sqlite_dir`.
/// Rejects NUL bytes, absolute paths, Windows prefixes, `..` escaping root, and empty/`.` paths.
pub fn normalize_lexical_rel_path(raw: &str) -> Result<PathBuf, Error> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(E_INVARG.msg("Invalid database name"));
    }
    let mut out = PathBuf::new();
    for comp in Path::new(raw).components() {
        match comp {
            Component::Prefix(_) | Component::RootDir => {
                return Err(E_INVARG.msg("Absolute paths are not permitted"));
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return Err(E_INVARG.msg("Path escapes SQLite directory"));
                }
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(E_INVARG.msg("Invalid database name"));
    }
    Ok(out)
}

#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
struct ResolvedPath {
    /// Exact canonical target path: `canonicalize(target)` if existing, or
    /// `canonical_parent.join(leaf)` for a not-yet-created `"rwc"` file.
    canonical_path: PathBuf,
    /// Unix `(dev, ino)` if the file already exists on disk.
    file_id: Option<FileId>,
    /// True if the target currently exists on disk.
    exists: bool,
}

fn append_suffix(base: &Path, suffix: &str) -> PathBuf {
    if suffix.is_empty() {
        return base.to_path_buf();
    }
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// Best-effort canonicalization that works even if the leaf does not yet exist by canonicalizing
/// the deepest existing ancestor and re-appending remaining components.
fn canonicalize_best_effort(path: &Path) -> PathBuf {
    if let Ok(c) = fs::canonicalize(path) {
        return c;
    }
    let mut tail = Vec::new();
    let mut cur = path;
    while let Some(name) = cur.file_name() {
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break;
        };
        if parent.as_os_str().is_empty() {
            break;
        }
        if let Ok(mut c) = fs::canonicalize(parent) {
            for seg in tail.into_iter().rev() {
                c.push(seg);
            }
            return c;
        }
        cur = parent;
    }
    path.to_path_buf()
}

/// Returns true if `candidate` refers to any server-owned storage path (a protected directory or
/// anything inside it, a protected file, or any of its SQLite/MDBX/checkpoint sidecars).
pub fn is_own_file(candidate: &Path, protected_paths: &[PathBuf]) -> bool {
    // A dangling symlink could point to an uncreated sidecar (e.g., world.db-wal).
    if let Ok(meta) = fs::symlink_metadata(candidate)
        && meta.file_type().is_symlink()
        && fs::metadata(candidate).is_err()
    {
        return true;
    }

    let cand_canon = canonicalize_best_effort(candidate);
    let cand_fid = file_id_of(candidate);

    for protected in protected_paths {
        let prot_canon = canonicalize_best_effort(protected);

        // Protect directories (such as Fjall world.db, tasks.db, events.db, connections.db) and
        // everything nested inside them.
        if (protected.is_dir() || prot_canon.is_dir())
            && (cand_canon == prot_canon || cand_canon.starts_with(&prot_canon))
        {
            return true;
        }

        // Protect the file itself and all SQLite / MDBX / checkpoint sidecars.
        for suffix in OWN_DB_SIDECAR_SUFFIXES {
            let side = append_suffix(&prot_canon, suffix);
            if cand_canon == side {
                return true;
            }
            if let Some(cf) = cand_fid
                && let Some(sf) = file_id_of(&side)
                && cf == sf
            {
                return true;
            }
        }

        // Protect ToastStunt-style generation checkpoint files `<name>.#<n>#`.
        let gen_prefix = append_suffix(&prot_canon, ".#");
        if let (Some(c_str), Some(p_str)) = (cand_canon.to_str(), gen_prefix.to_str())
            && c_str.len() > p_str.len()
            && c_str.starts_with(p_str)
            && c_str.ends_with('#')
        {
            return true;
        }
    }

    false
}

/// Resolve `raw_path` inside `sqlite_dir`, enforcing lexical containment, symlink containment,
/// dangling-symlink rejection, and own-database protection.
///
/// Must ONLY be called outside `Scheduler::lifecycle` and `SqliteManager::state`.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
fn resolve_sandbox_path(
    sqlite_dir: &Path,
    raw_path: &str,
    protected_paths: &[PathBuf],
    create_root: bool,
    for_delete: bool,
) -> Result<ResolvedPath, Error> {
    let rel = normalize_lexical_rel_path(raw_path).map_err(|e| {
        if for_delete {
            err_with_value(E_INVARG, "Invalid pathname", v_str(raw_path))
        } else {
            e
        }
    })?;

    if create_root && !sqlite_dir.exists() {
        fs::create_dir_all(sqlite_dir)
            .map_err(|e| E_NONE.msg(format!("unable to create SQLite directory: {e}")))?;
    }

    let canonical_root = match fs::canonicalize(sqlite_dir) {
        Ok(r) => r,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(if for_delete {
                E_FILE.with_msg(|| format!("{raw_path}: {e}"))
            } else {
                E_NONE.msg("unable to open database file")
            });
        }
        Err(e) => {
            return Err(if for_delete {
                E_FILE.with_msg(|| format!("{raw_path}: {e}"))
            } else {
                E_NONE.msg(format!("unable to open database file: {e}"))
            });
        }
    };

    let leaf = rel
        .file_name()
        .ok_or_else(|| E_INVARG.msg("Invalid database name"))?;
    let parent_rel = rel.parent().unwrap_or_else(|| Path::new(""));

    // Walk intermediate parent components to reject dangling symlinks before canonicalizing.
    let mut probe = canonical_root.clone();
    for comp in parent_rel.components() {
        probe.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&probe)
            && meta.file_type().is_symlink()
            && fs::metadata(&probe).is_err()
        {
            return Err(err_with_value(
                E_PERM,
                "That is the server's own database",
                v_str(raw_path),
            ));
        }
    }

    let canonical_parent = match fs::canonicalize(&probe) {
        Ok(p) => p,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(if for_delete {
                E_FILE.with_msg(|| format!("{raw_path}: {e}"))
            } else {
                E_NONE.msg("unable to open database file")
            });
        }
        Err(e) => {
            return Err(if for_delete {
                E_FILE.with_msg(|| format!("{raw_path}: {e}"))
            } else {
                E_NONE.msg(format!("unable to open database file: {e}"))
            });
        }
    };

    if is_own_file(&canonical_parent, protected_paths) {
        return Err(err_with_value(
            E_PERM,
            "That is the server's own database",
            v_str(raw_path),
        ));
    }
    if !canonical_parent.starts_with(&canonical_root) {
        return Err(err_with_value(
            E_PERM,
            "Path escapes SQLite directory",
            v_str(raw_path),
        ));
    }

    let candidate = canonical_parent.join(leaf);
    match fs::symlink_metadata(&candidate) {
        Ok(meta) if meta.file_type().is_symlink() => {
            // Check dangling symlink first.
            if fs::metadata(&candidate).is_err() {
                return Err(err_with_value(
                    E_PERM,
                    "That is the server's own database",
                    v_str(raw_path),
                ));
            }
            let target = fs::canonicalize(&candidate).map_err(|e| {
                if for_delete {
                    E_FILE.with_msg(|| format!("{raw_path}: {e}"))
                } else {
                    E_NONE.msg(format!("unable to open database file: {e}"))
                }
            })?;
            if is_own_file(&target, protected_paths) {
                return Err(err_with_value(
                    E_PERM,
                    "That is the server's own database",
                    v_str(raw_path),
                ));
            }
            if !target.starts_with(&canonical_root) {
                return Err(err_with_value(
                    E_PERM,
                    "Path escapes SQLite directory",
                    v_str(raw_path),
                ));
            }
            let fid = file_id_of(&target);
            Ok(ResolvedPath {
                canonical_path: target,
                file_id: fid,
                exists: true,
            })
        }
        Ok(meta) => {
            if is_own_file(&candidate, protected_paths) {
                return Err(err_with_value(
                    E_PERM,
                    "That is the server's own database",
                    v_str(raw_path),
                ));
            }
            let fid = file_id_of_meta(&meta);
            Ok(ResolvedPath {
                canonical_path: candidate,
                file_id: fid,
                exists: true,
            })
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Not yet created: exact canonical key is `canonical_parent.join(leaf)`.
            if is_own_file(&candidate, protected_paths) {
                return Err(err_with_value(
                    E_PERM,
                    "That is the server's own database",
                    v_str(raw_path),
                ));
            }
            Ok(ResolvedPath {
                canonical_path: candidate,
                file_id: None,
                exists: false,
            })
        }
        Err(e) => Err(if for_delete {
            E_FILE.with_msg(|| format!("{raw_path}: {e}"))
        } else {
            E_NONE.msg(format!("unable to open database file: {e}"))
        }),
    }
}

/**** Parameter & Limit Category Validation ****/

/// Resolve a `sqlite_limit()` category argument (string name or integer `0..=11`).
pub fn resolve_limit_category(arg: &Var) -> Result<i32, Error> {
    match arg.variant() {
        Variant::Str(s) => {
            let name = s.as_str();
            if name.contains('\0') {
                return Err(Error::from(E_INVARG));
            }
            for &(cat_name, val) in LIMIT_CATEGORIES {
                if name == cat_name {
                    return Ok(val);
                }
            }
            Err(Error::from(E_INVARG))
        }
        Variant::Int(n) => {
            let Ok(cat) = i32::try_from(n) else {
                return Err(Error::from(E_INVARG));
            };
            if (0..LIMIT_CATEGORIES.len() as i32).contains(&cat) {
                Ok(cat)
            } else {
                Err(Error::from(E_INVARG))
            }
        }
        _ => Err(Error::from(E_INVARG)),
    }
}

/// Check whether a single MOO value can be bound to a SQLite statement parameter.
pub fn check_bindable(v: &Var) -> Result<(), Error> {
    match v.variant() {
        Variant::Int(_) | Variant::Str(_) | Variant::Binary(_) | Variant::Bool(_) => Ok(()),
        Variant::Float(f) => {
            if f.is_finite() {
                Ok(())
            } else {
                Err(E_INVARG.msg("Parameter is not a finite number"))
            }
        }
        Variant::Obj(o) => {
            if o.is_oid() {
                Ok(())
            } else {
                Err(E_TYPE.msg("Unsupported parameter type"))
            }
        }
        Variant::Err(e) if e.err_type() == E_NONE => Ok(()),
        _ => Err(E_TYPE.msg("Unsupported parameter type")),
    }
}

/// Validate `params` for `sqlite_execute` / `sqlite_prepare` before committing the transaction.
pub fn check_params(params: &Var) -> Result<(), Error> {
    match params.variant() {
        Variant::List(list) => {
            for item in list.iter() {
                check_bindable(&item)?;
            }
            Ok(())
        }
        Variant::Map(map) => {
            for (k, v) in map.iter() {
                let Some(name) = k.as_string() else {
                    return Err(E_INVARG.msg("Parameter names must be strings"));
                };
                if name.contains('\0') {
                    return Err(E_INVARG.msg("Parameter names must be strings"));
                }
                check_bindable(&v)?;
            }
            Ok(())
        }
        _ => Err(E_TYPE.msg("Parameters must be a list or a map")),
    }
}

/**** Text Parsing Helpers (for `sqlite_query` & `SQLITE_PARSE_OBJECTS`) ****/

/// Parse an integer matching ToastStunt's `parse_number(s, &n, 0)` (optional leading ASCII spaces,
/// optional `+`/`-`, base-10 digits, optional trailing spaces).
pub fn parse_moo_int_str(s: &str) -> Option<i64> {
    let trimmed = s.trim_matches(' ');
    if trimmed.is_empty() {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let start = if matches!(bytes[0], b'+' | b'-') {
        if bytes.len() == 1 {
            return None;
        }
        1
    } else {
        0
    };
    if !bytes[start..].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    trimmed.parse::<i64>().ok()
}

/// Parse a finite float matching ToastStunt's `parse_float` (rejects `Inf`, `-Inf`, `NaN`).
pub fn parse_moo_float_str(s: &str) -> Option<f64> {
    let trimmed = s.trim_matches(' ');
    if trimmed.is_empty() {
        return None;
    }
    let d = trimmed.parse::<f64>().ok()?;
    d.is_finite().then_some(d)
}

fn sanitize_newlines(s: &str, sanitize: bool) -> Var {
    if sanitize && s.contains('\n') {
        v_string(s.replace('\n', "\t"))
    } else {
        v_str(s)
    }
}

/// Convert raw text bytes returned through SQLite's text interface (`sqlite_query`) into a MOO
/// value, respecting `SQLITE_PARSE_TYPES`, `SQLITE_PARSE_OBJECTS`, `SQLITE_SANITIZE_STRINGS`,
/// `max_string_concat`, non-finite float safety, and lossless `TYPE_BINARY` fallback for invalid
/// UTF-8.
pub fn text_bytes_to_moo_value(bytes: &[u8], options: u8, max_string_concat: usize) -> Option<Var> {
    if bytes.len() > max_string_concat {
        return None;
    }
    let Ok(s) = std::str::from_utf8(bytes) else {
        return Some(v_binary(bytes.to_vec()));
    };
    let parse_types = (options & SQLITE_PARSE_TYPES) != 0;
    let parse_objects = (options & SQLITE_PARSE_OBJECTS) != 0;
    let sanitize = (options & SQLITE_SANITIZE_STRINGS) != 0;

    if !parse_types {
        return Some(sanitize_newlines(s, sanitize));
    }

    if parse_objects
        && let Some(rest) = s.strip_prefix('#')
        && let Some(n) = parse_moo_int_str(rest)
        && let Ok(oid) = i32::try_from(n)
    {
        return Some(v_obj(Obj::mk_id(oid)));
    }
    if let Some(n) = parse_moo_int_str(s) {
        return Some(v_int(n));
    }
    if let Some(d) = parse_moo_float_str(s) {
        return Some(v_float(d));
    }
    Some(sanitize_newlines(s, sanitize))
}

/**** Worker Thread & SQLite Driver Implementation (feature = "sqlite") ****/

#[cfg(feature = "sqlite")]
struct OwnedStmt(*mut ffi::sqlite3_stmt);

#[cfg(feature = "sqlite")]
impl Drop for OwnedStmt {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                ffi::sqlite3_finalize(self.0);
            }
            self.0 = std::ptr::null_mut();
        }
    }
}

/// RAII guard installing a per-job `progress_handler` that polls `cancelled` and clearing it
/// automatically on drop.
#[cfg(feature = "sqlite")]
struct ProgressGuard<'a> {
    conn: &'a mut Connection,
}

#[cfg(feature = "sqlite")]
impl<'a> ProgressGuard<'a> {
    fn new(conn: &'a mut Connection, cancelled: Arc<AtomicBool>) -> Self {
        let _ = conn.progress_handler(
            PROGRESS_HANDLER_OPS,
            Some(move || cancelled.load(Ordering::Relaxed)),
        );
        Self { conn }
    }
}

#[cfg(feature = "sqlite")]
impl Drop for ProgressGuard<'_> {
    fn drop(&mut self) {
        let _ = self.conn.progress_handler::<fn() -> bool>(0, None);
    }
}

#[cfg(feature = "sqlite")]
type CompiledRegexpCache = HashMap<String, Result<Arc<onig::Regex>, String>>;

#[cfg(feature = "sqlite")]
static SQLITE_REGEXP_CACHE: LazyLock<Mutex<CompiledRegexpCache>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(feature = "sqlite")]
fn compile_sqlite_regexp(pattern: &str) -> Result<Arc<onig::Regex>, String> {
    let mut cache = SQLITE_REGEXP_CACHE.lock();
    if let Some(cached) = cache.get(pattern) {
        return cached.clone();
    }
    if cache.len() >= MAX_REGEXP_CACHE_ENTRIES {
        cache.clear();
    }
    let compiled = onig::Regex::with_options(
        pattern,
        onig::RegexOptions::REGEX_OPTION_NONE,
        onig::Syntax::perl(),
    )
    .map(Arc::new)
    .map_err(|e| e.description().to_string());
    cache.insert(pattern.to_string(), compiled.clone());
    compiled
}

#[cfg(feature = "sqlite")]
fn register_regexp_function(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "REGEXP",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let pattern = ctx.get::<Option<String>>(0)?.ok_or_else(|| {
                rusqlite::Error::UserFunctionError(
                    "SQLite REGEXP called with invalid pattern.".into(),
                )
            })?;
            let subject = ctx.get::<Option<String>>(1)?.ok_or_else(|| {
                rusqlite::Error::UserFunctionError(
                    "SQLite REGEXP called with invalid string.".into(),
                )
            })?;
            let regex = compile_sqlite_regexp(&pattern)
                .map_err(|msg| rusqlite::Error::UserFunctionError(msg.into()))?;
            let mut region = onig::Region::new();
            match regex.search_with_param(
                &subject,
                0,
                subject.len(),
                onig::SearchOptions::SEARCH_OPTION_NONE,
                Some(&mut region),
                onig::MatchParam::default(),
            ) {
                Ok(matched) => Ok(i64::from(matched.is_some())),
                Err(err) => Err(rusqlite::Error::UserFunctionError(
                    err.description().to_string().into(),
                )),
            }
        },
    )
}

/// Authorizer denying `ATTACH` (both literal non-empty AND non-literal/NULL expressions which
/// `rusqlite` maps to `AuthAction::Unknown { code: SQLITE_ATTACH, .. }`), `DETACH`, and
/// `VACUUM INTO`, while allowing plain `VACUUM` (`Attach { filename: "" }`).
#[cfg(feature = "sqlite")]
fn install_authorizer(conn: &mut Connection) -> rusqlite::Result<()> {
    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Attach { filename: "" } => Authorization::Allow,
        AuthAction::Attach { .. } | AuthAction::Detach { .. } => Authorization::Deny,
        AuthAction::Unknown { code, .. }
            if code == ffi::SQLITE_ATTACH || code == ffi::SQLITE_DETACH =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }))
}

#[cfg(feature = "sqlite")]
fn sqlite_limit_enum(category: i32) -> Option<Limit> {
    match category {
        0 => Some(Limit::SQLITE_LIMIT_LENGTH),
        1 => Some(Limit::SQLITE_LIMIT_SQL_LENGTH),
        2 => Some(Limit::SQLITE_LIMIT_COLUMN),
        3 => Some(Limit::SQLITE_LIMIT_EXPR_DEPTH),
        4 => Some(Limit::SQLITE_LIMIT_COMPOUND_SELECT),
        5 => Some(Limit::SQLITE_LIMIT_VDBE_OP),
        6 => Some(Limit::SQLITE_LIMIT_FUNCTION_ARG),
        7 => Some(Limit::SQLITE_LIMIT_ATTACHED),
        8 => Some(Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH),
        9 => Some(Limit::SQLITE_LIMIT_VARIABLE_NUMBER),
        10 => Some(Limit::SQLITE_LIMIT_TRIGGER_DEPTH),
        11 => Some(Limit::SQLITE_LIMIT_WORKER_THREADS),
        _ => None,
    }
}

#[cfg(feature = "sqlite")]
fn sqlite_errmsg(db: *mut ffi::sqlite3) -> String {
    unsafe {
        let ptr = ffi::sqlite3_errmsg(db);
        if ptr.is_null() {
            "SQLite error".to_string()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

#[cfg(feature = "sqlite")]
fn sqlite_errstr(rc: c_int) -> String {
    unsafe {
        let ptr = ffi::sqlite3_errstr(rc);
        if ptr.is_null() {
            format!("SQLite error {rc}")
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

#[cfg(feature = "sqlite")]
unsafe fn bind_value(stmt: *mut ffi::sqlite3_stmt, idx: c_int, v: &Var) -> c_int {
    unsafe {
        match v.variant() {
            Variant::Int(n) => ffi::sqlite3_bind_int64(stmt, idx, n),
            Variant::Float(f) => ffi::sqlite3_bind_double(stmt, idx, f),
            Variant::Str(s) => {
                let bytes = s.as_str().as_bytes();
                let ptr = if bytes.is_empty() {
                    c"".as_ptr()
                } else {
                    bytes.as_ptr().cast::<c_char>()
                };
                ffi::sqlite3_bind_text64(
                    stmt,
                    idx,
                    ptr,
                    bytes.len() as u64,
                    ffi::SQLITE_TRANSIENT(),
                    ffi::SQLITE_UTF8 as u8,
                )
            }
            Variant::Binary(b) => {
                let bytes = b.as_bytes();
                if bytes.is_empty() {
                    ffi::sqlite3_bind_zeroblob(stmt, idx, 0)
                } else {
                    ffi::sqlite3_bind_blob64(
                        stmt,
                        idx,
                        bytes.as_ptr().cast::<c_void>(),
                        bytes.len() as u64,
                        ffi::SQLITE_TRANSIENT(),
                    )
                }
            }
            Variant::Obj(o) => {
                let s = format!("#{}", o.id().0);
                ffi::sqlite3_bind_text64(
                    stmt,
                    idx,
                    s.as_ptr().cast::<c_char>(),
                    s.len() as u64,
                    ffi::SQLITE_TRANSIENT(),
                    ffi::SQLITE_UTF8 as u8,
                )
            }
            Variant::Bool(b) => ffi::sqlite3_bind_int64(stmt, idx, i64::from(b)),
            _ => ffi::sqlite3_bind_null(stmt, idx),
        }
    }
}

#[cfg(feature = "sqlite")]
unsafe fn bind_params(stmt: *mut ffi::sqlite3_stmt, params: &Var) -> Result<(), String> {
    unsafe {
        match params.variant() {
            Variant::List(list) => {
                for (i, item) in list.iter().enumerate() {
                    let rc = bind_value(stmt, (i + 1) as c_int, &item);
                    if rc != ffi::SQLITE_OK {
                        return Err(if rc == ffi::SQLITE_RANGE {
                            "Too many parameters".to_string()
                        } else {
                            sqlite_errstr(rc)
                        });
                    }
                }
                Ok(())
            }
            Variant::Map(map) => {
                for (k, v) in map.iter() {
                    let Some(name) = k.as_string() else {
                        return Err("Parameter names must be strings".to_string());
                    };
                    let mut idx = 0;
                    if name.starts_with(':') || name.starts_with('@') || name.starts_with('$') {
                        if let Ok(c_name) = std::ffi::CString::new(name) {
                            idx = ffi::sqlite3_bind_parameter_index(stmt, c_name.as_ptr());
                        }
                    } else {
                        for prefix in [':', '@', '$'] {
                            let prefixed = format!("{prefix}{name}");
                            if let Ok(c_name) = std::ffi::CString::new(prefixed) {
                                idx = ffi::sqlite3_bind_parameter_index(stmt, c_name.as_ptr());
                                if idx != 0 {
                                    break;
                                }
                            }
                        }
                    }
                    if idx == 0 {
                        return Err(format!("No such parameter: {name}"));
                    }
                    let rc = bind_value(stmt, idx, &v);
                    if rc != ffi::SQLITE_OK {
                        return Err(sqlite_errstr(rc));
                    }
                }
                Ok(())
            }
            _ => Err("Parameters must be a list or a map".to_string()),
        }
    }
}

#[cfg(feature = "sqlite")]
unsafe fn column_text_bytes<'a>(stmt: *mut ffi::sqlite3_stmt, col: c_int) -> &'a [u8] {
    unsafe {
        let ptr = ffi::sqlite3_column_text(stmt, col);
        let len = ffi::sqlite3_column_bytes(stmt, col).max(0) as usize;
        if ptr.is_null() || len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(ptr, len)
        }
    }
}

#[cfg(feature = "sqlite")]
unsafe fn column_blob_bytes<'a>(stmt: *mut ffi::sqlite3_stmt, col: c_int) -> &'a [u8] {
    unsafe {
        let ptr = ffi::sqlite3_column_blob(stmt, col);
        let len = ffi::sqlite3_column_bytes(stmt, col).max(0) as usize;
        if ptr.is_null() || len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(ptr.cast::<u8>(), len)
        }
    }
}

/// Convert column `col` of the current row using SQLite's native column type (for
/// `sqlite_execute` and `sqlite_next_row`). Returns `None` if a string/blob exceeds
/// `max_string_concat`.
#[cfg(feature = "sqlite")]
unsafe fn column_value(
    stmt: *mut ffi::sqlite3_stmt,
    col: c_int,
    options: u8,
    max_string_concat: usize,
) -> Option<Var> {
    unsafe {
        let col_type = ffi::sqlite3_column_type(stmt, col);
        if col_type == ffi::SQLITE_NULL {
            return Some(v_err(E_NONE));
        }
        let parse_types = (options & SQLITE_PARSE_TYPES) != 0;
        let parse_objects = (options & SQLITE_PARSE_OBJECTS) != 0;
        let sanitize = (options & SQLITE_SANITIZE_STRINGS) != 0;

        if !parse_types || col_type == ffi::SQLITE_TEXT {
            let bytes = column_text_bytes(stmt, col);
            if bytes.len() > max_string_concat {
                return None;
            }
            if parse_types
                && parse_objects
                && bytes.len() > 1
                && bytes[0] == b'#'
                && let Ok(rest) = std::str::from_utf8(&bytes[1..])
                && let Some(n) = parse_moo_int_str(rest)
                && let Ok(oid) = i32::try_from(n)
            {
                return Some(v_obj(Obj::mk_id(oid)));
            }
            return match std::str::from_utf8(bytes) {
                Ok(s) => Some(sanitize_newlines(s, sanitize)),
                Err(_) => Some(v_binary(bytes.to_vec())),
            };
        }

        match col_type {
            ffi::SQLITE_INTEGER => Some(v_int(ffi::sqlite3_column_int64(stmt, col))),
            ffi::SQLITE_FLOAT => {
                let d = ffi::sqlite3_column_double(stmt, col);
                if d.is_finite() {
                    Some(v_float(d))
                } else if d.is_nan() {
                    Some(v_str("NaN"))
                } else if d.is_sign_positive() {
                    Some(v_str("Inf"))
                } else {
                    Some(v_str("-Inf"))
                }
            }
            _ => {
                // SQLITE_BLOB
                let bytes = column_blob_bytes(stmt, col);
                if bytes.len() > max_string_concat {
                    return None;
                }
                Some(v_binary(bytes.to_vec()))
            }
        }
    }
}

#[cfg(feature = "sqlite")]
unsafe fn row_value(
    stmt: *mut ffi::sqlite3_stmt,
    options: u8,
    max_string_concat: usize,
) -> Option<Var> {
    unsafe {
        let ncols = ffi::sqlite3_column_count(stmt);
        let mut vals = Vec::with_capacity(ncols.max(0) as usize);
        for i in 0..ncols {
            vals.push(column_value(stmt, i, options, max_string_concat)?);
        }
        Some(v_list(&vals))
    }
}

#[cfg(feature = "sqlite")]
fn exec_query(
    conn: &mut Connection,
    sql: &str,
    include_headers: bool,
    options: u8,
    max_string_concat: usize,
    max_list_value_bytes: usize,
    cancelled: Arc<AtomicBool>,
) -> Var {
    let _progress = ProgressGuard::new(conn, cancelled);
    let db = unsafe { _progress.conn.handle() };
    let mut rows: Vec<Var> = Vec::new();
    let mut total_bytes: usize = 0;

    let bytes = sql.as_bytes();
    let mut offset: usize = 0;

    while offset < bytes.len() {
        let remaining = &bytes[offset..];
        let mut stmt_ptr: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
        let mut tail_ptr: *const c_char = std::ptr::null();

        let rc = unsafe {
            ffi::sqlite3_prepare_v2(
                db,
                remaining.as_ptr().cast::<c_char>(),
                remaining.len() as c_int,
                &mut stmt_ptr,
                &mut tail_ptr,
            )
        };
        if rc != ffi::SQLITE_OK {
            return v_string(sqlite_errmsg(db));
        }

        let next_offset = if tail_ptr.is_null() {
            bytes.len()
        } else {
            let delta = (tail_ptr as usize).saturating_sub(remaining.as_ptr() as usize);
            offset + delta.min(remaining.len())
        };

        if stmt_ptr.is_null() {
            if next_offset <= offset {
                break;
            }
            offset = next_offset;
            continue;
        }

        let stmt = OwnedStmt(stmt_ptr);
        let ncols = unsafe { ffi::sqlite3_column_count(stmt.0) };
        let col_names: Vec<String> = if include_headers {
            (0..ncols)
                .map(|i| unsafe {
                    let p = ffi::sqlite3_column_name(stmt.0, i);
                    if p.is_null() {
                        String::new()
                    } else {
                        CStr::from_ptr(p).to_string_lossy().into_owned()
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        loop {
            let step_rc = unsafe { ffi::sqlite3_step(stmt.0) };
            if step_rc == ffi::SQLITE_ROW {
                let mut row_vals = Vec::with_capacity(ncols.max(0) as usize);
                for i in 0..ncols {
                    let col_type = unsafe { ffi::sqlite3_column_type(stmt.0, i) };
                    let val = if col_type == ffi::SQLITE_NULL {
                        v_err(E_NONE)
                    } else {
                        let col_bytes = unsafe { column_text_bytes(stmt.0, i) };
                        let Some(v) =
                            text_bytes_to_moo_value(col_bytes, options, max_string_concat)
                        else {
                            return v_str("Result too large");
                        };
                        v
                    };
                    if include_headers {
                        row_vals.push(v_list(&[v_str(&col_names[i as usize]), val]));
                    } else {
                        row_vals.push(val);
                    }
                }
                let row = v_list(&row_vals);
                total_bytes = total_bytes.saturating_add(row.size_bytes());
                if total_bytes > max_list_value_bytes {
                    return v_str("Result too large");
                }
                rows.push(row);
            } else if step_rc == ffi::SQLITE_DONE {
                break;
            } else {
                return v_string(sqlite_errmsg(db));
            }
        }

        drop(stmt);
        offset = next_offset;
    }

    v_list(&rows)
}

#[cfg(feature = "sqlite")]
fn exec_execute(
    conn: &mut Connection,
    sql: &str,
    params: &Var,
    options: u8,
    max_string_concat: usize,
    max_list_value_bytes: usize,
    cancelled: Arc<AtomicBool>,
) -> Var {
    let _progress = ProgressGuard::new(conn, cancelled);
    let db = unsafe { _progress.conn.handle() };
    let bytes = sql.as_bytes();
    let mut stmt_ptr: *mut ffi::sqlite3_stmt = std::ptr::null_mut();

    let rc = unsafe {
        ffi::sqlite3_prepare_v2(
            db,
            bytes.as_ptr().cast::<c_char>(),
            bytes.len() as c_int,
            &mut stmt_ptr,
            std::ptr::null_mut(),
        )
    };
    if rc != ffi::SQLITE_OK {
        return v_string(sqlite_errmsg(db));
    }
    if stmt_ptr.is_null() {
        return v_list(&[]);
    }
    let stmt = OwnedStmt(stmt_ptr);

    if let Err(bind_err) = unsafe { bind_params(stmt.0, params) } {
        return v_string(bind_err);
    }

    let mut rows: Vec<Var> = Vec::new();
    let mut total_bytes: usize = 0;

    loop {
        let step_rc = unsafe { ffi::sqlite3_step(stmt.0) };
        if step_rc == ffi::SQLITE_ROW {
            let Some(row) = (unsafe { row_value(stmt.0, options, max_string_concat) }) else {
                return v_str("Result too large");
            };
            total_bytes = total_bytes.saturating_add(row.size_bytes());
            if total_bytes > max_list_value_bytes {
                return v_str("Result too large");
            }
            rows.push(row);
        } else if step_rc == ffi::SQLITE_DONE {
            return v_list(&rows);
        } else {
            return v_string(sqlite_errmsg(db));
        }
    }
}

#[cfg(feature = "sqlite")]
fn refresh_conn_stats(mgr: &SqliteManager, handle: i64, generation: u64, conn: &Connection) {
    let db = unsafe { conn.handle() };
    let (changes, total_changes, last_rowid) = unsafe {
        (
            ffi::sqlite3_changes64(db),
            ffi::sqlite3_total_changes64(db),
            ffi::sqlite3_last_insert_rowid(db),
        )
    };
    let mut state = mgr.state.lock();
    if let Some(entry) = state.connections.get_mut(&handle)
        && entry.generation == generation
    {
        entry.changes = changes;
        entry.total_changes = total_changes;
        entry.last_insert_rowid = last_rowid;
    }
}

#[cfg(feature = "sqlite")]
#[allow(clippy::too_many_arguments)]
fn run_connection_thread(
    mgr_weak: Weak<SqliteManager>,
    handle: i64,
    generation: u64,
    raw_path: String,
    _display_path: String,
    _options: u8,
    mode: SqliteOpenMode,
    cancelled: Arc<AtomicBool>,
    guard: CompletionGuard,
) {
    let Some(mgr) = mgr_weak.upgrade() else {
        guard.complete(Err(E_INVARG.msg("SQLite manager shut down")));
        return;
    };

    if cancelled.load(Ordering::Acquire) {
        let mut state = mgr.state.lock();
        if state
            .connections
            .get(&handle)
            .is_some_and(|e| e.generation == generation)
        {
            state.remove_handle(handle);
        }
        drop(state);
        guard.complete(Err(E_EXEC.msg("SQLite open cancelled")));
        return;
    }

    let is_mem = is_memory_or_temp(&raw_path);
    let flags = match mode {
        SqliteOpenMode::ReadWriteCreate => {
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_FULL_MUTEX
        }
        SqliteOpenMode::ReadWrite => {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_FULL_MUTEX
        }
        SqliteOpenMode::ReadOnly => {
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_FULL_MUTEX
        }
    };

    // Hold `fs_op_lock` across `[resolve -> check duplicate/pending_deletes -> open -> update state]`
    // for file-backed databases so concurrent opens/deletes cannot race.
    let fs_guard = if is_mem {
        None
    } else {
        Some(mgr.fs_op_lock.lock())
    };

    let (open_target, resolved_opt) = if is_mem {
        (PathBuf::from(&raw_path), None)
    } else {
        let Some(sqlite_dir) = mgr.sqlite_dir.as_deref() else {
            let mut state = mgr.state.lock();
            if state
                .connections
                .get(&handle)
                .is_some_and(|e| e.generation == generation)
            {
                state.remove_handle(handle);
            }
            drop(state);
            drop(fs_guard);
            guard.complete(Err(E_PERM.msg("No SQLite directory configured")));
            return;
        };

        let resolved = match resolve_sandbox_path(
            sqlite_dir,
            &raw_path,
            &mgr.protected_paths,
            mode == SqliteOpenMode::ReadWriteCreate,
            false,
        ) {
            Ok(r) => r,
            Err(err) => {
                let mut state = mgr.state.lock();
                if state
                    .connections
                    .get(&handle)
                    .is_some_and(|e| e.generation == generation)
                {
                    state.remove_handle(handle);
                }
                drop(state);
                drop(fs_guard);
                guard.complete(Err(err));
                return;
            }
        };

        // Pure in-memory check under `mgr.state` for pending deletes and duplicate opens.
        {
            let mut state = mgr.state.lock();
            if state.has_pending_delete(&resolved.canonical_path, resolved.file_id) {
                if state
                    .connections
                    .get(&handle)
                    .is_some_and(|e| e.generation == generation)
                {
                    state.remove_handle(handle);
                }
                drop(state);
                drop(fs_guard);
                guard.complete(Err(E_PERM.msg("That database is being deleted")));
                return;
            }
            if let Some(existing) = state.find_open_by_path_or_id(
                Some(handle),
                &resolved.canonical_path,
                resolved.file_id,
            ) {
                if state
                    .connections
                    .get(&handle)
                    .is_some_and(|e| e.generation == generation)
                {
                    state.remove_handle(handle);
                }
                drop(state);
                drop(fs_guard);
                guard.complete(Err(err_with_value(
                    E_INVARG,
                    format!("Database already open with handle: {existing}"),
                    v_int(existing),
                )));
                return;
            }
            if let Some(entry) = state.connections.get_mut(&handle)
                && entry.generation == generation
            {
                entry.canonical_path = Some(resolved.canonical_path.clone());
                entry.file_id = resolved.file_id;
            }
        }

        let target = resolved.canonical_path.clone();
        (target, Some(resolved))
    };

    let open_res = Connection::open_with_flags(&open_target, flags).and_then(|mut conn| {
        // Force SQLite to read the file header now so non-database files fail on sqlite_open().
        conn.execute_batch("PRAGMA schema_version")?;
        conn.busy_timeout(Duration::from_millis(SQLITE_BUSY_MS))?;
        install_authorizer(&mut conn)?;
        register_regexp_function(&conn)?;
        Ok(conn)
    });

    let mut conn = match open_res {
        Ok(c) => c,
        Err(err) => {
            let mut state = mgr.state.lock();
            if state
                .connections
                .get(&handle)
                .is_some_and(|e| e.generation == generation)
            {
                state.remove_handle(handle);
            }
            drop(state);
            drop(fs_guard);
            guard.complete(Err(E_NONE.msg(err.to_string())));
            return;
        }
    };

    let final_file_id = resolved_opt
        .as_ref()
        .and_then(|r| file_id_of(&r.canonical_path).or(r.file_id));
    let interrupt_handle = conn.get_interrupt_handle();
    let (cmd_tx, cmd_rx) = flume::unbounded::<ConnCommand>();

    let aborted = {
        let mut state = mgr.state.lock();
        if cancelled.load(Ordering::Acquire) {
            if state
                .connections
                .get(&handle)
                .is_some_and(|e| e.generation == generation)
            {
                state.remove_handle(handle);
            }
            true
        } else if let Some(entry) = state.connections.get_mut(&handle)
            && entry.generation == generation
            && !entry.closing
        {
            entry.file_id = final_file_id;
            entry.cmd_tx = Some(cmd_tx);
            entry.interrupt_handle = Some(Arc::new(interrupt_handle));
            entry.ready = true;
            entry.locks = entry.locks.saturating_sub(1);
            entry.active_ops = entry.active_ops.saturating_sub(1);
            false
        } else {
            true
        }
    };
    drop(fs_guard);

    if aborted {
        drop(conn);
        guard.complete(Err(E_INVARG.msg("SQLite handle closed")));
        return;
    }

    // Release our strong Arc before entering the long-lived loop so dropping SqliteManager
    // tears down the channel and exits this thread cleanly.
    drop(mgr);
    guard.complete(Ok(v_int(handle)));

    // Dedicated statement table owned exclusively by this thread.
    let mut stmts: HashMap<i64, OwnedStmt> = HashMap::new();

    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            ConnCommand::FinalizeCursor { cursor_id } => {
                stmts.remove(&cursor_id);
            }
            ConnCommand::Run {
                request,
                cancelled,
                guard,
            } => {
                let Some(mgr) = mgr_weak.upgrade() else {
                    guard.complete(Err(E_INVARG.msg("SQLite handle closed")));
                    break;
                };

                match request {
                    ConnRequest::Query {
                        sql,
                        include_headers,
                        options,
                        max_string_concat,
                        max_list_value_bytes,
                    } => {
                        let outcome = if cancelled.load(Ordering::Acquire) {
                            Err(E_EXEC.msg("SQLite query cancelled"))
                        } else {
                            Ok(exec_query(
                                &mut conn,
                                &sql,
                                include_headers,
                                options,
                                max_string_concat,
                                max_list_value_bytes,
                                cancelled,
                            ))
                        };
                        refresh_conn_stats(&mgr, handle, generation, &conn);
                        {
                            let mut state = mgr.state.lock();
                            if let Some(entry) = state.connections.get_mut(&handle)
                                && entry.generation == generation
                            {
                                entry.locks = entry.locks.saturating_sub(1);
                                entry.active_ops = entry.active_ops.saturating_sub(1);
                            }
                        }
                        drop(mgr);
                        guard.complete(outcome);
                    }
                    ConnRequest::Execute {
                        sql,
                        params,
                        options,
                        max_string_concat,
                        max_list_value_bytes,
                    } => {
                        let outcome = if cancelled.load(Ordering::Acquire) {
                            Err(E_EXEC.msg("SQLite execute cancelled"))
                        } else {
                            Ok(exec_execute(
                                &mut conn,
                                &sql,
                                &params,
                                options,
                                max_string_concat,
                                max_list_value_bytes,
                                cancelled,
                            ))
                        };
                        refresh_conn_stats(&mgr, handle, generation, &conn);
                        {
                            let mut state = mgr.state.lock();
                            if let Some(entry) = state.connections.get_mut(&handle)
                                && entry.generation == generation
                            {
                                entry.locks = entry.locks.saturating_sub(1);
                                entry.active_ops = entry.active_ops.saturating_sub(1);
                            }
                        }
                        drop(mgr);
                        guard.complete(outcome);
                    }
                    ConnRequest::Prepare {
                        cursor_id,
                        sql,
                        params,
                    } => {
                        let prep_res: Result<(OwnedStmt, Vec<String>), String> = if cancelled
                            .load(Ordering::Acquire)
                        {
                            Err("interrupted".to_string())
                        } else {
                            let _progress = ProgressGuard::new(&mut conn, cancelled.clone());
                            let db = unsafe { _progress.conn.handle() };
                            let bytes = sql.as_bytes();
                            let mut stmt_ptr: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
                            let mut tail_ptr: *const c_char = std::ptr::null();

                            let rc = unsafe {
                                ffi::sqlite3_prepare_v2(
                                    db,
                                    bytes.as_ptr().cast::<c_char>(),
                                    bytes.len() as c_int,
                                    &mut stmt_ptr,
                                    &mut tail_ptr,
                                )
                            };
                            if rc != ffi::SQLITE_OK {
                                Err(sqlite_errmsg(db))
                            } else if stmt_ptr.is_null() {
                                Err("No SQL statement".to_string())
                            } else {
                                let stmt = OwnedStmt(stmt_ptr);
                                let tail_offset = if tail_ptr.is_null() {
                                    bytes.len()
                                } else {
                                    (tail_ptr as usize).saturating_sub(bytes.as_ptr() as usize)
                                };
                                let has_extra = bytes[tail_offset.min(bytes.len())..]
                                    .iter()
                                    .any(|&b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b';'));
                                if has_extra {
                                    Err("Only one SQL statement per cursor".to_string())
                                } else if let Some(ref p) = params
                                    && let Err(bind_err) = unsafe { bind_params(stmt.0, p) }
                                {
                                    Err(bind_err)
                                } else {
                                    let ncols = unsafe { ffi::sqlite3_column_count(stmt.0) };
                                    let columns: Vec<String> = (0..ncols)
                                        .map(|i| unsafe {
                                            let p = ffi::sqlite3_column_name(stmt.0, i);
                                            if p.is_null() {
                                                String::new()
                                            } else {
                                                CStr::from_ptr(p).to_string_lossy().into_owned()
                                            }
                                        })
                                        .collect();
                                    Ok((stmt, columns))
                                }
                            }
                        };

                        refresh_conn_stats(&mgr, handle, generation, &conn);

                        let outcome = match prep_res {
                            Ok((stmt, columns)) if !cancelled.load(Ordering::Acquire) => {
                                stmts.insert(cursor_id, stmt);
                                let mut state = mgr.state.lock();
                                let alive = state
                                    .connections
                                    .get(&handle)
                                    .is_some_and(|e| e.generation == generation && !e.closing);
                                if alive {
                                    if let Some(c) = state.cursors.get_mut(&cursor_id) {
                                        c.columns = columns;
                                        c.prepared = true;
                                        c.busy = false;
                                    }
                                    if let Some(e) = state.connections.get_mut(&handle) {
                                        e.locks = e.locks.saturating_sub(1);
                                        e.active_ops = e.active_ops.saturating_sub(1);
                                    }
                                    Ok(v_int(cursor_id))
                                } else {
                                    stmts.remove(&cursor_id);
                                    state.remove_cursor(cursor_id);
                                    Err(E_INVARG.msg("SQLite handle closed"))
                                }
                            }
                            Ok((stmt, _)) => {
                                // Cancelled right as prepare finished: avoid leaking an orphaned cursor.
                                drop(stmt);
                                let mut state = mgr.state.lock();
                                state.remove_cursor(cursor_id);
                                if let Some(e) = state.connections.get_mut(&handle)
                                    && e.generation == generation
                                {
                                    e.locks = e.locks.saturating_sub(2);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                                Err(E_EXEC.msg("SQLite prepare cancelled"))
                            }
                            Err(err_msg) => {
                                let mut state = mgr.state.lock();
                                state.remove_cursor(cursor_id);
                                if let Some(e) = state.connections.get_mut(&handle)
                                    && e.generation == generation
                                {
                                    e.locks = e.locks.saturating_sub(2);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                                Ok(v_string(err_msg))
                            }
                        };
                        drop(mgr);
                        guard.complete(outcome);
                    }
                    ConnRequest::NextRow {
                        cursor_id,
                        options,
                        max_string_concat,
                        max_list_value_bytes,
                    } => {
                        let (result_var, cursor_done) = if cancelled.load(Ordering::Acquire) {
                            (v_str("interrupted"), true)
                        } else if let Some(stmt) = stmts.get(&cursor_id) {
                            let _progress = ProgressGuard::new(&mut conn, cancelled);
                            let db = unsafe { _progress.conn.handle() };
                            let step_rc = unsafe { ffi::sqlite3_step(stmt.0) };
                            if step_rc == ffi::SQLITE_ROW {
                                match unsafe { row_value(stmt.0, options, max_string_concat) } {
                                    Some(row) if row.size_bytes() <= max_list_value_bytes => {
                                        (row, false)
                                    }
                                    _ => (v_str("Result too large"), true),
                                }
                            } else if step_rc == ffi::SQLITE_DONE {
                                (v_int(0), true)
                            } else {
                                (v_string(sqlite_errmsg(db)), true)
                            }
                        } else {
                            (v_str("Invalid cursor"), true)
                        };

                        if cursor_done {
                            stmts.remove(&cursor_id);
                        }
                        refresh_conn_stats(&mgr, handle, generation, &conn);
                        {
                            let mut state = mgr.state.lock();
                            if cursor_done {
                                state.remove_cursor(cursor_id);
                                if let Some(e) = state.connections.get_mut(&handle)
                                    && e.generation == generation
                                {
                                    // Release both this next_row op and the cursor's lock.
                                    e.locks = e.locks.saturating_sub(2);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                            } else {
                                if let Some(c) = state.cursors.get_mut(&cursor_id) {
                                    c.busy = false;
                                }
                                if let Some(e) = state.connections.get_mut(&handle)
                                    && e.generation == generation
                                {
                                    e.locks = e.locks.saturating_sub(1);
                                    e.active_ops = e.active_ops.saturating_sub(1);
                                }
                            }
                        }
                        drop(mgr);
                        guard.complete(Ok(result_var));
                    }
                    ConnRequest::Limit {
                        category,
                        new_value,
                    } => {
                        let outcome = if cancelled.load(Ordering::Acquire) {
                            Err(E_EXEC.msg("SQLite limit cancelled"))
                        } else if let Some(lim) = sqlite_limit_enum(category) {
                            let res = if new_value < 0 {
                                conn.limit(lim)
                            } else {
                                conn.set_limit(lim, new_value)
                            };
                            match res {
                                Ok(prev) => Ok(v_int(i64::from(prev))),
                                Err(_) => Err(Error::from(E_INVARG)),
                            }
                        } else {
                            Err(Error::from(E_INVARG))
                        };
                        {
                            let mut state = mgr.state.lock();
                            if let Some(entry) = state.connections.get_mut(&handle)
                                && entry.generation == generation
                            {
                                entry.locks = entry.locks.saturating_sub(1);
                                entry.active_ops = entry.active_ops.saturating_sub(1);
                            }
                        }
                        drop(mgr);
                        guard.complete(outcome);
                    }
                }
            }
        }
    }

    // Explicitly finalize all prepared statements before dropping `Connection`.
    stmts.clear();
    drop(conn);
}

#[cfg(feature = "sqlite")]
struct PendingDeleteGuard<'a> {
    mgr: &'a SqliteManager,
    job_id: u64,
}

#[cfg(feature = "sqlite")]
impl Drop for PendingDeleteGuard<'_> {
    fn drop(&mut self) {
        self.mgr.state.lock().pending_deletes.remove(&self.job_id);
    }
}

#[cfg(feature = "sqlite")]
fn run_delete_worker(
    mgr_weak: Weak<SqliteManager>,
    job_id: u64,
    raw_path: String,
    cancelled: Arc<AtomicBool>,
    guard: CompletionGuard,
) {
    let Some(mgr) = mgr_weak.upgrade() else {
        guard.complete(Err(E_INVARG.msg("SQLite manager shut down")));
        return;
    };

    if cancelled.load(Ordering::Acquire) {
        guard.complete(Err(E_EXEC.msg("SQLite delete cancelled")));
        return;
    }

    let Some(sqlite_dir) = mgr.sqlite_dir.as_deref() else {
        guard.complete(Err(E_PERM.msg("No SQLite directory configured")));
        return;
    };

    let _fs_guard = mgr.fs_op_lock.lock();

    if cancelled.load(Ordering::Acquire) {
        drop(_fs_guard);
        guard.complete(Err(E_EXEC.msg("SQLite delete cancelled")));
        return;
    }

    let resolved =
        match resolve_sandbox_path(sqlite_dir, &raw_path, &mgr.protected_paths, false, true) {
            Ok(r) => r,
            Err(err) => {
                drop(_fs_guard);
                guard.complete(Err(err));
                return;
            }
        };

    if !resolved.exists {
        drop(_fs_guard);
        guard.complete(Err(
            E_FILE.with_msg(|| format!("{raw_path}: No such file or directory"))
        ));
        return;
    }

    match fs::metadata(&resolved.canonical_path) {
        Ok(meta) if !meta.is_file() => {
            drop(_fs_guard);
            guard.complete(Err(err_with_value(
                E_INVARG,
                "Not a file",
                v_str(&raw_path),
            )));
            return;
        }
        Err(err) => {
            drop(_fs_guard);
            guard.complete(Err(E_FILE.with_msg(|| format!("{raw_path}: {err}"))));
            return;
        }
        Ok(_) => {}
    }

    // Reserve a pending delete in `mgr.state` after verifying no open/opening handle uses it.
    {
        let mut state = mgr.state.lock();
        if state
            .find_open_by_path_or_id(None, &resolved.canonical_path, resolved.file_id)
            .is_some()
        {
            drop(state);
            drop(_fs_guard);
            guard.complete(Err(err_with_value(
                E_INVARG,
                "That database is open",
                v_str(&raw_path),
            )));
            return;
        }
        if state.has_pending_delete(&resolved.canonical_path, resolved.file_id) {
            drop(state);
            drop(_fs_guard);
            guard.complete(Err(err_with_value(
                E_INVARG,
                "That database is being deleted",
                v_str(&raw_path),
            )));
            return;
        }
        state.pending_deletes.insert(
            job_id,
            PendingDelete {
                canonical_path: resolved.canonical_path.clone(),
                file_id: resolved.file_id,
            },
        );
    }
    let _pending_guard = PendingDeleteGuard { mgr: &mgr, job_id };

    if cancelled.load(Ordering::Acquire) {
        drop(_pending_guard);
        drop(_fs_guard);
        guard.complete(Err(E_EXEC.msg("SQLite delete cancelled")));
        return;
    }

    if let Err(err) = fs::remove_file(&resolved.canonical_path) {
        drop(_pending_guard);
        drop(_fs_guard);
        guard.complete(Err(E_FILE.with_msg(|| format!("{raw_path}: {err}"))));
        return;
    }

    for suffix in DELETE_SIDECAR_SUFFIXES {
        let side = append_suffix(&resolved.canonical_path, suffix);
        if !is_own_file(&side, &mgr.protected_paths) {
            let _ = fs::remove_file(&side);
        }
    }

    drop(_pending_guard);
    drop(_fs_guard);
    guard.complete(Ok(v_int(0)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use moor_var::v_bool;

    #[test]
    fn lexical_path_validation_rejects_bad_paths() {
        assert!(normalize_lexical_rel_path("").is_err());
        assert!(normalize_lexical_rel_path(".").is_err());
        assert!(normalize_lexical_rel_path("./").is_err());
        assert!(normalize_lexical_rel_path("a/..").is_err());
        assert!(normalize_lexical_rel_path("../secret.db").is_err());
        assert!(normalize_lexical_rel_path("a/../../secret.db").is_err());
        assert!(normalize_lexical_rel_path("/etc/passwd").is_err());
        assert!(normalize_lexical_rel_path("foo\0bar.db").is_err());

        assert_eq!(
            normalize_lexical_rel_path("test.db").unwrap(),
            PathBuf::from("test.db")
        );
        assert_eq!(
            normalize_lexical_rel_path("./sub/../test.db").unwrap(),
            PathBuf::from("test.db")
        );
    }

    #[test]
    fn canonical_parent_plus_leaf_matches_equivalent_new_rwc_paths() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("real")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(dir.path().join("real"), dir.path().join("link")).unwrap();

        let a = resolve_sandbox_path(dir.path(), "real/new.db", &[], false, false).unwrap();
        let b = resolve_sandbox_path(dir.path(), "./real/./new.db", &[], false, false).unwrap();
        assert_eq!(a.canonical_path, b.canonical_path);
        assert!(!a.exists);
        assert!(a.file_id.is_none());

        #[cfg(unix)]
        {
            let c = resolve_sandbox_path(dir.path(), "link/new.db", &[], false, false).unwrap();
            assert_eq!(a.canonical_path, c.canonical_path);
        }
    }

    #[test]
    #[cfg(unix)]
    fn sandbox_rejects_symlink_escape_dangling_and_own_db_sidecars() {
        let sandbox = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let own_db = outside.path().join("world.db");
        fs::write(&own_db, b"own").unwrap();
        let own_wal = outside.path().join("world.db-wal");
        fs::write(&own_wal, b"wal").unwrap();
        let other = outside.path().join("other.db");
        fs::write(&other, b"other").unwrap();

        std::os::unix::fs::symlink(&own_db, sandbox.path().join("own.db")).unwrap();
        std::os::unix::fs::symlink(&own_wal, sandbox.path().join("own_wal.db")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("world.db-shm"),
            sandbox.path().join("dangling.db"),
        )
        .unwrap();
        std::os::unix::fs::symlink(&other, sandbox.path().join("escape.db")).unwrap();

        let protected = vec![own_db];
        for name in ["own.db", "own_wal.db", "dangling.db", "escape.db"] {
            let err =
                resolve_sandbox_path(sandbox.path(), name, &protected, false, false).unwrap_err();
            assert_eq!(err.err_type(), E_PERM, "{name}");
        }
    }

    #[test]
    fn parameter_validation_and_limit_categories() {
        assert!(
            check_params(&v_list(&[
                v_int(1),
                v_float(2.5),
                v_str("a"),
                v_binary(vec![1]),
                v_obj(Obj::mk_id(5)),
                v_bool(true),
                v_err(E_NONE)
            ]))
            .is_ok()
        );
        assert_eq!(check_params(&v_int(1)).unwrap_err().err_type(), E_TYPE);
        assert_eq!(
            check_params(&v_list(&[v_list(&[])]))
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
        assert_eq!(
            check_params(&v_list(&[v_err(E_PERM)]))
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
        assert_eq!(
            check_params(&v_map(&[(v_int(1), v_int(1))]))
                .unwrap_err()
                .err_type(),
            E_INVARG
        );
        assert_eq!(
            check_params(&v_map(&[(v_str("a\0b"), v_int(1))]))
                .unwrap_err()
                .err_type(),
            E_INVARG
        );

        assert_eq!(resolve_limit_category(&v_str("LIMIT_LENGTH")).unwrap(), 0);
        assert_eq!(
            resolve_limit_category(&v_str("LIMIT_WORKER_THREADS")).unwrap(),
            11
        );
        assert_eq!(resolve_limit_category(&v_int(5)).unwrap(), 5);
        assert!(resolve_limit_category(&v_int(-1)).is_err());
        assert!(resolve_limit_category(&v_int(12)).is_err());
        assert!(resolve_limit_category(&v_str("NOPE")).is_err());
    }

    #[test]
    fn text_value_parsing_and_non_finite_or_invalid_utf8_safety() {
        let opts = DEFAULT_SQLITE_OPTIONS;
        assert_eq!(text_bytes_to_moo_value(b"42", opts, 1024), Some(v_int(42)));
        assert_eq!(text_bytes_to_moo_value(b"-7", opts, 1024), Some(v_int(-7)));
        assert_eq!(
            text_bytes_to_moo_value(b"2.5", opts, 1024),
            Some(v_float(2.5))
        );
        assert_eq!(
            text_bytes_to_moo_value(b"#5", opts, 1024),
            Some(v_obj(Obj::mk_id(5)))
        );
        assert_eq!(
            text_bytes_to_moo_value(b"#5", SQLITE_PARSE_TYPES, 1024),
            Some(v_str("#5"))
        );
        assert_eq!(text_bytes_to_moo_value(b"42", 0, 1024), Some(v_str("42")));
        // Non-finite floats must stay STR, never calling v_float on Inf/NaN.
        assert_eq!(
            text_bytes_to_moo_value(b"Inf", opts, 1024),
            Some(v_str("Inf"))
        );
        assert_eq!(
            text_bytes_to_moo_value(b"-Inf", opts, 1024),
            Some(v_str("-Inf"))
        );
        assert_eq!(
            text_bytes_to_moo_value(b"NaN", opts, 1024),
            Some(v_str("NaN"))
        );
        // Invalid UTF-8 falls back losslessly to TYPE_BINARY under both types-on and types-off.
        assert_eq!(
            text_bytes_to_moo_value(&[0xff, b'A'], opts, 1024),
            Some(v_binary(vec![0xff, b'A']))
        );
        assert_eq!(
            text_bytes_to_moo_value(&[0xff, b'A'], 0, 1024),
            Some(v_binary(vec![0xff, b'A']))
        );
        // Sanitize newlines -> tabs.
        assert_eq!(
            text_bytes_to_moo_value(b"a\nb", opts | SQLITE_SANITIZE_STRINGS, 1024),
            Some(v_str("a\tb"))
        );
        // Enforces max_string_concat.
        assert_eq!(text_bytes_to_moo_value(b"12345", opts, 4), None);
    }
}

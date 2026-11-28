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

//! MySQL / MariaDB client connection manager, protocol execution, parameter substitution,
//! and value conversion for the `mysql_*()` built-in functions.
//!
//! # Concurrency & Invariants
//! - Each open connection is owned exclusively by one long-lived OS thread
//!   (`spawn_efficient("moor-mysql-conn")`), reading commands from a bounded channel.
//! - Every `MysqlConnEntry` receives a monotonic `generation: u64`. Worker threads only mutate or
//!   remove a map entry if its generation still matches, preventing a force-closed thread from
//!   touching a new connection that reused the same handle id.
//! - Lock order is strictly `Scheduler::lifecycle -> MysqlManager::state -> raw_fd`. Worker
//!   threads always release `MysqlManager::state` (and `raw_fd`) before invoking a completion
//!   callback.
//! - Every admitted job carries a `CompletionGuard` so its callback fires exactly once on every
//!   path, including errors, forced close while connecting/busy, send failure, and worker panic.
//! - Worker threads hold `Weak<MysqlManager>`, so dropping the manager (or calling `close_all()`)
//!   drops all channels and tears down every worker thread cleanly.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use moor_common::threading::spawn_efficient;
#[cfg(feature = "mysql")]
use moor_var::ByteSized;
use moor_var::{
    E_EXEC, E_INVARG, E_NONE, E_PERM, E_QUOTA, E_TYPE, Error, ErrorCode, Map, NOTHING, Obj, Var,
    Variant, v_binary, v_bool, v_bool_int, v_err, v_float, v_int, v_list, v_map, v_obj, v_objid,
    v_str, v_string,
};
use moor_vm::{MysqlConnectionOptions, MysqlTaskOp, RedactedPassword};
use parking_lot::Mutex;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

#[cfg(unix)]
use std::os::unix::io::RawFd;

pub const DEFAULT_MAX_MYSQL_CONNECTIONS: usize = 10;
pub const DEFAULT_MYSQL_CONNECT_TIMEOUT: u32 = 10;
pub const DEFAULT_JSON_MAX_PARSE_DEPTH: usize = 1000;
pub const DEFAULT_MAX_STRING_CONCAT: usize = 64_537_861;
pub const DEFAULT_MAX_LIST_VALUE_BYTES: usize = 64_537_861;

#[cfg(feature = "mysql")]
const DEFAULT_TCP_KEEPALIVE_TIME_MS: u32 = 60_000;
#[cfg(all(feature = "mysql", any(target_os = "linux", target_os = "macos")))]
const DEFAULT_TCP_KEEPALIVE_PROBE_INTERVAL_SECS: u32 = 10;
#[cfg(all(feature = "mysql", any(target_os = "linux", target_os = "macos")))]
const DEFAULT_TCP_KEEPALIVE_PROBE_COUNT: u32 = 6;

const MOOSQL_SANITIZED_NEWLINE: u8 = b'\t';
const MYSQL_BINARY_CHARSET: u16 = 63;

pub type MysqlCompletionCallback = Box<dyn FnOnce(u64, Result<Var, Error>) + Send + 'static>;

/// Guard that guarantees every admitted MySQL job invokes its completion callback exactly once,
/// even if the worker thread panics or exits early.
struct CompletionGuard {
    job_id: u64,
    callback: Option<MysqlCompletionCallback>,
}

impl CompletionGuard {
    fn new(job_id: u64, callback: MysqlCompletionCallback) -> Self {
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
                Err(E_EXEC.msg("MySQL worker terminated unexpectedly")),
            );
        }
    }
}

/// Column metadata captured from a MySQL result set in driver-independent form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MysqlColumn {
    pub name: String,
    pub is_numeric: bool,
    pub is_float_or_decimal: bool,
    pub is_string_type: bool,
    pub is_json: bool,
    pub is_json_candidate: bool,
    pub charset: u16,
}

/// Limits applied when converting raw MySQL bytes into MOO values.
#[derive(Debug, Clone, Copy)]
pub struct ValueLimits {
    pub json_max_depth: usize,
    pub max_string_concat: usize,
    pub max_list_value_bytes: usize,
    pub use_boolean_returns: bool,
}

impl Default for ValueLimits {
    fn default() -> Self {
        Self {
            json_max_depth: DEFAULT_JSON_MAX_PARSE_DEPTH,
            max_string_concat: DEFAULT_MAX_STRING_CONCAT,
            max_list_value_bytes: DEFAULT_MAX_LIST_VALUE_BYTES,
            use_boolean_returns: false,
        }
    }
}

/// Buffered outcome of one SQL statement within a `mysql_query()` or `mysql_execute()` call.
#[derive(Debug, Clone, Default)]
pub struct MysqlOutcome {
    pub has_result_set: bool,
    pub columns: Vec<MysqlColumn>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub affected: u64,
    pub failed: bool,
    pub error: String,
}

#[cfg(feature = "mysql")]
impl MysqlOutcome {
    fn failure(error: impl Into<String>) -> Self {
        Self {
            failed: true,
            error: error.into(),
            ..Self::default()
        }
    }
}

/// Result of admitting a `MysqlTaskOp` after the calling task's transaction has committed.
pub enum AdmittedMysqlOp {
    /// Resolved immediately without dispatching to a background thread.
    Immediate(Result<Var, Error>),
    /// Admitted as an asynchronous job; park under `WakeCondition::Mysql(job.job_id())` and
    /// launch after dropping the scheduler lifecycle lock.
    Run(MysqlJob),
}

/// An admitted job ready to launch after the scheduler releases its lifecycle lock.
pub struct MysqlJob {
    job_id: u64,
    kind: MysqlJobKind,
}

impl MysqlJob {
    pub fn job_id(&self) -> u64 {
        self.job_id
    }
}

#[cfg_attr(not(feature = "mysql"), allow(dead_code))]
pub(crate) enum MysqlJobKind {
    Connect {
        conn_id: Obj,
        generation: u64,
        host: String,
        port: u16,
        user: String,
        password: RedactedPassword,
        database: String,
        connect_timeout_secs: u32,
        read_timeout_secs: u32,
        write_timeout_secs: u32,
        #[cfg(unix)]
        raw_fd: Arc<Mutex<Option<RawFd>>>,
    },
    Command {
        conn_id: Obj,
        generation: u64,
        cmd_tx: flume::Sender<ConnCommand>,
        request: ConnRequest,
    },
}

#[cfg_attr(not(feature = "mysql"), allow(dead_code))]
pub(crate) struct ConnCommand {
    request: ConnRequest,
    guard: CompletionGuard,
}

#[cfg_attr(not(feature = "mysql"), allow(dead_code))]
pub(crate) enum ConnRequest {
    Query {
        sql: String,
        max_result_bytes: usize,
    },
    Execute {
        sql: String,
        options: MysqlConnectionOptions,
        limits: ValueLimits,
        max_result_bytes: usize,
    },
    Ping,
}

struct MysqlConnEntry {
    generation: u64,
    server: String,
    username: String,
    database: String,
    port: u16,
    connect_time: i64,
    last_query_time: i64,
    last_insert_id: u64,
    server_version: i64,
    no_backslash_escapes: bool,
    options: MysqlConnectionOptions,
    current: Option<MysqlOutcome>,
    row_index: usize,
    pending: VecDeque<MysqlOutcome>,
    connected: bool,
    busy: bool,
    closing: bool,
    cmd_tx: Option<flume::Sender<ConnCommand>>,
    #[cfg(unix)]
    raw_fd: Arc<Mutex<Option<RawFd>>>,
}

struct MysqlManagerState {
    connections: BTreeMap<Obj, MysqlConnEntry>,
    next_id: i32,
    next_generation: u64,
    next_job_id: u64,
}

impl MysqlManagerState {
    fn new() -> Self {
        Self {
            connections: BTreeMap::new(),
            next_id: NOTHING.id().0 - 1, // #-2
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

    fn allocate_auto_id(&mut self) -> Obj {
        while self.connections.contains_key(&Obj::mk_id(self.next_id)) {
            self.next_id = self.next_id.saturating_sub(1);
        }
        let cid = Obj::mk_id(self.next_id);
        self.next_id = self.next_id.saturating_sub(1);
        cid
    }

    fn maybe_return_auto_id(&mut self, cid: Obj) {
        if !cid.is_uuobjid() && !cid.is_anonymous() && cid.id().0 == self.next_id.saturating_add(1)
        {
            self.next_id = self.next_id.saturating_add(1);
        }
    }
}

#[cfg(test)]
pub(crate) type TestLaunchHook =
    Box<dyn Fn(u64, &MysqlJobKind) -> Option<Result<Var, Error>> + Send + Sync>;

/// Scheduler-owned manager for all open MySQL/MariaDB client connections.
pub struct MysqlManager {
    state: Mutex<MysqlManagerState>,
    active_workers: Arc<AtomicUsize>,
    #[cfg(test)]
    launched_jobs: AtomicUsize,
    #[cfg(test)]
    test_hook: Mutex<Option<TestLaunchHook>>,
}

impl Default for MysqlManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for MysqlManager {
    fn drop(&mut self) {
        self.close_all();
    }
}

impl MysqlManager {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MysqlManagerState::new()),
            active_workers: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            launched_jobs: AtomicUsize::new(0),
            #[cfg(test)]
            test_hook: Mutex::new(None),
        }
    }

    /// Number of currently running connection worker threads (used for diagnostics and tests).
    pub fn active_worker_count(&self) -> usize {
        self.active_workers.load(Ordering::SeqCst)
    }

    /// Returns whether the `mysql` Cargo feature is compiled into this binary.
    pub const fn compiled_in() -> bool {
        cfg!(feature = "mysql")
    }

    /// List open connection handle IDs in ascending `Obj` order.
    pub fn list_connections(&self) -> Vec<Obj> {
        let state = self.state.lock();
        state.connections.keys().copied().collect()
    }

    /// Fast pre-commit check for `mysql_connect()`:
    /// - returns `Ok(Some(existing))` if `explicit_id` is already open,
    /// - returns `Err(E_QUOTA)` if connection count is already at or above `max_connections`,
    /// - returns `Ok(None)` if connect should proceed via `TaskSuspend::Mysql`.
    pub fn validate_connect(
        &self,
        explicit_id: Option<Obj>,
        max_connections: usize,
    ) -> Result<Option<Obj>, Error> {
        let state = self.state.lock();
        if let Some(cid) = explicit_id
            && state.connections.contains_key(&cid)
        {
            return Ok(Some(cid));
        }
        if state.connections.len() >= max_connections {
            return Err(E_QUOTA.into());
        }
        Ok(None)
    }

    /// Fast pre-commit check for `mysql_query()` and `mysql_execute()`.
    pub fn validate_query(&self, id: Obj, all_rows: bool) -> Result<(), Error> {
        let state = self.state.lock();
        let entry = state.connections.get(&id).ok_or(Error::from(E_INVARG))?;
        if entry.busy || !entry.connected || entry.closing {
            return Err(E_PERM.msg("The connection is in use by another task"));
        }
        if !all_rows && entry.current.is_some() {
            return Err(E_QUOTA.into());
        }
        Ok(())
    }

    /// Fast pre-commit check for `mysql_ping()`:
    /// - `Some(0)` if no such connection exists,
    /// - `Some(2)` if the connection is busy, still connecting, or closing,
    /// - `None` if an actual server ping should run asynchronously.
    pub fn ping_fast_path(&self, id: Obj) -> Option<i64> {
        let state = self.state.lock();
        let Some(entry) = state.connections.get(&id) else {
            return Some(0);
        };
        if entry.busy || !entry.connected || entry.closing {
            return Some(2);
        }
        None
    }

    /// Close a connection (`force = false` matches ToastStunt's 1-arg `mysql_close`, raising
    /// `E_PERM` on busy connections; `force = true` unlinks and shuts down the socket on Unix).
    pub fn close_connection(&self, id: Obj, force: bool) -> Result<bool, Error> {
        let removed = {
            let mut state = self.state.lock();
            let Some(entry) = state.connections.get_mut(&id) else {
                return Ok(false);
            };
            if entry.busy || !entry.connected {
                if !force {
                    return Err(E_PERM.msg("The connection is in use by another task"));
                }
                entry.closing = true;
            }
            state.connections.remove(&id)
        };
        if let Some(entry) = removed {
            // Dropping `entry.cmd_tx` signals an idle worker thread to exit cleanly.
            drop(entry.cmd_tx);
            #[cfg(unix)]
            if force {
                shutdown_raw_fd(&entry.raw_fd);
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Force-close every open connection. Called on scheduler shutdown and `Drop`.
    pub fn close_all(&self) {
        let entries: Vec<MysqlConnEntry> = {
            let mut state = self.state.lock();
            let keys: Vec<Obj> = state.connections.keys().copied().collect();
            let mut removed = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(mut entry) = state.connections.remove(&key) {
                    entry.closing = true;
                    removed.push(entry);
                }
            }
            removed
        };
        for entry in entries {
            drop(entry.cmd_tx);
            #[cfg(unix)]
            shutdown_raw_fd(&entry.raw_fd);
        }
    }

    /// Return the `mysql_status(conn)` map.
    pub fn status(&self, id: Obj) -> Result<Var, Error> {
        let state = self.state.lock();
        let entry = state.connections.get(&id).ok_or(Error::from(E_INVARG))?;
        if !entry.connected {
            return Err(E_PERM.msg("The connection is in use by another task"));
        }
        Ok(render_connection_vars(entry, false))
    }

    /// Update per-connection options (safe even while busy) and return the updated options map.
    pub fn set_options(&self, id: Obj, opts_map: &Map) -> Result<Var, Error> {
        let mut state = self.state.lock();
        let entry = state
            .connections
            .get_mut(&id)
            .ok_or(Error::from(E_INVARG))?;
        apply_options_map(&mut entry.options, opts_map);
        Ok(render_connection_vars(entry, true))
    }

    /// Return the current result set's column names, or `E_NONE`.
    pub fn field_names(&self, id: Obj) -> Result<Var, Error> {
        let state = self.state.lock();
        let entry = state.connections.get(&id).ok_or(Error::from(E_INVARG))?;
        if entry.busy || !entry.connected || entry.closing {
            return Err(E_PERM.msg("The connection is in use by another task"));
        }
        let Some(current) = entry.current.as_ref() else {
            return Ok(v_err(E_NONE));
        };
        if !current.has_result_set {
            return Ok(v_err(E_NONE));
        }
        let names: Vec<Var> = current.columns.iter().map(|c| v_str(&c.name)).collect();
        Ok(v_list(&names))
    }

    /// Pop and convert the next row from `current`, or advance to the next `pending` outcome.
    pub fn next_row(&self, id: Obj, limits: ValueLimits) -> Result<Var, Error> {
        let mut state = self.state.lock();
        let entry = state
            .connections
            .get_mut(&id)
            .ok_or(Error::from(E_INVARG))?;
        if entry.busy || !entry.connected || entry.closing {
            return Err(E_PERM.msg("The connection is in use by another task"));
        }

        if let Some(current) = entry.current.as_ref()
            && current.has_result_set
            && entry.row_index < current.rows.len()
        {
            let row_bytes = &current.rows[entry.row_index];
            let row_var = row_value(&current.columns, row_bytes, &entry.options, limits)
                .ok_or_else(|| E_QUOTA.msg("Row too large"))?;
            entry.row_index += 1;
            if entry.row_index >= current.rows.len() {
                entry.current = None;
                entry.row_index = 0;
            }
            return Ok(row_var);
        }

        entry.current = None;
        entry.row_index = 0;

        let Some(next_outcome) = entry.pending.pop_front() else {
            return Ok(v_int(0));
        };
        let value = outcome_value(&next_outcome);
        if next_outcome.has_result_set && !next_outcome.rows.is_empty() {
            entry.current = Some(next_outcome);
            entry.row_index = 0;
        }
        Ok(value)
    }

    /// Escape a string for SQL use, respecting a connected handle's `NO_BACKSLASH_ESCAPES` mode
    /// when `conn_id` is given.
    pub fn escape_string(&self, conn_id: Option<Obj>, text: &str) -> Result<String, Error> {
        let no_backslash_escapes = if let Some(id) = conn_id {
            let state = self.state.lock();
            let entry = state.connections.get(&id).ok_or(Error::from(E_INVARG))?;
            if !entry.connected {
                return Err(E_INVARG.into());
            }
            entry.no_backslash_escapes
        } else {
            false
        };
        Ok(escape_sql_string(text, no_backslash_escapes))
    }

    /// Post-commit admission called from `Scheduler::handle_task_suspend()` under the scheduler
    /// lifecycle lock. Acquires `self.state`, validates state atomically, performs `?` parameter
    /// substitution using the connection's live escape mode, marks the connection busy, and
    /// returns either an immediate resolution or a job ready to launch once `lifecycle` is dropped.
    pub fn admit(&self, op: MysqlTaskOp) -> AdmittedMysqlOp {
        let mut state = self.state.lock();
        match op {
            MysqlTaskOp::Connect {
                host,
                port,
                user,
                password,
                database,
                explicit_id,
                max_connections,
                connect_timeout_secs,
                read_timeout_secs,
                write_timeout_secs,
                default_options,
            } => {
                if !Self::compiled_in() {
                    return AdmittedMysqlOp::Immediate(Err(
                        E_PERM.msg("MySQL support is not compiled in")
                    ));
                }
                if let Some(cid) = explicit_id
                    && state.connections.contains_key(&cid)
                {
                    return AdmittedMysqlOp::Immediate(Ok(v_obj(cid)));
                }
                if state.connections.len() >= max_connections {
                    return AdmittedMysqlOp::Immediate(Err(E_QUOTA.into()));
                }
                let conn_id = explicit_id.unwrap_or_else(|| state.allocate_auto_id());
                let generation = state.next_generation();
                let job_id = state.next_job_id();
                #[cfg(unix)]
                let raw_fd = Arc::new(Mutex::new(None));

                let entry = MysqlConnEntry {
                    generation,
                    server: host.clone(),
                    username: user.clone(),
                    database: database.clone(),
                    port,
                    connect_time: 0,
                    last_query_time: 0,
                    last_insert_id: 0,
                    server_version: 0,
                    no_backslash_escapes: false,
                    options: default_options,
                    current: None,
                    row_index: 0,
                    pending: VecDeque::new(),
                    connected: false,
                    busy: true,
                    closing: false,
                    cmd_tx: None,
                    #[cfg(unix)]
                    raw_fd: raw_fd.clone(),
                };
                state.connections.insert(conn_id, entry);

                AdmittedMysqlOp::Run(MysqlJob {
                    job_id,
                    kind: MysqlJobKind::Connect {
                        conn_id,
                        generation,
                        host,
                        port,
                        user,
                        password,
                        database,
                        connect_timeout_secs,
                        read_timeout_secs,
                        write_timeout_secs,
                        #[cfg(unix)]
                        raw_fd,
                    },
                })
            }
            MysqlTaskOp::Query {
                conn_id,
                sql,
                params,
                max_result_bytes,
            } => {
                let Some(entry) = state.connections.get_mut(&conn_id) else {
                    return AdmittedMysqlOp::Immediate(Err(E_INVARG.into()));
                };
                if entry.busy || !entry.connected || entry.closing {
                    return AdmittedMysqlOp::Immediate(Err(
                        E_PERM.msg("The connection is in use by another task")
                    ));
                }
                if entry.current.is_some() {
                    return AdmittedMysqlOp::Immediate(Err(E_QUOTA.into()));
                }
                let final_sql = match params {
                    Some(ref p) => match substitute_params(&sql, p, entry.no_backslash_escapes) {
                        Ok(s) => s,
                        Err(e) => return AdmittedMysqlOp::Immediate(Err(e)),
                    },
                    None => sql,
                };
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedMysqlOp::Immediate(Err(E_INVARG.into()));
                };
                let generation = entry.generation;
                entry.pending.clear();
                entry.busy = true;
                entry.last_query_time = unix_now_secs();
                let job_id = state.next_job_id();

                AdmittedMysqlOp::Run(MysqlJob {
                    job_id,
                    kind: MysqlJobKind::Command {
                        conn_id,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Query {
                            sql: final_sql,
                            max_result_bytes,
                        },
                    },
                })
            }
            MysqlTaskOp::Execute {
                conn_id,
                sql,
                params,
                json_max_depth,
                max_string_concat,
                max_list_value_bytes,
                max_result_bytes,
                use_boolean_returns,
            } => {
                let Some(entry) = state.connections.get_mut(&conn_id) else {
                    return AdmittedMysqlOp::Immediate(Err(E_INVARG.into()));
                };
                if entry.busy || !entry.connected || entry.closing {
                    return AdmittedMysqlOp::Immediate(Err(
                        E_PERM.msg("The connection is in use by another task")
                    ));
                }
                let final_sql = match params {
                    Some(ref p) => match substitute_params(&sql, p, entry.no_backslash_escapes) {
                        Ok(s) => s,
                        Err(e) => return AdmittedMysqlOp::Immediate(Err(e)),
                    },
                    None => sql,
                };
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedMysqlOp::Immediate(Err(E_INVARG.into()));
                };
                let generation = entry.generation;
                let options = entry.options.clone();
                entry.busy = true;
                entry.last_query_time = unix_now_secs();
                let job_id = state.next_job_id();

                AdmittedMysqlOp::Run(MysqlJob {
                    job_id,
                    kind: MysqlJobKind::Command {
                        conn_id,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Execute {
                            sql: final_sql,
                            options,
                            limits: ValueLimits {
                                json_max_depth,
                                max_string_concat,
                                max_list_value_bytes,
                                use_boolean_returns,
                            },
                            max_result_bytes,
                        },
                    },
                })
            }
            MysqlTaskOp::Ping { conn_id } => {
                let Some(entry) = state.connections.get_mut(&conn_id) else {
                    return AdmittedMysqlOp::Immediate(Ok(v_int(0)));
                };
                if entry.busy || !entry.connected || entry.closing {
                    return AdmittedMysqlOp::Immediate(Ok(v_int(2)));
                }
                let Some(cmd_tx) = entry.cmd_tx.clone() else {
                    return AdmittedMysqlOp::Immediate(Ok(v_int(0)));
                };
                let generation = entry.generation;
                entry.busy = true;
                let job_id = state.next_job_id();

                AdmittedMysqlOp::Run(MysqlJob {
                    job_id,
                    kind: MysqlJobKind::Command {
                        conn_id,
                        generation,
                        cmd_tx,
                        request: ConnRequest::Ping,
                    },
                })
            }
        }
    }

    /// Launch an admitted job outside the scheduler lifecycle lock.
    pub fn launch_job(self: &Arc<Self>, job: MysqlJob, callback: MysqlCompletionCallback) {
        let job_id = job.job_id;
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
                // Clean up entry busy state if a connect or command was short-circuited by test hook.
                match &job.kind {
                    MysqlJobKind::Connect {
                        conn_id,
                        generation,
                        ..
                    } => {
                        let mut state = self.state.lock();
                        if state
                            .connections
                            .get(conn_id)
                            .is_some_and(|e| e.generation == *generation)
                        {
                            if matches!(&outcome, Ok(v) if v.as_object() == Some(*conn_id)) {
                                if let Some(entry) = state.connections.get_mut(conn_id) {
                                    entry.connected = true;
                                    entry.busy = false;
                                }
                            } else {
                                state.connections.remove(conn_id);
                                state.maybe_return_auto_id(*conn_id);
                            }
                        }
                    }
                    MysqlJobKind::Command {
                        conn_id,
                        generation,
                        ..
                    } => {
                        let mut state = self.state.lock();
                        if let Some(entry) = state.connections.get_mut(conn_id)
                            && entry.generation == *generation
                        {
                            entry.busy = false;
                        }
                    }
                }
                guard.complete(outcome);
                return;
            }
        }

        match job.kind {
            MysqlJobKind::Connect {
                conn_id,
                generation,
                host,
                port,
                user,
                password,
                database,
                connect_timeout_secs,
                read_timeout_secs,
                write_timeout_secs,
                #[cfg(unix)]
                raw_fd,
            } => {
                let manager_weak = Arc::downgrade(self);
                let active_workers = self.active_workers.clone();
                let spawn_result = spawn_efficient("moor-mysql-conn", move || {
                    struct WorkerCountGuard(Arc<AtomicUsize>);
                    impl Drop for WorkerCountGuard {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    active_workers.fetch_add(1, Ordering::SeqCst);
                    let _count_guard = WorkerCountGuard(active_workers);

                    run_connection_thread(
                        manager_weak,
                        conn_id,
                        generation,
                        host,
                        port,
                        user,
                        password,
                        database,
                        connect_timeout_secs,
                        read_timeout_secs,
                        write_timeout_secs,
                        #[cfg(unix)]
                        raw_fd,
                        guard,
                    );
                });

                if let Err(err) = spawn_result {
                    {
                        let mut state = self.state.lock();
                        if state
                            .connections
                            .get(&conn_id)
                            .is_some_and(|e| e.generation == generation)
                        {
                            state.connections.remove(&conn_id);
                            state.maybe_return_auto_id(conn_id);
                        }
                    }
                    // Note: `guard` moved into the closure only if spawn succeeded; on Err,
                    // `spawn_efficient` returns the io::Error and drops the closure (which drops
                    // `guard` and fires the completion callback automatically).
                    tracing::error!(?err, "Could not spawn MySQL connection thread");
                }
            }
            MysqlJobKind::Command {
                conn_id,
                generation,
                cmd_tx,
                request,
            } => {
                let is_ping = matches!(request, ConnRequest::Ping);
                let is_execute = matches!(request, ConnRequest::Execute { .. });
                let cmd = ConnCommand { request, guard };
                if let Err(flume::SendError(cmd)) = cmd_tx.send(cmd) {
                    // Worker thread already exited; drop matching-generation entry and deliver
                    // the lost-connection result.
                    {
                        let mut state = self.state.lock();
                        if state
                            .connections
                            .get(&conn_id)
                            .is_some_and(|e| e.generation == generation)
                        {
                            state.connections.remove(&conn_id);
                        }
                    }
                    let outcome = if is_ping {
                        Ok(v_int(0))
                    } else if is_execute {
                        Ok(v_str("MySQL server has gone away"))
                    } else {
                        Ok(v_str("ERR: MySQL server has gone away"))
                    };
                    cmd.guard.complete(outcome);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn launched_job_count(&self) -> usize {
        self.launched_jobs.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_test_hook(&self, hook: Option<TestLaunchHook>) {
        *self.test_hook.lock() = hook;
    }

    /// Insert a synthetic idle connected handle backed by a custom channel for unit/scheduler
    /// tests that exercise admission races, handle-id reuse, and shutdown without a live server.
    #[cfg(test)]
    pub(crate) fn insert_test_connection(
        &self,
        id: Obj,
        cmd_tx: flume::Sender<ConnCommand>,
        no_backslash_escapes: bool,
    ) -> u64 {
        let mut state = self.state.lock();
        let generation = state.next_generation();
        let entry = MysqlConnEntry {
            generation,
            server: "127.0.0.1".to_string(),
            username: "test".to_string(),
            database: "test".to_string(),
            port: 3306,
            connect_time: unix_now_secs(),
            last_query_time: unix_now_secs(),
            last_insert_id: 0,
            server_version: 80000,
            no_backslash_escapes,
            options: MysqlConnectionOptions::default(),
            current: None,
            row_index: 0,
            pending: VecDeque::new(),
            connected: true,
            busy: false,
            closing: false,
            cmd_tx: Some(cmd_tx),
            #[cfg(unix)]
            raw_fd: Arc::new(Mutex::new(None)),
        };
        state.connections.insert(id, entry);
        generation
    }

    /// Insert a synthetic connecting handle (not yet connected, busy) for tests.
    #[cfg(test)]
    pub(crate) fn insert_test_connecting(&self, id: Obj) -> u64 {
        let mut state = self.state.lock();
        let generation = state.next_generation();
        let entry = MysqlConnEntry {
            generation,
            server: "127.0.0.1".to_string(),
            username: "test".to_string(),
            database: "test".to_string(),
            port: 3306,
            connect_time: 0,
            last_query_time: 0,
            last_insert_id: 0,
            server_version: 0,
            no_backslash_escapes: false,
            options: MysqlConnectionOptions::default(),
            current: None,
            row_index: 0,
            pending: VecDeque::new(),
            connected: false,
            busy: true,
            closing: false,
            cmd_tx: None,
            #[cfg(unix)]
            raw_fd: Arc::new(Mutex::new(None)),
        };
        state.connections.insert(id, entry);
        generation
    }

    #[cfg(test)]
    pub(crate) fn connection_busy(&self, id: Obj) -> Option<bool> {
        self.state.lock().connections.get(&id).map(|e| e.busy)
    }

    #[cfg(test)]
    pub(crate) fn connection_generation(&self, id: Obj) -> Option<u64> {
        self.state.lock().connections.get(&id).map(|e| e.generation)
    }
}

#[cfg(unix)]
fn shutdown_raw_fd(raw_fd: &Mutex<Option<RawFd>>) {
    let mut guard = raw_fd.lock();
    if let Some(fd) = guard.take() {
        // SAFETY: `fd` is owned by the connection's `mysql::Conn` which cannot be dropped
        // until the worker thread acquires this same `raw_fd` mutex and clears it.
        unsafe {
            libc::shutdown(fd, libc::SHUT_RDWR);
        }
    }
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
#[cfg(not(feature = "mysql"))]
fn run_connection_thread(
    manager_weak: Weak<MysqlManager>,
    conn_id: Obj,
    generation: u64,
    _host: String,
    _port: u16,
    _user: String,
    _password: RedactedPassword,
    _database: String,
    _connect_timeout_secs: u32,
    _read_timeout_secs: u32,
    _write_timeout_secs: u32,
    #[cfg(unix)] _raw_fd: Arc<Mutex<Option<RawFd>>>,
    guard: CompletionGuard,
) {
    if let Some(manager) = manager_weak.upgrade() {
        let mut state = manager.state.lock();
        if state
            .connections
            .get(&conn_id)
            .is_some_and(|e| e.generation == generation)
        {
            state.connections.remove(&conn_id);
            state.maybe_return_auto_id(conn_id);
        }
    }
    guard.complete(Err(E_PERM.msg("MySQL support is not compiled in")));
}

#[allow(clippy::too_many_arguments)]
#[cfg(feature = "mysql")]
fn run_connection_thread(
    manager_weak: Weak<MysqlManager>,
    conn_id: Obj,
    generation: u64,
    host: String,
    port: u16,
    user: String,
    password: RedactedPassword,
    database: String,
    connect_timeout_secs: u32,
    read_timeout_secs: u32,
    write_timeout_secs: u32,
    #[cfg(unix)] raw_fd: Arc<Mutex<Option<RawFd>>>,
    guard: CompletionGuard,
) {
    use mysql::{Conn, OptsBuilder};
    use std::time::Duration;

    #[cfg(unix)]
    use std::os::unix::io::AsRawFd;

    let mut builder = OptsBuilder::new()
        .ip_or_hostname(Some(host.as_str()))
        .tcp_port(if port == 0 { 3306 } else { port })
        .user(Some(user.as_str()))
        .pass(Some(password.as_str()))
        .db_name(if database.is_empty() {
            None
        } else {
            Some(database.as_str())
        })
        .prefer_socket(port == 0 && host == "localhost")
        .local_infile_handler(None)
        .tcp_keepalive_time_ms(Some(DEFAULT_TCP_KEEPALIVE_TIME_MS))
        .init(vec!["SET NAMES utf8mb4"]);

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        builder = builder
            .tcp_keepalive_probe_interval_secs(Some(DEFAULT_TCP_KEEPALIVE_PROBE_INTERVAL_SECS))
            .tcp_keepalive_probe_count(Some(DEFAULT_TCP_KEEPALIVE_PROBE_COUNT));
    }

    if connect_timeout_secs > 0 {
        builder =
            builder.tcp_connect_timeout(Some(Duration::from_secs(u64::from(connect_timeout_secs))));
    }
    if read_timeout_secs > 0 {
        builder = builder.read_timeout(Some(Duration::from_secs(u64::from(read_timeout_secs))));
    }
    if write_timeout_secs > 0 {
        builder = builder.write_timeout(Some(Duration::from_secs(u64::from(write_timeout_secs))));
    }

    let conn = match Conn::new(builder) {
        Ok(conn) => conn,
        Err(err) => {
            let err_str = format_connect_error(&err);
            if let Some(manager) = manager_weak.upgrade() {
                let mut state = manager.state.lock();
                if state
                    .connections
                    .get(&conn_id)
                    .is_some_and(|e| e.generation == generation)
                {
                    state.connections.remove(&conn_id);
                    state.maybe_return_auto_id(conn_id);
                }
            }
            guard.complete(Ok(v_string(err_str)));
            return;
        }
    };

    let (cmd_tx, cmd_rx) = flume::bounded::<ConnCommand>(1);
    let now = unix_now_secs();
    let (maj, min, patch) = conn.server_version();
    let server_version = i64::from(maj) * 10_000 + i64::from(min) * 100 + i64::from(patch);
    let no_backslash_escapes = conn.no_backslash_escape();

    let installed = if let Some(manager) = manager_weak.upgrade() {
        let mut state = manager.state.lock();
        if let Some(entry) = state.connections.get_mut(&conn_id)
            && entry.generation == generation
            && !entry.closing
        {
            #[cfg(unix)]
            {
                *raw_fd.lock() = Some(conn.as_raw_fd());
            }
            entry.connect_time = now;
            entry.last_query_time = now;
            entry.server_version = server_version;
            entry.no_backslash_escapes = no_backslash_escapes;
            entry.connected = true;
            entry.busy = false;
            entry.cmd_tx = Some(cmd_tx);
            true
        } else {
            false
        }
    } else {
        false
    };

    if !installed {
        // Connection was force-closed or manager dropped while connecting.
        drop(conn);
        guard.complete(Err(E_INVARG.msg("MySQL connection closed")));
        return;
    }

    guard.complete(Ok(v_obj(conn_id)));

    // Guard ensuring `raw_fd` is cleared BEFORE `conn` drops on every exit path (including panic).
    #[cfg(unix)]
    struct ClearFdBeforeDrop {
        raw_fd: Arc<Mutex<Option<RawFd>>>,
        conn: Option<Conn>,
    }
    #[cfg(unix)]
    impl Drop for ClearFdBeforeDrop {
        fn drop(&mut self) {
            *self.raw_fd.lock() = None;
            self.conn.take();
        }
    }

    #[cfg(unix)]
    let mut conn_holder = ClearFdBeforeDrop {
        raw_fd: raw_fd.clone(),
        conn: Some(conn),
    };
    #[cfg(not(unix))]
    let mut conn_holder = Some(conn);

    while let Ok(cmd) = cmd_rx.recv() {
        #[cfg(unix)]
        let conn_ref = conn_holder.conn.as_mut().expect("conn active in loop");
        #[cfg(not(unix))]
        let conn_ref = conn_holder.as_mut().expect("conn active in loop");

        let (result, dead) = match cmd.request {
            ConnRequest::Query {
                sql,
                max_result_bytes,
            } => {
                let (mut outcomes, last_insert_id, dead) =
                    run_statements(conn_ref, &sql, max_result_bytes);
                let no_bs = conn_ref.no_backslash_escape();

                let first = if outcomes.is_empty() {
                    MysqlOutcome::default()
                } else {
                    outcomes.remove(0)
                };
                let value = outcome_value(&first);

                let should_exit = if let Some(manager) = manager_weak.upgrade() {
                    let mut state = manager.state.lock();
                    if let Some(entry) = state.connections.get_mut(&conn_id)
                        && entry.generation == generation
                    {
                        if let Some(id) = last_insert_id {
                            entry.last_insert_id = id;
                        }
                        entry.no_backslash_escapes = no_bs;
                        if first.has_result_set && !first.rows.is_empty() {
                            entry.current = Some(first);
                            entry.row_index = 0;
                        } else {
                            entry.current = None;
                            entry.row_index = 0;
                        }
                        for o in outcomes {
                            entry.pending.push_back(o);
                        }
                        entry.busy = false;
                        if dead || entry.closing {
                            state.connections.remove(&conn_id);
                            true
                        } else {
                            false
                        }
                    } else {
                        true
                    }
                } else {
                    true
                };

                (Ok(value), dead || should_exit)
            }
            ConnRequest::Execute {
                sql,
                options,
                limits,
                max_result_bytes,
            } => {
                let (outcomes, last_insert_id, dead) =
                    run_statements(conn_ref, &sql, max_result_bytes);
                let no_bs = conn_ref.no_backslash_escape();

                let value = match outcomes.last() {
                    None => v_int(0),
                    Some(last) if last.failed => v_string(last.error.clone()),
                    Some(last) if !last.has_result_set => v_int(last.affected as i64),
                    Some(last) => build_execute_rows(last, &options, limits),
                };

                let should_exit = if let Some(manager) = manager_weak.upgrade() {
                    let mut state = manager.state.lock();
                    if let Some(entry) = state.connections.get_mut(&conn_id)
                        && entry.generation == generation
                    {
                        if let Some(id) = last_insert_id {
                            entry.last_insert_id = id;
                        }
                        entry.no_backslash_escapes = no_bs;
                        entry.busy = false;
                        if dead || entry.closing {
                            state.connections.remove(&conn_id);
                            true
                        } else {
                            false
                        }
                    } else {
                        true
                    }
                } else {
                    true
                };

                (Ok(value), dead || should_exit)
            }
            ConnRequest::Ping => {
                let ping_ok = conn_ref.ping().is_ok();
                let (ret_val, should_exit) = if let Some(manager) = manager_weak.upgrade() {
                    let mut state = manager.state.lock();
                    if let Some(entry) = state.connections.get_mut(&conn_id)
                        && entry.generation == generation
                    {
                        entry.busy = false;
                        if !ping_ok || entry.closing {
                            state.connections.remove(&conn_id);
                            (v_int(0), true)
                        } else {
                            let code = if entry.current.is_some() { 2 } else { 1 };
                            (v_int(code), false)
                        }
                    } else {
                        (v_int(0), true)
                    }
                } else {
                    (v_int(0), true)
                };
                (Ok(ret_val), !ping_ok || should_exit)
            }
        };

        if dead {
            // Clear `raw_fd` and drop `Conn` before invoking completion callback so any
            // subsequently spawned connection sees a clean state and lock order is preserved.
            #[cfg(unix)]
            {
                *conn_holder.raw_fd.lock() = None;
                conn_holder.conn.take();
            }
            #[cfg(not(unix))]
            {
                conn_holder.take();
            }
            cmd.guard.complete(result);
            return;
        }

        cmd.guard.complete(result);
    }
    // Channel disconnected (idle close or manager dropped): `conn_holder` drops cleanly here,
    // clearing `raw_fd` before dropping `Conn`.
}

#[cfg(feature = "mysql")]
fn format_connect_error(err: &mysql::Error) -> String {
    match err {
        mysql::Error::MySqlError(my_err) => format!("Error {} ({})", my_err.code, my_err.message),
        other => format!("Error 2002 ({other})"),
    }
}

#[cfg(feature = "mysql")]
fn format_query_error(err: &mysql::Error) -> String {
    match err {
        mysql::Error::MySqlError(my_err) => my_err.message.clone(),
        other => other.to_string(),
    }
}

#[cfg(feature = "mysql")]
fn is_connection_lost(err: &mysql::Error) -> bool {
    match err {
        mysql::Error::IoError(_) | mysql::Error::CodecError(_) | mysql::Error::DriverError(_) => {
            true
        }
        mysql::Error::MySqlError(my_err) => my_err.code == 2006 || my_err.code == 2013,
        _ => false,
    }
}

#[cfg(feature = "mysql")]
fn column_from_mysql(col: &mysql::Column) -> MysqlColumn {
    use mysql::consts::{ColumnFlags, ColumnType};

    let ty = col.column_type();
    let flags = col.flags();
    let is_numeric = flags.contains(ColumnFlags::NUM_FLAG)
        || matches!(
            ty,
            ColumnType::MYSQL_TYPE_DECIMAL
                | ColumnType::MYSQL_TYPE_TINY
                | ColumnType::MYSQL_TYPE_SHORT
                | ColumnType::MYSQL_TYPE_LONG
                | ColumnType::MYSQL_TYPE_FLOAT
                | ColumnType::MYSQL_TYPE_DOUBLE
                | ColumnType::MYSQL_TYPE_LONGLONG
                | ColumnType::MYSQL_TYPE_INT24
                | ColumnType::MYSQL_TYPE_YEAR
                | ColumnType::MYSQL_TYPE_NEWDECIMAL
        );
    let is_float_or_decimal = matches!(
        ty,
        ColumnType::MYSQL_TYPE_FLOAT
            | ColumnType::MYSQL_TYPE_DOUBLE
            | ColumnType::MYSQL_TYPE_DECIMAL
            | ColumnType::MYSQL_TYPE_NEWDECIMAL
    );
    let is_string_type = matches!(
        ty,
        ColumnType::MYSQL_TYPE_STRING
            | ColumnType::MYSQL_TYPE_VAR_STRING
            | ColumnType::MYSQL_TYPE_VARCHAR
            | ColumnType::MYSQL_TYPE_TINY_BLOB
            | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
            | ColumnType::MYSQL_TYPE_LONG_BLOB
            | ColumnType::MYSQL_TYPE_BLOB
            | ColumnType::MYSQL_TYPE_BIT
            | ColumnType::MYSQL_TYPE_GEOMETRY
    );
    let is_json = matches!(ty, ColumnType::MYSQL_TYPE_JSON);
    let is_json_candidate = matches!(
        ty,
        ColumnType::MYSQL_TYPE_TINY_BLOB
            | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
            | ColumnType::MYSQL_TYPE_LONG_BLOB
            | ColumnType::MYSQL_TYPE_BLOB
            | ColumnType::MYSQL_TYPE_JSON
    );

    MysqlColumn {
        name: col.name_str().into_owned(),
        is_numeric,
        is_float_or_decimal,
        is_string_type,
        is_json,
        is_json_candidate,
        charset: col.character_set(),
    }
}

#[cfg(feature = "mysql")]
fn run_statements(
    conn: &mut mysql::Conn,
    sql: &str,
    max_result_bytes: usize,
) -> (Vec<MysqlOutcome>, Option<u64>, bool) {
    use mysql::prelude::Queryable;

    let mut outcomes = Vec::new();
    let mut last_insert_id = None;
    let mut dead = false;
    let mut total_buffered_bytes: usize = 0;

    let mut query_result = match conn.query_iter(sql) {
        Ok(qr) => qr,
        Err(err) => {
            dead = is_connection_lost(&err);
            outcomes.push(MysqlOutcome::failure(format_query_error(&err)));
            return (outcomes, last_insert_id, dead);
        }
    };

    let mut exceeded_limit = false;

    while let Some(mut rs) = query_result.iter() {
        let cols: Vec<MysqlColumn> = rs
            .columns()
            .as_ref()
            .iter()
            .map(column_from_mysql)
            .collect();
        let affected = rs.affected_rows();
        let insert_id = rs.last_insert_id();

        if exceeded_limit {
            // Drain remaining packets so the wire stream stays synchronized.
            for row_res in rs.by_ref() {
                if let Err(err) = row_res {
                    if is_connection_lost(&err) {
                        dead = true;
                    }
                    break;
                }
            }
            if dead {
                break;
            }
            continue;
        }

        let mut outcome = MysqlOutcome {
            has_result_set: !cols.is_empty(),
            columns: cols,
            rows: Vec::new(),
            affected,
            failed: false,
            error: String::new(),
        };

        if !outcome.has_result_set
            && let Some(id) = insert_id
        {
            last_insert_id = Some(id);
        }

        for row_res in rs.by_ref() {
            match row_res {
                Ok(row) => {
                    if exceeded_limit {
                        continue;
                    }
                    let values = row.unwrap();
                    let mut raw_row = Vec::with_capacity(values.len());
                    for val in values {
                        match val {
                            mysql::Value::NULL => raw_row.push(None),
                            mysql::Value::Bytes(bytes) => {
                                total_buffered_bytes =
                                    total_buffered_bytes.saturating_add(bytes.len());
                                raw_row.push(Some(bytes));
                            }
                            other => {
                                let bytes = other.as_sql(true).into_bytes();
                                total_buffered_bytes =
                                    total_buffered_bytes.saturating_add(bytes.len());
                                raw_row.push(Some(bytes));
                            }
                        }
                    }
                    if max_result_bytes > 0 && total_buffered_bytes > max_result_bytes {
                        exceeded_limit = true;
                        outcome = MysqlOutcome::failure("Result too large");
                        // Continue draining remaining rows of this result set so the wire
                        // protocol remains in sync.
                        continue;
                    }
                    outcome.rows.push(raw_row);
                }
                Err(err) => {
                    dead = is_connection_lost(&err);
                    outcome = MysqlOutcome::failure(format_query_error(&err));
                    break;
                }
            }
        }

        let failed = outcome.failed;
        outcomes.push(outcome);
        if failed && !exceeded_limit {
            break;
        }
        if dead {
            break;
        }
    }

    if outcomes.is_empty() {
        outcomes.push(MysqlOutcome::default());
    }

    (outcomes, last_insert_id, dead)
}

/// Convert a statement outcome into the return value of `mysql_query()` / multi-statement
/// `mysql_next_row()`.
pub fn outcome_value(o: &MysqlOutcome) -> Var {
    if o.failed {
        return v_string(format!("ERR: {}", o.error));
    }
    if o.has_result_set {
        return if o.rows.is_empty() {
            v_err(E_NONE)
        } else {
            v_int(o.rows.len() as i64)
        };
    }
    v_string(format!("{} rows affected.", o.affected))
}

#[cfg(feature = "mysql")]
fn build_execute_rows(
    outcome: &MysqlOutcome,
    options: &MysqlConnectionOptions,
    limits: ValueLimits,
) -> Var {
    let mut rows = Vec::with_capacity(outcome.rows.len());
    let mut total_bytes: usize = 0;

    for raw_row in &outcome.rows {
        let Some(row_var) = row_value(&outcome.columns, raw_row, options, limits) else {
            return v_str("Result too large");
        };
        total_bytes = total_bytes.saturating_add(row_var.size_bytes());
        if limits.max_list_value_bytes > 0 && total_bytes > limits.max_list_value_bytes {
            return v_str("Result too large");
        }
        rows.push(row_var);
    }

    v_list(&rows)
}

/**** options & status maps ****/

/// Apply recognized entries from a MOO map to `MysqlConnectionOptions`.
/// Unrecognized keys or values are silently ignored, matching ToastStunt.
pub fn apply_options_map(opts: &mut MysqlConnectionOptions, map: &Map) {
    for (key, value) in map.iter() {
        let Some(k) = key.as_string() else {
            continue;
        };
        let Some(v) = value.as_string() else {
            continue;
        };
        if k.eq_ignore_ascii_case("auto-json") {
            if v.eq_ignore_ascii_case("yes") {
                opts.auto_json = true;
            } else if v.eq_ignore_ascii_case("no") {
                opts.auto_json = false;
            }
        } else if k.eq_ignore_ascii_case("json-mode") {
            if v.eq_ignore_ascii_case("embedded-types") {
                opts.json_embedded_types = true;
            } else if v.eq_ignore_ascii_case("common-subset") {
                opts.json_embedded_types = false;
            }
        } else if k.eq_ignore_ascii_case("row-type") {
            if v.eq_ignore_ascii_case("key-value-pair") {
                opts.row_type_list = false;
            } else if v.eq_ignore_ascii_case("value-list") {
                opts.row_type_list = true;
            }
        } else if k.eq_ignore_ascii_case("convert-types") {
            if v.eq_ignore_ascii_case("yes") {
                opts.convert_types = true;
            } else if v.eq_ignore_ascii_case("no") {
                opts.convert_types = false;
            }
        } else if k.eq_ignore_ascii_case("legacy") {
            if v.eq_ignore_ascii_case("yes") {
                opts.legacy = true;
            } else if v.eq_ignore_ascii_case("no") {
                opts.legacy = false;
            }
        }
    }
}

fn render_connection_vars(entry: &MysqlConnEntry, only_options: bool) -> Var {
    let o = &entry.options;
    let mut pairs = vec![
        (v_str("hostname"), v_str(&entry.server)),
        (
            v_str("port"),
            if entry.port == 0 {
                v_str("default")
            } else {
                v_int(i64::from(entry.port))
            },
        ),
        (v_str("username"), v_str(&entry.username)),
        (v_str("database"), v_str(&entry.database)),
        (
            v_str("auto-json"),
            v_str(if o.auto_json { "yes" } else { "no" }),
        ),
        (
            v_str("row-type"),
            v_str(if o.row_type_list {
                "value-list"
            } else {
                "key-value-pair"
            }),
        ),
        (
            v_str("json-mode"),
            v_str(if o.json_embedded_types {
                "embedded-types"
            } else {
                "common-subset"
            }),
        ),
        (
            v_str("convert-types"),
            v_str(if o.convert_types { "yes" } else { "no" }),
        ),
        (v_str("legacy"), v_str(if o.legacy { "yes" } else { "no" })),
    ];

    if !only_options {
        pairs.push((v_str("connect_time"), v_int(entry.connect_time)));
        pairs.push((v_str("last_query_time"), v_int(entry.last_query_time)));
        pairs.push((v_str("server_version"), v_int(entry.server_version)));
        pairs.push((v_str("busy"), v_int(if entry.busy { 1 } else { 0 })));
        if !entry.busy {
            pairs.push((v_str("last_insert_id"), v_int(entry.last_insert_id as i64)));
        }
    }

    v_map(&pairs)
}

/**** value conversion ****/

/// Convert raw text bytes to a MOO `STR` (or `BINARY` if non-UTF-8 in non-legacy mode).
pub fn text_value(bytes: &[u8], opt: &MysqlConnectionOptions) -> Var {
    if opt.legacy {
        // Cut at first NUL, replace '\n' with '\t', lossy UTF-8 so result is always a valid STR.
        let truncated = bytes.split(|&b| b == 0).next().unwrap_or(&[]);
        let replaced: Vec<u8> = truncated
            .iter()
            .map(|&b| {
                if b == b'\n' {
                    MOOSQL_SANITIZED_NEWLINE
                } else {
                    b
                }
            })
            .collect();
        return match String::from_utf8(replaced) {
            Ok(s) => v_string(s),
            Err(e) => v_string(String::from_utf8_lossy(e.as_bytes()).into_owned()),
        };
    }

    match std::str::from_utf8(bytes) {
        Ok(s) => v_str(s),
        Err(_) => v_binary(bytes.to_vec()),
    }
}

/// Convert one column cell into a MOO `Var`. Returns `None` if the cell exceeds
/// `limits.max_string_concat`.
pub fn column_value(
    col: &MysqlColumn,
    cell: Option<&[u8]>,
    opt: &MysqlConnectionOptions,
    limits: ValueLimits,
) -> Option<Var> {
    let Some(bytes) = cell else {
        return Some(if opt.legacy { v_str("") } else { v_err(E_NONE) });
    };

    if limits.max_string_concat > 0 && bytes.len() > limits.max_string_concat {
        return None;
    }

    if col.is_numeric && opt.convert_types {
        if let Ok(s) = std::str::from_utf8(bytes) {
            if col.is_float_or_decimal {
                if let Ok(d) = s.parse::<f64>()
                    && d.is_finite()
                {
                    return Some(v_float(d));
                }
            } else {
                if let Ok(n) = s.parse::<i64>() {
                    return Some(v_int(n));
                }
                if let Ok(d) = s.parse::<f64>()
                    && d.is_finite()
                {
                    return Some(v_float(d));
                }
            }
        }
        return Some(text_value(bytes, opt));
    }

    if opt.auto_json
        && col.is_json_candidate
        && let Some(parsed) = parse_toast_json(
            bytes,
            opt.json_embedded_types,
            limits.json_max_depth,
            limits.use_boolean_returns,
        )
    {
        return Some(parsed);
    }

    if !opt.legacy && col.charset == MYSQL_BINARY_CHARSET && col.is_string_type && !col.is_json {
        return Some(v_binary(bytes.to_vec()));
    }

    Some(text_value(bytes, opt))
}

/// Convert a row of raw cells into a MOO `MAP` or `LIST`. Returns `None` if any cell exceeds
/// `limits.max_string_concat`.
pub fn row_value(
    columns: &[MysqlColumn],
    row: &[Option<Vec<u8>>],
    opt: &MysqlConnectionOptions,
    limits: ValueLimits,
) -> Option<Var> {
    if row.len() < columns.len() {
        return None;
    }
    if opt.row_type_list {
        let mut items = Vec::with_capacity(columns.len());
        for (col, cell) in columns.iter().zip(row.iter()) {
            items.push(column_value(col, cell.as_deref(), opt, limits)?);
        }
        Some(v_list(&items))
    } else {
        let mut pairs = Vec::with_capacity(columns.len());
        for (col, cell) in columns.iter().zip(row.iter()) {
            let val = column_value(col, cell.as_deref(), opt, limits)?;
            pairs.push((v_str(&col.name), val));
        }
        Some(v_map(&pairs))
    }
}

/**** ToastStunt-compatible auto-json parser ****/

/// Parse JSON bytes into a MOO `Var` following ToastStunt's `parse_json` semantics
/// (`common-subset` and `embedded-types`, JSON `null` -> `E_NONE`, rejecting duplicate or
/// case-colliding object keys and nesting deeper than `max_depth`).
pub fn parse_toast_json(
    bytes: &[u8],
    embedded_types: bool,
    max_depth: usize,
    use_boolean_returns: bool,
) -> Option<Var> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut de = serde_json::Deserializer::from_str(text);
    let seed = ToastJsonSeed {
        embedded_types,
        depth: 0,
        max_depth,
        use_boolean_returns,
    };
    let val = seed.deserialize(&mut de).ok()?;
    de.end().ok()?;
    Some(val)
}

#[derive(Clone, Copy)]
struct ToastJsonSeed {
    embedded_types: bool,
    depth: usize,
    max_depth: usize,
    use_boolean_returns: bool,
}

impl<'de> DeserializeSeed<'de> for ToastJsonSeed {
    type Value = Var;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ToastJsonSeed {
    type Value = Var;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a valid JSON value")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(v_err(E_NONE))
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(if self.use_boolean_returns {
            v_bool(v)
        } else {
            v_bool_int(v)
        })
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(v_int(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        if let Ok(i) = i64::try_from(v) {
            Ok(v_int(i))
        } else {
            Ok(v_float(v as f64))
        }
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        if v.is_finite() {
            Ok(v_float(v))
        } else {
            Err(E::custom("non-finite float"))
        }
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(decode_json_string(v, self.embedded_types))
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("JSON max parse depth exceeded"));
        }
        let child = ToastJsonSeed {
            depth: self.depth + 1,
            ..self
        };
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(child)? {
            items.push(item);
        }
        Ok(v_list(&items))
    }

    fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("JSON max parse depth exceeded"));
        }
        let child = ToastJsonSeed {
            depth: self.depth + 1,
            ..self
        };
        // Use BTreeMap<Var, Var> so duplicate and case-colliding keys (matching MOO's Var Ord)
        // are detected and rejected, matching ToastStunt's handle_end_map().
        let mut map = BTreeMap::new();
        while let Some((k, v)) = access.next_entry_seed(child, child)? {
            if map.insert(k, v).is_some() {
                return Err(de::Error::custom("duplicate JSON object key"));
            }
        }
        let pairs: Vec<(Var, Var)> = map.into_iter().collect();
        Ok(v_map(&pairs))
    }
}

fn decode_json_string(s: &str, embedded_types: bool) -> Var {
    if !embedded_types {
        return v_str(s);
    }

    if let Some(payload) = s.strip_suffix("|bytes") {
        return match BASE64_STANDARD.decode(payload) {
            Ok(raw) => v_binary(raw),
            Err(_) => v_str(s),
        };
    }
    if let Some(payload) = s.strip_suffix("|obj") {
        let num_str = payload.strip_prefix('#').unwrap_or(payload);
        let id = parse_c_i64_prefix(num_str) as i32;
        return v_objid(id);
    }
    if let Some(payload) = s.strip_suffix("|int") {
        return v_int(parse_c_i64_prefix(payload));
    }
    if let Some(payload) = s.strip_suffix("|float") {
        let f = parse_c_f64_prefix(payload);
        return v_float(f);
    }
    if let Some(payload) = s.strip_suffix("|err") {
        let err = parse_standard_error(payload).unwrap_or(E_NONE);
        return v_err(err);
    }
    if let Some(payload) = s.strip_suffix("|str") {
        return v_str(payload);
    }
    if let Some(payload) = s.strip_suffix("|bool") {
        return v_bool(payload == "true");
    }
    // `|color` has no corresponding type in mooR; keep the original string.
    v_str(s)
}

fn parse_standard_error(s: &str) -> Option<ErrorCode> {
    if s.contains('\0') {
        return None;
    }
    match ErrorCode::parse_str(s)? {
        ErrorCode::ErrCustom(_) => None,
        code => Some(code),
    }
}

fn parse_c_i64_prefix(s: &str) -> i64 {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    let mut end = 0;
    if end < bytes.len() && (bytes[end] == b'+' || bytes[end] == b'-') {
        end += 1;
    }
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    trimmed[..end].parse::<i64>().unwrap_or(0)
}

fn parse_c_f64_prefix(s: &str) -> f64 {
    let trimmed = s.trim_start();
    if let Ok(f) = trimmed.parse::<f64>()
        && f.is_finite()
    {
        return f;
    }
    0.0
}

/**** SQL escaping & `?` parameter validation/substitution ****/

/// Escape `text` for use inside a single-quoted MySQL string literal.
///
/// Connections always use `utf8mb4`, where multi-byte sequences never contain ASCII bytes
/// (`0x00..=0x7F`), so byte-level ASCII escaping is immune to multi-byte backslash injection.
/// When `no_backslash_escapes` is true (`SERVER_STATUS_NO_BACKSLASH_ESCAPES`), single quotes are
/// doubled instead of backslash-escaped.
pub fn escape_sql_string(text: &str, no_backslash_escapes: bool) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    if no_backslash_escapes {
        for ch in text.chars() {
            if ch == '\'' {
                out.push_str("''");
            } else {
                out.push(ch);
            }
        }
        return out;
    }
    for ch in text.chars() {
        match ch {
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            '\x1a' => out.push_str("\\Z"),
            other => out.push(other),
        }
    }
    out
}

enum SqlPiece<'a> {
    Text(&'a str),
    Placeholder,
}

/// Shared SQL scanner that walks `sql`, emitting raw text slices and unquoted `?` placeholder
/// events while skipping string literals (`'...'`, `"..."`), quoted identifiers (`` `...` ``),
/// and SQL comments (`-- ...`, `#...`, `/* ... */`).
fn scan_sql<'a, F>(sql: &'a str, mut on_piece: F) -> Result<(), Error>
where
    F: FnMut(SqlPiece<'a>) -> Result<(), Error>,
{
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut chunk_start = 0;

    while i < len {
        let ch = bytes[i];
        if ch == b'\'' || ch == b'"' || ch == b'`' {
            let mut q = i + 1;
            while q < len {
                if (bytes[q] == b'\\' && ch != b'`' && q + 1 < len)
                    || (bytes[q] == ch && q + 1 < len && bytes[q + 1] == ch)
                {
                    q += 2;
                } else if bytes[q] == ch {
                    q += 1;
                    break;
                } else {
                    q += 1;
                }
            }
            i = q;
        } else if (ch == b'-'
            && i + 1 < len
            && bytes[i + 1] == b'-'
            && (i + 2 == len || bytes[i + 2] <= b' '))
            || ch == b'#'
        {
            let mut q = i + 1;
            while q < len && bytes[q] != b'\n' {
                q += 1;
            }
            if q < len {
                q += 1;
            }
            i = q;
        } else if ch == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let mut q = i + 2;
            while q + 1 < len && !(bytes[q] == b'*' && bytes[q + 1] == b'/') {
                q += 1;
            }
            i = if q + 1 < len { q + 2 } else { len };
        } else if ch == b'?' {
            if chunk_start < i {
                on_piece(SqlPiece::Text(&sql[chunk_start..i]))?;
            }
            on_piece(SqlPiece::Placeholder)?;
            i += 1;
            chunk_start = i;
        } else {
            i += 1;
        }
    }

    if chunk_start < len {
        on_piece(SqlPiece::Text(&sql[chunk_start..len]))?;
    }
    Ok(())
}

/// Validate parameter count and types before committing a MOO transaction (no escaping performed).
pub fn check_params(sql: &str, params: &[Var]) -> Result<(), Error> {
    let mut next = 0;
    scan_sql(sql, |piece| match piece {
        SqlPiece::Text(_) => Ok(()),
        SqlPiece::Placeholder => {
            if next >= params.len() {
                return Err(E_INVARG.msg("Wrong number of parameters"));
            }
            validate_param_value(&params[next])?;
            next += 1;
            Ok(())
        }
    })?;
    if next != params.len() {
        return Err(E_INVARG.msg("Wrong number of parameters"));
    }
    Ok(())
}

fn validate_param_value(v: &Var) -> Result<(), Error> {
    match v.variant() {
        Variant::Int(_) | Variant::Bool(_) | Variant::Str(_) | Variant::Binary(_) => Ok(()),
        Variant::Obj(o) => {
            if o.is_uuobjid() || o.is_anonymous() {
                Err(E_TYPE.msg("Unsupported parameter type"))
            } else {
                Ok(())
            }
        }
        Variant::Float(f) => validate_finite_float(f),
        Variant::Err(e) if e.err_type() == E_NONE => Ok(()),
        _ => Err(E_TYPE.msg("Unsupported parameter type")),
    }
}

fn validate_finite_float(f: f64) -> Result<(), Error> {
    if f.is_finite() {
        Ok(())
    } else {
        Err(E_INVARG.msg("Parameter is not a finite number"))
    }
}

/// Substitute `?` placeholders in `sql` with SQL literals for `params` using the connection's
/// current `no_backslash_escapes` mode. Called inside `admit()` under the manager lock.
pub fn substitute_params(
    sql: &str,
    params: &[Var],
    no_backslash_escapes: bool,
) -> Result<String, Error> {
    let mut out = String::with_capacity(sql.len() + 16 * params.len());
    let mut next = 0;

    scan_sql(sql, |piece| match piece {
        SqlPiece::Text(slice) => {
            out.push_str(slice);
            Ok(())
        }
        SqlPiece::Placeholder => {
            if next >= params.len() {
                return Err(E_INVARG.msg("Wrong number of parameters"));
            }
            append_param_literal(&mut out, &params[next], no_backslash_escapes)?;
            next += 1;
            Ok(())
        }
    })?;

    if next != params.len() {
        return Err(E_INVARG.msg("Wrong number of parameters"));
    }

    Ok(out)
}

fn append_param_literal(
    out: &mut String,
    v: &Var,
    no_backslash_escapes: bool,
) -> Result<(), Error> {
    match v.variant() {
        Variant::Int(n) => {
            use std::fmt::Write;
            let _ = write!(out, "{n}");
        }
        Variant::Obj(o) => {
            if o.is_uuobjid() || o.is_anonymous() {
                return Err(E_TYPE.msg("Unsupported parameter type"));
            }
            use std::fmt::Write;
            let _ = write!(out, "{}", o.id().0);
        }
        Variant::Bool(b) => out.push_str(if b { "1" } else { "0" }),
        Variant::Float(f) => {
            if !f.is_finite() {
                return Err(E_INVARG.msg("Parameter is not a finite number"));
            }
            let formatted = format_double_literal(f);
            out.push_str(&formatted);
        }
        Variant::Str(s) => {
            out.push('\'');
            out.push_str(&escape_sql_string(s.as_str(), no_backslash_escapes));
            out.push('\'');
        }
        Variant::Binary(b) => {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push_str("X'");
            for &byte in b.as_bytes() {
                out.push(HEX[(byte >> 4) as usize] as char);
                out.push(HEX[(byte & 0x0f) as usize] as char);
            }
            out.push('\'');
        }
        Variant::Err(e) if e.err_type() == E_NONE => out.push_str("NULL"),
        _ => return Err(E_TYPE.msg("Unsupported parameter type")),
    }
    Ok(())
}

/// Format a finite `f64` as a MySQL `DOUBLE` literal (always containing `e` so MySQL does not
/// interpret it as `DECIMAL`).
fn format_double_literal(f: f64) -> String {
    let s = format!("{f:.17e}");
    // Use compact decimal form if standard `format!("{f}")` has no exponent, appending `e0`.
    let compact = format!("{f}");
    if compact.contains(['e', 'E']) {
        compact
    } else if compact.parse::<f64>().ok() == Some(f) {
        format!("{compact}e0")
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moor_var::{AnonymousObjid, UuObjid, v_list};

    fn text_col(name: &str) -> MysqlColumn {
        MysqlColumn {
            name: name.to_string(),
            is_numeric: false,
            is_float_or_decimal: false,
            is_string_type: true,
            is_json: false,
            is_json_candidate: true,
            charset: 45, // utf8mb4
        }
    }

    fn blob_col(name: &str) -> MysqlColumn {
        MysqlColumn {
            name: name.to_string(),
            is_numeric: false,
            is_float_or_decimal: false,
            is_string_type: true,
            is_json: false,
            is_json_candidate: true,
            charset: MYSQL_BINARY_CHARSET,
        }
    }

    fn int_col(name: &str) -> MysqlColumn {
        MysqlColumn {
            name: name.to_string(),
            is_numeric: true,
            is_float_or_decimal: false,
            is_string_type: false,
            is_json: false,
            is_json_candidate: false,
            charset: MYSQL_BINARY_CHARSET,
        }
    }

    fn float_col(name: &str) -> MysqlColumn {
        MysqlColumn {
            name: name.to_string(),
            is_numeric: true,
            is_float_or_decimal: true,
            is_string_type: false,
            is_json: false,
            is_json_candidate: false,
            charset: MYSQL_BINARY_CHARSET,
        }
    }

    #[test]
    fn escape_sql_string_standard_and_no_backslash() {
        assert_eq!(escape_sql_string("it's", false), "it\\'s");
        assert_eq!(escape_sql_string("a\\b", false), "a\\\\b");
        assert_eq!(
            escape_sql_string("a\0b\nc\rd\"e\x1af", false),
            "a\\0b\\nc\\rd\\\"e\\Zf"
        );
        assert_eq!(escape_sql_string("it's\\ok", true), "it''s\\ok");
    }

    #[test]
    fn substitute_params_skips_literals_identifiers_and_comments() {
        let sql = "SELECT '?' AS a, \"?\" AS b, ? AS c -- ?\n, `x?`.y /* ? */ # ?\n, ? AS d";
        let params = vec![v_str("q"), v_int(7)];
        check_params(sql, &params).unwrap();
        let out = substitute_params(sql, &params, false).unwrap();
        assert_eq!(
            out,
            "SELECT '?' AS a, \"?\" AS b, 'q' AS c -- ?\n, `x?`.y /* ? */ # ?\n, 7 AS d"
        );
    }

    #[test]
    fn substitute_params_handles_all_supported_types() {
        let sql = "VALUES (?, ?, ?, ?, ?, ?, ?)";
        let params = vec![
            v_int(9_223_372_036_854_775_807),
            v_objid(42),
            v_bool(true),
            v_float(2.5),
            v_str("h\u{e9}\nl'o\0x\"\\"),
            v_binary(vec![0x00, 0xff, b'\'']),
            v_err(E_NONE),
        ];
        check_params(sql, &params).unwrap();
        let out = substitute_params(sql, &params, false).unwrap();
        assert_eq!(
            out,
            "VALUES (9223372036854775807, 42, 1, 2.5e0, 'h\u{e9}\\nl\\'o\\0x\\\"\\\\', X'00FF27', NULL)"
        );

        let out_nbs = substitute_params("SELECT ?", &[v_str("a'b\\c")], true).unwrap();
        assert_eq!(out_nbs, "SELECT 'a''b\\c'");
    }

    #[test]
    fn substitute_params_rejects_bad_counts_and_types() {
        assert_eq!(
            check_params("SELECT ?, ?", &[v_int(1)])
                .unwrap_err()
                .err_type(),
            E_INVARG
        );
        assert_eq!(
            check_params("SELECT ?", &[v_int(1), v_int(2)])
                .unwrap_err()
                .err_type(),
            E_INVARG
        );
        assert_eq!(
            check_params("SELECT ?", &[v_list(&[])])
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
        assert_eq!(
            check_params("SELECT ?", &[v_err(E_PERM)])
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
        assert_eq!(
            validate_finite_float(f64::NAN).unwrap_err().err_type(),
            E_INVARG
        );
        assert_eq!(
            validate_finite_float(f64::INFINITY).unwrap_err().err_type(),
            E_INVARG
        );
        let uu = Obj::mk_uuobjid(UuObjid::new(1, 2, 3));
        assert_eq!(
            check_params("SELECT ?", &[v_obj(uu)])
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
        let anon = Obj::mk_anonymous(AnonymousObjid::new(1, 2, 3));
        assert_eq!(
            check_params("SELECT ?", &[v_obj(anon)])
                .unwrap_err()
                .err_type(),
            E_TYPE
        );
    }

    #[test]
    fn column_value_normal_and_legacy_modes() {
        let opt = MysqlConnectionOptions::default();
        let limits = ValueLimits::default();

        // Normal mode: NULL -> E_NONE, newlines & NULs preserved, binary -> TYPE_BINARY
        assert_eq!(
            column_value(&text_col("t"), None, &opt, limits),
            Some(v_err(E_NONE))
        );
        assert_eq!(
            column_value(&text_col("t"), Some(b"a\nb\0c"), &opt, limits),
            Some(v_str("a\nb\0c"))
        );
        assert_eq!(
            column_value(&blob_col("b"), Some(&[0x00, 0x41]), &opt, limits),
            Some(v_binary(vec![0x00, 0x41]))
        );
        // Invalid UTF-8 in a text column falls back to BINARY in normal mode
        assert_eq!(
            column_value(&text_col("t"), Some(&[0xff, 0xfe]), &opt, limits),
            Some(v_binary(vec![0xff, 0xfe]))
        );

        // Numeric conversion & i64 overflow -> FLOAT
        assert_eq!(
            column_value(&int_col("i"), Some(b"9223372036854775807"), &opt, limits),
            Some(v_int(i64::MAX))
        );
        assert_eq!(
            column_value(&int_col("u"), Some(b"18446744073709551615"), &opt, limits),
            Some(v_float(18_446_744_073_709_551_615.0))
        );
        assert_eq!(
            column_value(&float_col("f"), Some(b"2.5"), &opt, limits),
            Some(v_float(2.5))
        );

        // convert-types = no
        let no_convert = MysqlConnectionOptions {
            convert_types: false,
            ..opt.clone()
        };
        assert_eq!(
            column_value(&int_col("i"), Some(b"42"), &no_convert, limits),
            Some(v_str("42"))
        );

        // Legacy mode: NULL -> "", \n -> \t, truncate at NUL, binary -> STR, invalid UTF-8 lossy
        let legacy = MysqlConnectionOptions {
            legacy: true,
            ..opt
        };
        assert_eq!(
            column_value(&text_col("t"), None, &legacy, limits),
            Some(v_str(""))
        );
        assert_eq!(
            column_value(&text_col("t"), Some(b"a\nb"), &legacy, limits),
            Some(v_str("a\tb"))
        );
        assert_eq!(
            column_value(&blob_col("b"), Some(b"\x00A"), &legacy, limits),
            Some(v_str(""))
        );
        assert_eq!(
            column_value(&blob_col("b"), Some(b"hi\0there"), &legacy, limits),
            Some(v_str("hi"))
        );
        let lossy = column_value(
            &text_col("t"),
            Some(&[b'x', 0xff, b'\n', b'y']),
            &legacy,
            limits,
        )
        .unwrap();
        assert_eq!(lossy.as_string(), Some("x\u{FFFD}\ty"));
    }

    #[test]
    fn auto_json_common_subset_and_embedded_types() {
        let limits = ValueLimits {
            use_boolean_returns: false,
            ..ValueLimits::default()
        };

        // common-subset
        let common = MysqlConnectionOptions {
            auto_json: true,
            json_embedded_types: false,
            ..MysqlConnectionOptions::default()
        };
        let parsed = column_value(
            &text_col("j"),
            Some(br##"[1, null, true, {"a": 3, "b": "#42|obj"}]"##),
            &common,
            limits,
        )
        .unwrap();
        assert_eq!(
            parsed,
            v_list(&[
                v_int(1),
                v_err(E_NONE),
                v_int(1),
                v_map(&[(v_str("a"), v_int(3)), (v_str("b"), v_str("#42|obj"))]),
            ])
        );

        // embedded-types
        let embedded = MysqlConnectionOptions {
            auto_json: true,
            json_embedded_types: true,
            ..MysqlConnectionOptions::default()
        };
        let parsed = column_value(
            &text_col("j"),
            Some(
                br##"["#42|obj", "99|int", "1.5|float", "E_PERM|err", "hi|str", "true|bool", "aGk=|bytes", "notbase64!|bytes", "red|color"]"##,
            ),
            &embedded,
            limits,
        )
        .unwrap();
        assert_eq!(
            parsed,
            v_list(&[
                v_objid(42),
                v_int(99),
                v_float(1.5),
                v_err(E_PERM),
                v_str("hi"),
                v_bool(true),
                v_binary(b"hi".to_vec()),
                v_str("notbase64!|bytes"),
                v_str("red|color"),
            ])
        );

        // Case-colliding keys rejected -> falls back to plain string
        let dup = column_value(
            &text_col("j"),
            Some(br#"{"a": 1, "A": 2}"#),
            &common,
            limits,
        )
        .unwrap();
        assert_eq!(dup, v_str(r#"{"a": 1, "A": 2}"#));

        // Max depth enforced -> falls back to plain string
        let shallow = ValueLimits {
            json_max_depth: 1,
            ..limits
        };
        let deep = column_value(&text_col("j"), Some(b"[[1]]"), &common, shallow).unwrap();
        assert_eq!(deep, v_str("[[1]]"));

        // Invalid JSON -> falls back to plain string
        assert_eq!(
            column_value(&text_col("j"), Some(b"not json"), &common, limits),
            Some(v_str("not json"))
        );
    }

    #[test]
    fn max_string_concat_enforced() {
        let opt = MysqlConnectionOptions::default();
        let limits = ValueLimits {
            max_string_concat: 4,
            ..ValueLimits::default()
        };
        assert!(column_value(&text_col("t"), Some(b"1234"), &opt, limits).is_some());
        assert!(column_value(&text_col("t"), Some(b"12345"), &opt, limits).is_none());
    }

    #[test]
    fn options_map_parsing_and_status_rendering() {
        let mut opts = MysqlConnectionOptions::default();
        let m = v_map(&[
            (v_str("auto-json"), v_str("yes")),
            (v_str("json-mode"), v_str("common-subset")),
            (v_str("row-type"), v_str("value-list")),
            (v_str("convert-types"), v_str("no")),
            (v_str("legacy"), v_str("yes")),
            (v_str("unknown"), v_str("ignored")),
        ]);
        apply_options_map(&mut opts, m.as_map().unwrap());
        assert!(opts.auto_json);
        assert!(!opts.json_embedded_types);
        assert!(opts.row_type_list);
        assert!(!opts.convert_types);
        assert!(opts.legacy);
    }
}

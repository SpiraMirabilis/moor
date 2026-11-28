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

//! SQLite client built-in functions (ported from ToastStunt's `sqlite.cc`).

use std::sync::LazyLock;

use moor_common::{builtins::offset_for_builtin, model::TaskPermissions, util::BitEnum};
use moor_var::{
    E_ARGS, E_INVARG, E_PERM, E_TYPE, SYSTEM_OBJECT, Symbol, Var, v_err, v_int, v_list_iter,
};
use moor_vm::{SqliteOpenMode, SqliteTaskOp, TaskSuspend};

use crate::{
    task_context::{current_task_scheduler_client, with_current_transaction},
    tasks::sqlite::{
        DEFAULT_MAX_LIST_VALUE_BYTES, DEFAULT_MAX_STRING_CONCAT, DEFAULT_SQLITE_MAX_CURSORS,
        DEFAULT_SQLITE_MAX_HANDLES, DEFAULT_SQLITE_OPTIONS, SqliteManager, check_params,
        err_with_value, resolve_limit_category,
    },
    vm::{
        builtins::{
            BfCallState, BfErr,
            BfErr::{Code, ErrValue},
            BfRet,
            BfRet::{Ret, VmInstr},
            BuiltinFunction,
        },
        vm_host::ExecutionResult,
    },
};

static SERVER_OPTIONS: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("server_options"));
static SQLITE_MAX_HANDLES: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("sqlite_max_handles"));
static SQLITE_MAX_CURSORS: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("sqlite_max_cursors"));
static MAX_STRING_CONCAT: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("max_string_concat"));
static MAX_LIST_VALUE_BYTES: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("max_list_value_bytes"));

/// Read a property from `$server_options` in the current transaction using system permissions.
fn read_server_option_prop(prop: Symbol) -> Option<Var> {
    let sys_perms = TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new());
    with_current_transaction(|ws| {
        let Ok(serv_opts) = ws.retrieve_property(&sys_perms, &SYSTEM_OBJECT, *SERVER_OPTIONS)
        else {
            return None;
        };
        let serv_opts_obj = serv_opts.as_object()?;
        if !ws.valid(&serv_opts_obj).unwrap_or(false) {
            return None;
        }
        ws.retrieve_property(&sys_perms, &serv_opts_obj, prop).ok()
    })
}

fn read_server_option_usize(prop: Symbol, default: usize) -> usize {
    match read_server_option_prop(prop).and_then(|v| v.as_integer()) {
        Some(n) if n >= 0 => usize::try_from(n).unwrap_or(usize::MAX),
        _ => default,
    }
}

fn read_size_limits() -> (usize, usize) {
    (
        read_server_option_usize(*MAX_STRING_CONCAT, DEFAULT_MAX_STRING_CONCAT),
        read_server_option_usize(*MAX_LIST_VALUE_BYTES, DEFAULT_MAX_LIST_VALUE_BYTES),
    )
}

/// Usage: `int sqlite_open(str path [, int options [, str mode]])`
/// Opens a SQLite database in the configured SQLite directory (or `":memory:"` / `""`) and
/// returns its integer handle. `options` is a bitmask of `SQLITE_PARSE_TYPES` (2),
/// `SQLITE_PARSE_OBJECTS` (4), and `SQLITE_SANITIZE_STRINGS` (8) (default `6`). `mode` is `"rwc"`
/// (default), `"rw"`, or `"ro"`. Commits the current transaction before opening. Wizard-only;
/// requires `runtime.enable_sqlite` (`--enable-sqlite`).
fn bf_sqlite_open(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(1..=3).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let client = current_task_scheduler_client();
    if !SqliteManager::compiled_in() || !client.sqlite_enabled() {
        return Err(Code(E_PERM));
    }

    let Some(path) = bf_args.args[0].as_string() else {
        return Err(Code(E_TYPE));
    };

    let options = if bf_args.args.len() >= 2 {
        let Some(opts) = bf_args.args[1].as_integer() else {
            return Err(Code(E_TYPE));
        };
        opts as u8
    } else {
        DEFAULT_SQLITE_OPTIONS
    };

    let mode = if bf_args.args.len() >= 3 {
        let Some(mode_str) = bf_args.args[2].as_string() else {
            return Err(Code(E_TYPE));
        };
        if mode_str.eq_ignore_ascii_case("rwc") {
            SqliteOpenMode::ReadWriteCreate
        } else if mode_str.eq_ignore_ascii_case("rw") {
            SqliteOpenMode::ReadWrite
        } else if mode_str.eq_ignore_ascii_case("ro") {
            SqliteOpenMode::ReadOnly
        } else {
            return Err(ErrValue(err_with_value(
                E_INVARG,
                "Invalid mode",
                bf_args.args[2].clone(),
            )));
        }
    } else {
        SqliteOpenMode::ReadWriteCreate
    };

    let max_handles = read_server_option_usize(*SQLITE_MAX_HANDLES, DEFAULT_SQLITE_MAX_HANDLES);
    client
        .sqlite_manager()
        .validate_open_pre_commit(path, max_handles)
        .map_err(ErrValue)?;

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Open {
            path: path.to_string(),
            options,
            mode,
            max_handles,
        }),
    ))))
}

/// Usage: `int sqlite_close(int handle)`
/// Closes an open SQLite database handle. Raises `E_PERM` while any worker operation or open
/// cursor is still using the handle. Commits the current transaction before closing. Wizard-only.
fn bf_sqlite_close(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    current_task_scheduler_client()
        .sqlite_manager()
        .validate_close_pre_commit(handle)
        .map_err(ErrValue)?;

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Close { handle }),
    ))))
}

/// Usage: `list sqlite_handles()`
/// Returns a list of open SQLite handle integers. Wizard-only.
fn bf_sqlite_handles(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !bf_args.args.is_empty() {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let handles = current_task_scheduler_client()
        .sqlite_manager()
        .list_handles();
    Ok(Ret(v_list_iter(handles.into_iter().map(v_int))))
}

/// Usage: `map sqlite_info(int handle)`
/// Returns a map describing an open SQLite handle: `path`, `mode`, `parse_types`,
/// `parse_objects`, `sanitize_strings`, `locks`, `cursors`, `changes`, `total_changes`, and
/// `last_insert_rowid`. Wizard-only.
fn bf_sqlite_info(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    let map = current_task_scheduler_client()
        .sqlite_manager()
        .info(handle)
        .map_err(ErrValue)?;
    Ok(Ret(map))
}

/// Usage: `map sqlite_status(int handle)`
/// Alias of `sqlite_info(handle)`. Returns a map describing an open SQLite handle. Wizard-only.
fn bf_sqlite_status(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    bf_sqlite_info(bf_args)
}

/// Usage: `list|str|err sqlite_query(int handle, str sql [, any headers])`
/// Executes one or more SQL statements on `handle` through SQLite's text interface and returns all
/// result rows as a list (or `{column_name, value}` pairs when `headers` is truthy), an SQL error
/// string, or `E_INVARG` for an invalid handle. Commits the current transaction before executing.
/// Wizard-only.
fn bf_sqlite_query(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(2..=3).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };
    let Some(sql) = bf_args.args[1].as_string() else {
        return Err(Code(E_TYPE));
    };

    let client = current_task_scheduler_client();
    if !client.sqlite_manager().validate_handle_ready(handle) {
        // ToastStunt parity: sqlite_query returns E_INVARG as a value on bad handle.
        return Ok(Ret(v_err(E_INVARG)));
    }
    if sql.contains('\0') {
        return Err(Code(E_INVARG));
    }

    let include_headers = bf_args.args.len() >= 3 && bf_args.args[2].is_true();
    let (max_string_concat, max_list_value_bytes) = read_size_limits();

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Query {
            handle,
            sql: sql.to_string(),
            include_headers,
            max_string_concat,
            max_list_value_bytes,
        }),
    ))))
}

/// Usage: `list|str|err sqlite_execute(int handle, str sql, list|map params)`
/// Prepares and executes one SQL statement on `handle` with positional (`list`) or named (`map`)
/// bound parameters, returning all rows typed by SQLite column type, an error string, or `E_INVARG`
/// for an invalid handle. Commits the current transaction before executing. Wizard-only.
fn bf_sqlite_execute(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 3 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };
    let Some(sql) = bf_args.args[1].as_string() else {
        return Err(Code(E_TYPE));
    };

    let client = current_task_scheduler_client();
    if !client.sqlite_manager().validate_handle_ready(handle) {
        // ToastStunt parity: sqlite_execute returns E_INVARG as a value on bad handle.
        return Ok(Ret(v_err(E_INVARG)));
    }
    if sql.contains('\0') {
        return Err(Code(E_INVARG));
    }

    let params = bf_args.args[2].clone();
    check_params(&params).map_err(ErrValue)?;

    let (max_string_concat, max_list_value_bytes) = read_size_limits();

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Execute {
            handle,
            sql: sql.to_string(),
            params,
            max_string_concat,
            max_list_value_bytes,
        }),
    ))))
}

/// Usage: `int|str sqlite_prepare(int handle, str sql [, list|map params])`
/// Prepares a single SQL statement on `handle` with optional positional or named parameters and
/// returns an integer cursor ID for `sqlite_next_row()`, or an error string. Commits the current
/// transaction before preparing. Wizard-only.
fn bf_sqlite_prepare(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(2..=3).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };
    let Some(sql) = bf_args.args[1].as_string() else {
        return Err(Code(E_TYPE));
    };

    let max_cursors = read_server_option_usize(*SQLITE_MAX_CURSORS, DEFAULT_SQLITE_MAX_CURSORS);
    current_task_scheduler_client()
        .sqlite_manager()
        .validate_prepare_pre_commit(handle, max_cursors)
        .map_err(ErrValue)?;

    if sql.contains('\0') {
        return Err(ErrValue(E_INVARG.msg("SQL text contains a NUL")));
    }

    let params = if bf_args.args.len() >= 3 {
        let p = bf_args.args[2].clone();
        check_params(&p).map_err(ErrValue)?;
        Some(p)
    } else {
        None
    };

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Prepare {
            handle,
            sql: sql.to_string(),
            params,
            max_cursors,
        }),
    ))))
}

/// Usage: `list|int|str sqlite_next_row(int cursor)`
/// Steps a cursor prepared by `sqlite_prepare()`, returning the next row as a list, `0` after the
/// last row, or an error string. Finalizes the cursor after the last row or on error. Commits the
/// current transaction before stepping. Wizard-only.
fn bf_sqlite_next_row(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(cursor) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    current_task_scheduler_client()
        .sqlite_manager()
        .validate_cursor_idle_pre_commit(cursor)
        .map_err(ErrValue)?;

    let (max_string_concat, max_list_value_bytes) = read_size_limits();

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::NextRow {
            cursor,
            max_string_concat,
            max_list_value_bytes,
        }),
    ))))
}

/// Usage: `list sqlite_column_names(int cursor)`
/// Returns the column names of a prepared cursor's result set as a list of strings. Wizard-only.
fn bf_sqlite_column_names(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(cursor) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    let names = current_task_scheduler_client()
        .sqlite_manager()
        .column_names(cursor)
        .map_err(ErrValue)?;
    Ok(Ret(names))
}

/// Usage: `int sqlite_finalize(int cursor)`
/// Finalizes a prepared cursor before its last row and releases its handle lock. Commits the
/// current transaction before finalizing. Wizard-only.
fn bf_sqlite_finalize(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(cursor) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    current_task_scheduler_client()
        .sqlite_manager()
        .validate_cursor_idle_pre_commit(cursor)
        .map_err(ErrValue)?;

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Finalize { cursor }),
    ))))
}

/// Usage: `int sqlite_delete(str path)`
/// Deletes a closed SQLite database file in the configured SQLite directory along with any `-wal`,
/// `-shm`, and `-journal` sidecar files. Refuses open databases (`E_INVARG`) and server-owned
/// databases (`E_PERM`). Commits the current transaction before deleting. Wizard-only; requires
/// `runtime.enable_sqlite` (`--enable-sqlite`).
fn bf_sqlite_delete(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let client = current_task_scheduler_client();
    if !SqliteManager::compiled_in() || !client.sqlite_enabled() {
        return Err(Code(E_PERM));
    }

    let Some(path) = bf_args.args[0].as_string() else {
        return Err(Code(E_TYPE));
    };

    client
        .sqlite_manager()
        .validate_delete_pre_commit(path)
        .map_err(ErrValue)?;

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Delete {
            path: path.to_string(),
        }),
    ))))
}

/// Usage: `int sqlite_last_insert_row_id(int handle)`
/// Returns the rowid of the most recent successful `INSERT` on `handle`. Wizard-only.
fn bf_sqlite_last_insert_row_id(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    let rowid = current_task_scheduler_client()
        .sqlite_manager()
        .last_insert_row_id(handle)
        .map_err(ErrValue)?;
    Ok(Ret(v_int(rowid)))
}

/// Usage: `int sqlite_limit(int handle, str|int category, int value)`
/// Queries (when `value < 0`) or sets a SQLite run-time limit on `handle` (`LIMIT_LENGTH`..`LIMIT_WORKER_THREADS`
/// or `0..11`) and returns the previous limit value. Commits the current transaction before
/// updating. Wizard-only.
fn bf_sqlite_limit(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 3 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };
    let Some(value) = bf_args.args[2].as_integer() else {
        return Err(Code(E_TYPE));
    };

    if !current_task_scheduler_client()
        .sqlite_manager()
        .validate_handle_ready(handle)
    {
        return Err(Code(E_INVARG));
    }

    let category = resolve_limit_category(&bf_args.args[1]).map_err(ErrValue)?;
    let new_value = i32::try_from(value).map_err(|_| Code(E_INVARG))?;

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Limit {
            handle,
            category,
            new_value,
        }),
    ))))
}

/// Usage: `int sqlite_interrupt(int handle)`
/// Interrupts a long-running SQLite statement currently executing on `handle`. Commits the current
/// transaction before signaling the interrupt. Wizard-only.
fn bf_sqlite_interrupt(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(handle) = bf_args.args[0].as_integer() else {
        return Err(Code(E_TYPE));
    };

    if !current_task_scheduler_client()
        .sqlite_manager()
        .validate_handle_ready(handle)
    {
        return Err(ErrValue(err_with_value(
            E_INVARG,
            "Invalid database handle",
            v_int(handle),
        )));
    }

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Sqlite(
        Box::new(SqliteTaskOp::Interrupt { handle }),
    ))))
}

pub(crate) fn register_bf_sqlite(builtins: &mut [BuiltinFunction]) {
    builtins[offset_for_builtin("sqlite_open")] = bf_sqlite_open;
    builtins[offset_for_builtin("sqlite_close")] = bf_sqlite_close;
    builtins[offset_for_builtin("sqlite_handles")] = bf_sqlite_handles;
    builtins[offset_for_builtin("sqlite_info")] = bf_sqlite_info;
    builtins[offset_for_builtin("sqlite_status")] = bf_sqlite_status;
    builtins[offset_for_builtin("sqlite_query")] = bf_sqlite_query;
    builtins[offset_for_builtin("sqlite_execute")] = bf_sqlite_execute;
    builtins[offset_for_builtin("sqlite_prepare")] = bf_sqlite_prepare;
    builtins[offset_for_builtin("sqlite_next_row")] = bf_sqlite_next_row;
    builtins[offset_for_builtin("sqlite_column_names")] = bf_sqlite_column_names;
    builtins[offset_for_builtin("sqlite_finalize")] = bf_sqlite_finalize;
    builtins[offset_for_builtin("sqlite_delete")] = bf_sqlite_delete;
    builtins[offset_for_builtin("sqlite_last_insert_row_id")] = bf_sqlite_last_insert_row_id;
    builtins[offset_for_builtin("sqlite_limit")] = bf_sqlite_limit;
    builtins[offset_for_builtin("sqlite_interrupt")] = bf_sqlite_interrupt;
}

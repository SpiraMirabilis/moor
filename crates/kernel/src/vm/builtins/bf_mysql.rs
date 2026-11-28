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

//! MySQL / MariaDB client built-in functions (ported from ToastStunt's `moosql.cc`).

use std::sync::LazyLock;

use moor_common::{builtins::offset_for_builtin, model::TaskPermissions, util::BitEnum};
use moor_var::{
    E_ARGS, E_INVARG, E_PERM, E_TYPE, SYSTEM_OBJECT, Symbol, Var, Variant, v_int, v_list_iter,
    v_obj, v_string,
};
use moor_vm::{MysqlConnectionOptions, MysqlTaskOp, RedactedPassword, TaskSuspend};

use crate::{
    task_context::{current_task_scheduler_client, with_current_transaction},
    tasks::mysql::{
        DEFAULT_JSON_MAX_PARSE_DEPTH, DEFAULT_MAX_LIST_VALUE_BYTES, DEFAULT_MAX_MYSQL_CONNECTIONS,
        DEFAULT_MAX_STRING_CONCAT, DEFAULT_MYSQL_CONNECT_TIMEOUT, MysqlManager, ValueLimits,
        apply_options_map, check_params,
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
static MAX_MYSQL_CONNECTIONS: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("max_mysql_connections"));
static MYSQL_CONNECT_TIMEOUT: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("mysql_connect_timeout"));
static MYSQL_READ_TIMEOUT: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("mysql_read_timeout"));
static MYSQL_WRITE_TIMEOUT: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("mysql_write_timeout"));
static DEFAULT_MYSQL_OPTIONS: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("default_mysql_options"));
static JSON_MAX_PARSE_DEPTH: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("json_max_parse_depth"));
static MAX_STRING_CONCAT: LazyLock<Symbol> = LazyLock::new(|| Symbol::mk("max_string_concat"));
static MAX_LIST_VALUE_BYTES: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("max_list_value_bytes"));
static MAX_MYSQL_RESULT_BYTES: LazyLock<Symbol> =
    LazyLock::new(|| Symbol::mk("max_mysql_result_bytes"));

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

fn read_server_option_u32(prop: Symbol, default: u32) -> u32 {
    match read_server_option_prop(prop).and_then(|v| v.as_integer()) {
        Some(n) if n >= 0 => u32::try_from(n).unwrap_or(u32::MAX),
        _ => default,
    }
}

fn read_default_mysql_options() -> MysqlConnectionOptions {
    let mut opts = MysqlConnectionOptions::default();
    if let Some(val) = read_server_option_prop(*DEFAULT_MYSQL_OPTIONS)
        && let Some(map) = val.as_map()
    {
        apply_options_map(&mut opts, map);
    }
    opts
}

fn read_value_limits(use_boolean_returns: bool) -> ValueLimits {
    ValueLimits {
        json_max_depth: read_server_option_usize(
            *JSON_MAX_PARSE_DEPTH,
            DEFAULT_JSON_MAX_PARSE_DEPTH,
        ),
        max_string_concat: read_server_option_usize(*MAX_STRING_CONCAT, DEFAULT_MAX_STRING_CONCAT),
        max_list_value_bytes: read_server_option_usize(
            *MAX_LIST_VALUE_BYTES,
            DEFAULT_MAX_LIST_VALUE_BYTES,
        ),
        use_boolean_returns,
    }
}

fn read_max_mysql_result_bytes(max_list_value_bytes: usize) -> usize {
    read_server_option_usize(*MAX_MYSQL_RESULT_BYTES, max_list_value_bytes)
}

/// Usage: `obj|str mysql_connect(str host, int port, str user, str password, str database [, obj id])`
/// Opens a connection to a MySQL/MariaDB server and returns its handle object (counting down from
/// `#-2` unless `id` is given), or an error string if the connection fails. Commits the current
/// transaction before connecting. Wizard-only; requires `runtime.enable_mysql` (`--enable-mysql`).
fn bf_mysql_connect(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(5..=6).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let client = current_task_scheduler_client();
    if !MysqlManager::compiled_in() || !client.mysql_enabled() {
        return Err(Code(E_PERM));
    }

    let Some(host) = bf_args.args[0].as_string() else {
        return Err(Code(E_TYPE));
    };
    let Some(port) = bf_args.args[1].as_integer() else {
        return Err(Code(E_TYPE));
    };
    let Some(user) = bf_args.args[2].as_string() else {
        return Err(Code(E_TYPE));
    };
    let Some(password) = bf_args.args[3].as_string() else {
        return Err(Code(E_TYPE));
    };
    let Some(database) = bf_args.args[4].as_string() else {
        return Err(Code(E_TYPE));
    };
    let explicit_id = if bf_args.args.len() == 6 {
        let Some(oid) = bf_args.args[5].as_object() else {
            return Err(Code(E_TYPE));
        };
        Some(oid)
    } else {
        None
    };

    if host.contains('\0')
        || user.contains('\0')
        || password.contains('\0')
        || database.contains('\0')
        || !(0..=65535).contains(&port)
    {
        return Err(Code(E_INVARG));
    }

    let max_connections =
        read_server_option_usize(*MAX_MYSQL_CONNECTIONS, DEFAULT_MAX_MYSQL_CONNECTIONS);
    if let Some(existing) = client
        .mysql_manager()
        .validate_connect(explicit_id, max_connections)
        .map_err(ErrValue)?
    {
        return Ok(Ret(v_obj(existing)));
    }

    let connect_timeout_secs =
        read_server_option_u32(*MYSQL_CONNECT_TIMEOUT, DEFAULT_MYSQL_CONNECT_TIMEOUT);
    let read_timeout_secs = read_server_option_u32(*MYSQL_READ_TIMEOUT, 0);
    let write_timeout_secs = read_server_option_u32(*MYSQL_WRITE_TIMEOUT, 0);
    let default_options = read_default_mysql_options();

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Mysql(
        Box::new(MysqlTaskOp::Connect {
            host: host.to_string(),
            port: port as u16,
            user: user.to_string(),
            password: RedactedPassword::new(password),
            database: database.to_string(),
            explicit_id,
            max_connections,
            connect_timeout_secs,
            read_timeout_secs,
            write_timeout_secs,
            default_options,
        }),
    ))))
}

/// Shared implementation for `mysql_query` (`all_rows = false`) and `mysql_execute` (`all_rows = true`).
fn start_query(bf_args: &mut BfCallState<'_>, all_rows: bool) -> Result<BfRet, BfErr> {
    if !(2..=3).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };
    let Some(sql) = bf_args.args[1].as_string() else {
        return Err(Code(E_TYPE));
    };

    let client = current_task_scheduler_client();
    client
        .mysql_manager()
        .validate_query(conn_id, all_rows)
        .map_err(ErrValue)?;

    let params = if bf_args.args.len() == 3 {
        let Some(list) = bf_args.args[2].as_list() else {
            return Err(ErrValue(E_TYPE.msg("Parameters must be a list")));
        };
        let vec: Vec<Var> = list.iter().collect();
        check_params(sql, &vec).map_err(ErrValue)?;
        Some(vec)
    } else {
        None
    };

    let limits = read_value_limits(bf_args.config.use_boolean_returns);
    let max_result_bytes = read_max_mysql_result_bytes(limits.max_list_value_bytes);

    let op = if all_rows {
        MysqlTaskOp::Execute {
            conn_id,
            sql: sql.to_string(),
            params,
            json_max_depth: limits.json_max_depth,
            max_string_concat: limits.max_string_concat,
            max_list_value_bytes: limits.max_list_value_bytes,
            max_result_bytes,
            use_boolean_returns: limits.use_boolean_returns,
        }
    } else {
        MysqlTaskOp::Query {
            conn_id,
            sql: sql.to_string(),
            params,
            max_result_bytes,
        }
    };

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Mysql(
        Box::new(op),
    ))))
}

/// Usage: `int|err|str mysql_query(obj conn, str query [, list params])`
/// Runs one or more SQL statements on `conn`, buffering all results for `mysql_next_row()`.
/// Returns the row count of the first result set, `E_NONE` for an empty set, `"N rows affected."`,
/// or `"ERR: ..."` on error. Commits the current transaction before querying. Wizard-only.
fn bf_mysql_query(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    start_query(bf_args, false)
}

/// Usage: `list|int|str mysql_execute(obj conn, str query [, list params])`
/// Runs one or more SQL statements on `conn` and returns every row of the last result set as a
/// list of maps or lists (per `row-type`), the affected-row count, or an error string. Preserves
/// any open `mysql_query()` cursor. Commits the current transaction before querying. Wizard-only.
fn bf_mysql_execute(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    start_query(bf_args, true)
}

/// Usage: `map|list|int|err|str mysql_next_row(obj conn)`
/// Returns the next buffered row of the current `mysql_query()` result set (as a map or list),
/// advances to the next statement's outcome when a result set ends, or returns `0` when no rows
/// or statements remain. Wizard-only.
fn bf_mysql_next_row(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };

    let limits = read_value_limits(bf_args.config.use_boolean_returns);
    let result = current_task_scheduler_client()
        .mysql_manager()
        .next_row(conn_id, limits)
        .map_err(ErrValue)?;
    Ok(Ret(result))
}

/// Usage: `list|err mysql_field_names(obj conn)`
/// Returns the column names of the current `mysql_query()` result set, or `E_NONE` if none.
/// Wizard-only.
fn bf_mysql_field_names(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };

    let result = current_task_scheduler_client()
        .mysql_manager()
        .field_names(conn_id)
        .map_err(ErrValue)?;
    Ok(Ret(result))
}

/// Usage: `map mysql_set_options(obj conn, map options)`
/// Sets per-connection result options (`row-type`, `convert-types`, `auto-json`, `json-mode`,
/// `legacy`) and returns the current options map. Safe while the connection is busy. Wizard-only.
fn bf_mysql_set_options(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 2 {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };
    let Some(opts_map) = bf_args.args[1].as_map() else {
        return Err(Code(E_TYPE));
    };

    let result = current_task_scheduler_client()
        .mysql_manager()
        .set_options(conn_id, opts_map)
        .map_err(ErrValue)?;
    Ok(Ret(result))
}

/// Usage: `map mysql_status(obj conn)`
/// Returns a map of connection options and status fields (`hostname`, `port`, `username`,
/// `database`, `connect_time`, `last_query_time`, `server_version`, `busy`, and when idle,
/// `last_insert_id`). Wizard-only.
fn bf_mysql_status(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };

    let result = current_task_scheduler_client()
        .mysql_manager()
        .status(conn_id)
        .map_err(ErrValue)?;
    Ok(Ret(result))
}

/// Usage: `list mysql_connections()`
/// Returns a list of currently open MySQL connection handle objects. Wizard-only.
fn bf_mysql_connections(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !bf_args.args.is_empty() {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let conns = current_task_scheduler_client()
        .mysql_manager()
        .list_connections();
    Ok(Ret(v_list_iter(conns.into_iter().map(v_obj))))
}

/// Usage: `int mysql_close(obj conn [, int|bool force])`
/// Closes the MySQL connection `conn` and returns `1`, or `0` if no such connection exists.
/// Raises `E_PERM` if the connection is busy unless `force` is truthy, which unlinks the handle
/// and shuts down its socket on Unix. Wizard-only.
fn bf_mysql_close(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(1..=2).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };

    let force = if bf_args.args.len() == 2 {
        match bf_args.args[1].variant() {
            Variant::Int(n) => n != 0,
            Variant::Bool(b) => b,
            _ => return Err(Code(E_TYPE)),
        }
    } else {
        false
    };

    let closed = current_task_scheduler_client()
        .mysql_manager()
        .close_connection(conn_id, force)
        .map_err(ErrValue)?;
    Ok(Ret(v_int(if closed { 1 } else { 0 })))
}

/// Usage: `int mysql_ping(obj conn)`
/// Checks whether `conn` is alive. Returns `1` if up, `2` if up with an active result or busy,
/// or `0` if gone (closing the handle). Commits the current transaction when pinging the server.
/// Wizard-only.
fn bf_mysql_ping(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if bf_args.args.len() != 1 {
        return Err(Code(E_ARGS));
    }
    bf_args.require_wizard_or_builtin_call()?;

    let Some(conn_id) = bf_args.args[0].as_object() else {
        return Err(Code(E_TYPE));
    };

    let client = current_task_scheduler_client();
    if let Some(code) = client.mysql_manager().ping_fast_path(conn_id) {
        return Ok(Ret(v_int(code)));
    }

    bf_args.exec_state.set_return_value(v_int(0));
    Ok(VmInstr(ExecutionResult::TaskSuspend(TaskSuspend::Mysql(
        Box::new(MysqlTaskOp::Ping { conn_id }),
    ))))
}

/// Usage: `str mysql_escape_string([obj conn,] str text)`
/// Escapes `text` for use inside a single-quoted SQL string literal, respecting `conn`'s
/// `NO_BACKSLASH_ESCAPES` mode when a connection handle is given. Callable by any programmer.
fn bf_mysql_escape_string(bf_args: &mut BfCallState<'_>) -> Result<BfRet, BfErr> {
    if !(1..=2).contains(&bf_args.args.len()) {
        return Err(Code(E_ARGS));
    }

    let (conn_id, text) = if bf_args.args.len() == 2 {
        let Some(oid) = bf_args.args[0].as_object() else {
            return Err(Code(E_TYPE));
        };
        let Some(s) = bf_args.args[1].as_string() else {
            return Err(Code(E_TYPE));
        };
        (Some(oid), s)
    } else {
        let Some(s) = bf_args.args[0].as_string() else {
            return Err(Code(E_TYPE));
        };
        (None, s)
    };

    let escaped = current_task_scheduler_client()
        .mysql_manager()
        .escape_string(conn_id, text)
        .map_err(ErrValue)?;
    Ok(Ret(v_string(escaped)))
}

pub(crate) fn register_bf_mysql(builtins: &mut [BuiltinFunction]) {
    builtins[offset_for_builtin("mysql_connect")] = bf_mysql_connect;
    builtins[offset_for_builtin("mysql_close")] = bf_mysql_close;
    builtins[offset_for_builtin("mysql_status")] = bf_mysql_status;
    builtins[offset_for_builtin("mysql_query")] = bf_mysql_query;
    builtins[offset_for_builtin("mysql_execute")] = bf_mysql_execute;
    builtins[offset_for_builtin("mysql_connections")] = bf_mysql_connections;
    builtins[offset_for_builtin("mysql_next_row")] = bf_mysql_next_row;
    builtins[offset_for_builtin("mysql_ping")] = bf_mysql_ping;
    builtins[offset_for_builtin("mysql_field_names")] = bf_mysql_field_names;
    builtins[offset_for_builtin("mysql_set_options")] = bf_mysql_set_options;
    builtins[offset_for_builtin("mysql_escape_string")] = bf_mysql_escape_string;
}

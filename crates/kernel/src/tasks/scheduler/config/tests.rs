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

use crate::tasks::scheduler::*;
use moor_common::{
    model::{ObjFlag, ObjectKind, PropFlag, TaskPermissions, WorldStateSource},
    tasks::NoopSystemControl,
    util::BitEnum,
};
use moor_db::{DatabaseConfig, TxDB};
use moor_var::{NOTHING, SYSTEM_OBJECT, Symbol, v_float, v_int, v_obj, v_str};

#[test]
fn commit_queue_policy_loads_from_server_options() {
    let (database, _) = TxDB::try_open(None, DatabaseConfig::default()).unwrap();
    let mut tx = database.new_world_state().unwrap();
    let system = tx
        .create_object(
            &TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new()),
            &NOTHING,
            &SYSTEM_OBJECT,
            ObjFlag::all_flags(),
            ObjectKind::NextObjid,
        )
        .unwrap();
    assert_eq!(system, SYSTEM_OBJECT);
    let server_options = tx
        .create_object(
            &TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new()),
            &NOTHING,
            &SYSTEM_OBJECT,
            ObjFlag::all_flags(),
            ObjectKind::NextObjid,
        )
        .unwrap();
    for (object, name, value) in [
        (SYSTEM_OBJECT, "server_options", v_obj(server_options)),
        (
            server_options,
            "db_commit_queue_warn_seconds",
            v_float(0.25),
        ),
        (
            server_options,
            "db_commit_queue_timeout_seconds",
            v_float(1.5),
        ),
    ] {
        tx.define_property(
            &TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new()),
            &object,
            &object,
            Symbol::mk(name),
            &SYSTEM_OBJECT,
            PropFlag::all_flags(),
            Some(value),
        )
        .unwrap();
    }
    tx.commit().unwrap();

    let scheduler = Scheduler::new(
        semver::Version::new(0, 0, 0),
        Box::new(database),
        Box::new(crate::tasks::NoopTasksDb {}),
        Arc::new(Config::default()),
        Arc::new(NoopSystemControl::default()),
        None,
        None,
    );
    let options = scheduler.server_options.load();
    assert_eq!(options.db_commit_queue_warn, Duration::from_millis(250));
    assert_eq!(options.db_commit_queue_timeout, Duration::from_millis(1500));
}

#[test]
fn db_cache_limits_load_from_server_options() {
    let (database, _) = TxDB::try_open(None, DatabaseConfig::default()).unwrap();
    let db_handle = database.clone();
    let perms = TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new_with(ObjFlag::Wizard));
    let mut tx = database.new_world_state().unwrap();
    let system = tx
        .create_object(
            &perms,
            &NOTHING,
            &SYSTEM_OBJECT,
            ObjFlag::all_flags(),
            ObjectKind::NextObjid,
        )
        .unwrap();
    assert_eq!(system, SYSTEM_OBJECT);
    let server_options = tx
        .create_object(
            &perms,
            &NOTHING,
            &SYSTEM_OBJECT,
            ObjFlag::all_flags(),
            ObjectKind::NextObjid,
        )
        .unwrap();
    tx.define_property(
        &perms,
        &SYSTEM_OBJECT,
        &SYSTEM_OBJECT,
        Symbol::mk("server_options"),
        &SYSTEM_OBJECT,
        PropFlag::all_flags(),
        Some(v_obj(server_options)),
    )
    .unwrap();
    tx.define_property(
        &perms,
        &server_options,
        &server_options,
        Symbol::mk("db_cache_mb"),
        &SYSTEM_OBJECT,
        PropFlag::all_flags(),
        Some(v_int(1)),
    )
    .unwrap();
    // Write ~1.5 MiB of property values so enabling db_cache_mb = 1 forces eviction.
    let big = v_str(&"a".repeat(64 * 1024));
    for i in 0..24 {
        tx.define_property(
            &perms,
            &SYSTEM_OBJECT,
            &SYSTEM_OBJECT,
            Symbol::mk(&format!("blob_{i}")),
            &SYSTEM_OBJECT,
            PropFlag::all_flags(),
            Some(big.clone()),
        )
        .unwrap();
    }
    tx.commit().unwrap();
    db_handle.wait_for_persistence().unwrap();

    // Scheduler::new calls reload_server_options(), which applies $server_options.db_cache_mb = 1.
    let _scheduler = Scheduler::new(
        semver::Version::new(0, 0, 0),
        Box::new(database),
        Box::new(crate::tasks::NoopTasksDb {}),
        Arc::new(Config::default()),
        Arc::new(NoopSystemControl::default()),
        None,
        None,
    );
    let _ = db_handle.evict_now();
    let stats = db_handle.paging_stats();
    assert!(
        stats.cached_propvalue_bytes + stats.cached_verb_bytes <= 1024 * 1024,
        "db_cache_mb from $server_options should bound cached bytes: {stats:?}"
    );
    assert!(stats.evictions > 0);
}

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

//! Targeted concurrency, MVCC soundness, eviction, and leak-prevention tests for Phase E paging.

use crate::{
    DatabaseConfig, EngineKind, PropertyKey, VerbKey, engine::moor_db::MoorDB, provider::Provider,
    tx::IndexLookup,
};
use moor_common::{
    model::{
        CommitResult, ObjAttrs, ObjectKind, PropFlag, VerbArgsSpec, VerbFlag, WorldStateError,
    },
    util::BitEnum,
};
use moor_var::{
    NOTHING, Obj, Symbol,
    program::{ProgramType, program::Program},
    v_int, v_list, v_obj, v_str,
};
use std::collections::HashSet;
use std::sync::Arc;

fn all_engines() -> Vec<EngineKind> {
    vec![
        #[cfg(feature = "engine-fjall")]
        EngineKind::Fjall,
        #[cfg(feature = "engine-sqlite")]
        EngineKind::Sqlite,
        #[cfg(feature = "engine-redb")]
        EngineKind::Redb,
    ]
}

fn open_paged_db(engine: EngineKind, path: Option<&std::path::Path>) -> Arc<MoorDB> {
    let mut cfg = DatabaseConfig::for_test();
    cfg.engine = Some(engine);
    cfg.lazy_load = Some(true);
    MoorDB::try_open(path, cfg).unwrap().0
}

#[test]
fn evicted_then_deleted_row_read_by_older_snapshot_conflicts() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let obj = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "obj"),
            )
            .unwrap();
        let prop = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("p"),
                &obj,
                BitEnum::new(),
                Some(v_str("v1")),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        // Evict all entries so `p` is `NotLoaded` in the root snapshot.
        let evicted = db.evict_all().unwrap();
        assert!(evicted >= 1);
        assert_eq!(db.paging_stats().cached_propvalues, 0);

        // Start an older snapshot transaction BEFORE the deletion.
        let tx_old = db.start_transaction();

        // Concurrently clear (delete) `p`, commit, and persist to disk.
        let mut tx_del = db.start_transaction();
        tx_del.clear_property(&obj, prop).unwrap();
        assert!(matches!(
            tx_del.commit().unwrap(),
            CommitResult::Success { .. }
        ));
        db.wait_for_persistence().unwrap();

        // Eviction/GC while `tx_old` is live MUST retain the tombstone for `p`.
        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().propvalue_tombstones, 1);

        // `tx_old` reading `p` must detect the concurrent delete as RollbackRetry (Conflict),
        // NEVER silently return Ok((None, _)).
        let err = tx_old.retrieve_property(&obj, prop).unwrap_err();
        assert!(
            matches!(err, WorldStateError::RollbackRetry),
            "expected RollbackRetry on {engine:?}, got {err:?}"
        );
        drop(tx_old);

        // Once `tx_old` exits `ActiveTxRegistry`, tombstone GC cleans it up.
        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().propvalue_tombstones, 0);
        db.audit_consistency().unwrap();
        db.stop().unwrap();
    }
}

#[test]
fn fault_in_vs_concurrent_delete_never_resurrects() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let obj = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "obj"),
            )
            .unwrap();
        let prop = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("p"),
                &obj,
                BitEnum::new(),
                Some(v_str("v1")),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        db.evict_all().unwrap();

        // `tx_read` starts at V and faults in `p = "v1"` before any delete happens.
        let tx_read = db.start_transaction();
        assert_eq!(
            tx_read.retrieve_property(&obj, prop).unwrap().0,
            Some(v_str("v1"))
        );

        // Before `tx_read` commits, another tx deletes `p` and persists it to disk.
        let mut tx_del = db.start_transaction();
        tx_del.clear_property(&obj, prop).unwrap();
        assert!(matches!(
            tx_del.commit().unwrap(),
            CommitResult::Success { .. }
        ));
        db.wait_for_persistence().unwrap();

        // Attempting GC while `tx_read` is alive must keep the tombstone pinned.
        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().propvalue_tombstones, 1);

        // `tx_read` now commits (publishes fault-ins via insert-if-absent while holding its
        // ActiveTxGuard). The pinned tombstone MUST prevent resurrecting `"v1"`.
        assert!(matches!(
            tx_read.commit().unwrap(),
            CommitResult::Success {
                mutations_made: false,
                ..
            }
        ));

        // Verify `p` is still absent.
        let tx_after = db.start_transaction();
        assert_eq!(tx_after.retrieve_property(&obj, prop).unwrap().0, None);
        drop(tx_after);

        // Now GC can safely drop the tombstone, and `p` remains absent on disk and in memory.
        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().propvalue_tombstones, 0);
        db.audit_consistency().unwrap();

        let tx_final = db.start_transaction();
        assert_eq!(tx_final.retrieve_property(&obj, prop).unwrap().0, None);
        drop(tx_final);
        db.stop().unwrap();
    }
}

#[test]
fn evicted_row_clobber_written_with_older_timestamp_conflicts() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let obj = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "obj"),
            )
            .unwrap();
        let prop = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("clobber_p"),
                &obj,
                BitEnum::new_with(PropFlag::Clobber),
                Some(v_str("initial")),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        db.evict_all().unwrap();

        // 1. Start an early clobber writer (gets smaller ts = T1).
        let mut tx_early_clobber = db.start_transaction();

        // 2. Commit an unrelated tx (gets larger ts = T2 > T1, advancing committed_ts to T2).
        let mut tx_bump = db.start_transaction();
        tx_bump.set_object_name(&obj, "bumped".to_string()).unwrap();
        assert!(matches!(
            tx_bump.commit().unwrap(),
            CommitResult::Success { .. }
        ));
        db.wait_for_persistence().unwrap();

        // 3. Start reader at snapshot_version = V with visible_ts = T2 > T1 (p is still NotLoaded).
        let tx_reader = db.start_transaction();

        // 4. Early clobber writer writes `p = "clobbered"` with ts = T1 <= tx_reader.visible_ts,
        //    commits at commit_version = V + 1, and persists to disk.
        tx_early_clobber
            .set_property(&obj, prop, v_str("clobbered"))
            .unwrap();
        assert!(matches!(
            tx_early_clobber.commit().unwrap(),
            CommitResult::Success { .. }
        ));
        db.wait_for_persistence().unwrap();

        // 5. Reader faults in `p`. Disk has ts = T1 <= visible_ts, so timestamp check alone would
        //    miss this! Sound disk-then-check against current_root sees commit_version = V + 1 > V
        //    and MUST return RollbackRetry.
        let err = tx_reader.retrieve_property(&obj, prop).unwrap_err();
        assert!(
            matches!(err, WorldStateError::RollbackRetry),
            "expected RollbackRetry on older-ts clobber write ({engine:?}), got {err:?}"
        );
        drop(tx_reader);

        db.audit_consistency().unwrap();
        db.stop().unwrap();
    }
}

#[test]
fn concurrent_eviction_vs_writer_cas_preserves_eviction_and_commits() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let obj = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "obj"),
            )
            .unwrap();
        let p1 = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("p1"),
                &obj,
                BitEnum::new(),
                Some(v_str("a")),
            )
            .unwrap();
        let p2 = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("p2"),
                &obj,
                BitEnum::new(),
                Some(v_str("b")),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        let root_before = db.snapshot_planes.load_root();
        let key_p2 = PropertyKey::new(&obj, p2);
        assert!(matches!(
            root_before.object_propvalues.lookup_state(&key_p2),
            IndexLookup::Present { .. }
        ));

        // Start a writer, mutate p1, and race with concurrent eviction in a loop to exercise
        // NonWriteRace handling end-to-end.
        let db_evict = Arc::clone(&db);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let evictor_handle = std::thread::spawn(move || {
            while !stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = db_evict.evict_all();
                std::thread::yield_now();
            }
        });

        for i in 0..30_i64 {
            let mut tx = db.start_transaction();
            tx.set_property(&obj, p1, v_int(i)).unwrap();
            let result = tx.commit().unwrap();
            assert!(
                matches!(result, CommitResult::Success { .. }),
                "writer should never conflict against non-write eviction ({engine:?}): {result:?}"
            );
        }

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        evictor_handle.join().unwrap();

        db.wait_for_persistence().unwrap();
        assert_eq!(
            db.start_transaction()
                .retrieve_property(&obj, p1)
                .unwrap()
                .0,
            Some(v_int(29))
        );
        assert_eq!(
            db.start_transaction()
                .retrieve_property(&obj, p2)
                .unwrap()
                .0,
            Some(v_str("b"))
        );
        db.audit_consistency().unwrap();
        db.stop().unwrap();
    }
}

#[test]
fn list_append_after_eviction_preserves_chain_and_reopens() {
    for engine in all_engines() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path().join("world.db");
        let db = open_paged_db(engine, Some(&path));

        let mut tx = db.start_transaction();
        let obj = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "obj"),
            )
            .unwrap();
        let prop = tx
            .define_property(
                &obj,
                &obj,
                Symbol::mk("items"),
                &obj,
                BitEnum::new(),
                Some(v_list(&[v_int(1), v_int(2)])),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        // Evict the list property so the next writer must fault it in and use OverlayRelationIndex.
        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().cached_propvalues, 0);

        let mut tx = db.start_transaction();
        let base = tx.retrieve_property(&obj, prop).unwrap().0.unwrap();
        let appended = base.push(&v_int(3)).unwrap();
        tx.set_property(&obj, prop, appended.clone()).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        db.audit_consistency().unwrap();
        db.stop().unwrap();
        drop(db);

        let reopened = open_paged_db(engine, Some(&path));
        assert_eq!(reopened.paging_stats().cached_propvalues, 0);
        let tx = reopened.start_transaction();
        assert_eq!(tx.retrieve_property(&obj, prop).unwrap().0, Some(appended));
        assert!(matches!(
            tx.commit().unwrap(),
            CommitResult::Success {
                mutations_made: false,
                ..
            }
        ));
        // Read-only commit must have published the faulted-in value into the live root!
        assert_eq!(reopened.paging_stats().cached_propvalues, 1);
        assert!(reopened.paging_stats().paged_loads >= 1);
        reopened.audit_consistency().unwrap();
        reopened.stop().unwrap();
    }
}

#[test]
fn eviction_memory_limit_idle_time_and_reload_counters() {
    let db = open_paged_db(EngineKind::Fjall, None);

    let mut tx = db.start_transaction();
    let obj_hot = tx
        .create_object(
            ObjectKind::NextObjid,
            ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "hot"),
        )
        .unwrap();
    let obj_cold = tx
        .create_object(
            ObjectKind::NextObjid,
            ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "cold"),
        )
        .unwrap();
    let payload = "x".repeat(64 * 1024); // 64 KiB each
    let mut cold_props = Vec::new();
    for i in 0..24 {
        let p = tx
            .define_property(
                &obj_cold,
                &obj_cold,
                Symbol::mk(&format!("cold_{i}")),
                &obj_cold,
                BitEnum::new(),
                Some(v_str(&payload)),
            )
            .unwrap();
        cold_props.push(p);
    }
    let hot_prop = tx
        .define_property(
            &obj_hot,
            &obj_hot,
            Symbol::mk("hot_p"),
            &obj_hot,
            BitEnum::new(),
            Some(v_str(&payload)),
        )
        .unwrap();
    let verb_uuid = tx
        .add_object_verb_with_uuid(
            &obj_cold,
            None,
            &obj_cold,
            &[Symbol::mk("v")],
            ProgramType::MooR(Program::new()),
            BitEnum::new_with(VerbFlag::Read),
            VerbArgsSpec::this_none_this(),
        )
        .unwrap();
    assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
    db.wait_for_persistence().unwrap();

    // Mark obj_cold as unreferenced/cold and obj_hot as recently referenced.
    db.recency.set_cold_at(obj_cold, 0);
    db.recency.touch(obj_hot);

    // Apply 1 MiB memory budget (~1.5 MiB cached -> must evict down below 1 MiB).
    db.set_cache_limits(Some(1), None).unwrap();
    let evicted = db.evict_now();
    let stats = db.paging_stats();
    assert!(stats.evictions > 0 && stats.evictions >= evicted as u64);
    assert!(
        stats.cached_propvalue_bytes + stats.cached_verb_bytes <= 1024 * 1024,
        "cached bytes exceeded 1 MiB budget: {stats:?}"
    );
    assert!(stats.evicted_bytes > 0);

    // Under normal policy (not forced evict-all), hot object's property stays present thanks to REF_BIT.
    if std::env::var("MOOR_TEST_EVICT_MODE").is_err() {
        let root = db.snapshot_planes.load_root();
        assert!(matches!(
            root.object_propvalues
                .lookup_state(&PropertyKey::new(&obj_hot, hot_prop)),
            IndexLookup::Present { .. }
        ));
    }

    // Reading back all cold properties + verb must succeed and bump reload counters.
    let tx = db.start_transaction();
    for p in &cold_props {
        assert_eq!(
            tx.retrieve_property(&obj_cold, *p).unwrap().0,
            Some(v_str(&payload))
        );
    }
    assert!(tx.get_verb_program(&obj_cold, verb_uuid).is_ok());
    assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
    let stats_after = db.paging_stats();
    assert!(stats_after.paged_loads > 0);
    assert!(stats_after.reloads > 0);

    // Test idle-time policy: mark obj_cold cold at t=0, set 1s idle threshold, and verify
    // eviction (either by the background evictor thread or the explicit sweep) evicts obj_cold.
    let evictions_before_idle = db.paging_stats().evictions;
    db.recency.set_cold_at(obj_cold, 0);
    db.set_cache_limits(None, Some(1)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let _ = db.evict_now();
    assert!(
        db.paging_stats().evictions > evictions_before_idle,
        "idle-time policy should have evicted cold object entries"
    );
    let root_after_idle = db.snapshot_planes.load_root();
    assert!(matches!(
        root_after_idle
            .object_propvalues
            .lookup_state(&PropertyKey::new(&obj_cold, cold_props[0])),
        IndexLookup::NotLoaded
    ));
    db.audit_consistency().unwrap();
    db.stop().unwrap();
}

#[test]
fn streaming_gc_scan_and_renumber_do_not_populate_paged_index() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let parent = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "parent"),
            )
            .unwrap();
        let child = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, parent, NOTHING, BitEnum::new(), "child"),
            )
            .unwrap();
        let anon = tx
            .create_object(
                ObjectKind::Anonymous,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "anon"),
            )
            .unwrap();
        let prop = tx
            .define_property(
                &parent,
                &parent,
                Symbol::mk("ref_prop"),
                &parent,
                BitEnum::new(),
                Some(v_int(0)),
            )
            .unwrap();
        // Child overrides inherited property with a reference to `anon`.
        tx.set_property(&child, prop, v_obj(anon)).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        db.evict_all().unwrap();
        assert_eq!(db.paging_stats().cached_propvalues, 0);

        // Streaming GC scan must find `child -> anon` WITHOUT populating `object_propvalues`!
        let mut tx = db.start_transaction();
        let refs = tx.scan_anonymous_object_references().unwrap();
        let child_refs = refs
            .iter()
            .find(|(o, _)| *o == child)
            .map(|(_, s)| s.clone())
            .unwrap_or_default();
        assert!(
            child_refs.contains(&anon),
            "streaming GC scan missed inherited override reference ({engine:?})"
        );
        drop(tx);
        let root = db.snapshot_planes.load_root();
        assert_eq!(root.object_propvalues.len(), 0);
        assert!(!root.object_propvalues.is_provider_fully_loaded());

        // Renumber `child` while paged/evicted: inherited override must move cleanly via prefix scan.
        let new_id = Obj::mk_id(500);
        let mut tx = db.start_transaction();
        let renumbered = tx
            .renumber_object(&child, Some(ObjectKind::Objid(new_id)))
            .unwrap();
        assert_eq!(renumbered, new_id);
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();

        assert_eq!(
            db.start_transaction()
                .retrieve_property(&new_id, prop)
                .unwrap()
                .0,
            Some(v_obj(anon))
        );
        // Old object must have zero residual rows on disk.
        let old_rows = db
            .relations
            .object_propvalues
            .provider()
            .scan_for_obj(&child)
            .unwrap();
        assert!(old_rows.is_empty());
        db.audit_consistency().unwrap();
        db.stop().unwrap();
    }
}

#[test]
fn recycle_and_delete_property_leave_zero_orphan_rows() {
    for engine in all_engines() {
        let db = open_paged_db(engine, None);

        let mut tx = db.start_transaction();
        let parent = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, NOTHING, NOTHING, BitEnum::new(), "parent"),
            )
            .unwrap();
        let child1 = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, parent, NOTHING, BitEnum::new(), "child1"),
            )
            .unwrap();
        let child2 = tx
            .create_object(
                ObjectKind::NextObjid,
                ObjAttrs::new(NOTHING, parent, NOTHING, BitEnum::new(), "child2"),
            )
            .unwrap();
        let p_delete = tx
            .define_property(
                &parent,
                &parent,
                Symbol::mk("to_delete"),
                &parent,
                BitEnum::new(),
                Some(v_str("parent_val")),
            )
            .unwrap();
        let p_keep = tx
            .define_property(
                &parent,
                &parent,
                Symbol::mk("inherited"),
                &parent,
                BitEnum::new(),
                Some(v_str("base")),
            )
            .unwrap();
        // Both children override both properties and define a verb.
        tx.set_property(&child1, p_delete, v_str("c1_del")).unwrap();
        tx.set_property(&child1, p_keep, v_str("c1_keep")).unwrap();
        tx.set_property(&child2, p_keep, v_str("c2_keep")).unwrap();
        let v1 = tx
            .add_object_verb_with_uuid(
                &child1,
                None,
                &child1,
                &[Symbol::mk("verb1")],
                ProgramType::MooR(Program::new()),
                BitEnum::new_with(VerbFlag::Read),
                VerbArgsSpec::this_none_this(),
            )
            .unwrap();
        let v2 = tx
            .add_object_verb_with_uuid(
                &child2,
                None,
                &child2,
                &[Symbol::mk("verb2")],
                ProgramType::MooR(Program::new()),
                BitEnum::new_with(VerbFlag::Read),
                VerbArgsSpec::this_none_this(),
            )
            .unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        db.evict_all().unwrap();

        // 1. Delete `p_delete` on parent: must remove propvalues & propflags on parent AND child1.
        let mut tx = db.start_transaction();
        tx.delete_property(&parent, p_delete).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        assert!(
            db.relations
                .object_propvalues
                .provider()
                .get(&PropertyKey::new(&parent, p_delete))
                .unwrap()
                .is_none()
        );
        assert!(
            db.relations
                .object_propvalues
                .provider()
                .get(&PropertyKey::new(&child1, p_delete))
                .unwrap()
                .is_none()
        );
        assert!(
            db.relations
                .object_propflags
                .provider()
                .get(&PropertyKey::new(&child1, p_delete))
                .unwrap()
                .is_none()
        );

        // 2. Single recycle_object on child1: must remove inherited override + propflags + verb.
        let mut tx = db.start_transaction();
        tx.recycle_object(&child1).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        assert!(
            db.relations
                .object_propvalues
                .provider()
                .scan_for_obj(&child1)
                .unwrap()
                .is_empty()
        );
        assert!(
            db.relations
                .object_propflags
                .provider()
                .get(&PropertyKey::new(&child1, p_keep))
                .unwrap()
                .is_none()
        );
        assert!(
            db.relations
                .object_verbs
                .provider()
                .get(&VerbKey::new(&child1, v1))
                .unwrap()
                .is_none()
        );

        // 3. Batch recycle_objects on child2: must remove inherited override + propflags + verb.
        let mut tx = db.start_transaction();
        let mut batch = HashSet::new();
        batch.insert(child2);
        tx.recycle_objects(&batch).unwrap();
        assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        db.wait_for_persistence().unwrap();
        assert!(
            db.relations
                .object_propvalues
                .provider()
                .scan_for_obj(&child2)
                .unwrap()
                .is_empty()
        );
        assert!(
            db.relations
                .object_propflags
                .provider()
                .get(&PropertyKey::new(&child2, p_keep))
                .unwrap()
                .is_none()
        );
        assert!(
            db.relations
                .object_verbs
                .provider()
                .get(&VerbKey::new(&child2, v2))
                .unwrap()
                .is_none()
        );

        db.audit_consistency().unwrap();
        db.stop().unwrap();
    }
}

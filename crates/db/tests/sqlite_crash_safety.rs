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

//! Crash-safety integration test for the SQLite storage engine.
//!
//! Spawns a child process that runs rapid multi-relation transactions (object creation,
//! names, flags, parent/location links, property definitions, and property updates), sends
//! `SIGKILL` mid-stream, reopens the database, and verifies that WAL recovery lands on a
//! consistent transaction boundary and accepts further commits.

#![recursion_limit = "256"]

#[cfg(feature = "engine-sqlite")]
mod tests {
    use moor_common::{
        model::{
            CommitResult, ObjFlag, ObjectKind, PropFlag, TaskPermissions, ValSet, WorldStateSource,
        },
        util::BitEnum,
    };
    use moor_db::{DatabaseConfig, EngineKind, TxDB};
    use moor_var::{NOTHING, SYSTEM_OBJECT, Symbol, Variant, v_int, v_list, v_obj, v_str};
    use std::{
        io::{BufRead, BufReader, Write},
        path::PathBuf,
        process::{Command, Stdio},
        time::Duration,
    };

    const ENV_DB_PATH: &str = "MOOR_SQLITE_CRASH_TEST_DB";
    const READY_COMMITS: i64 = 25;

    fn wizard_perms() -> TaskPermissions {
        TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new_with(ObjFlag::Wizard))
    }

    fn sqlite_config() -> DatabaseConfig {
        DatabaseConfig {
            engine: Some(EngineKind::Sqlite),
            ..Default::default()
        }
    }

    #[test]
    #[ignore = "worker entrypoint spawned by sqlite_recovers_cleanly_after_sigkill_mid_commit_stream"]
    fn sqlite_crash_safety_worker() {
        let db_path = PathBuf::from(
            std::env::var(ENV_DB_PATH).expect("MOOR_SQLITE_CRASH_TEST_DB must be set for worker"),
        );
        let (db, fresh) = TxDB::try_open(Some(&db_path), DatabaseConfig::default())
            .expect("worker failed to reopen SQLite database");
        assert!(!fresh, "worker expected pre-initialized SQLite database");

        let perms = wizard_perms();
        let counter_sym = Symbol::mk("counter");
        let history_sym = Symbol::mk("history");
        let step_sym = Symbol::mk("step_id");

        for step in 1..=20_000i64 {
            let mut tx = db.new_world_state().expect("worker new_world_state");
            let obj = tx
                .create_object(
                    &perms,
                    &SYSTEM_OBJECT,
                    &SYSTEM_OBJECT,
                    BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write,
                    ObjectKind::NextObjid,
                )
                .expect("worker create_object");
            tx.update_property(
                &perms,
                &obj,
                Symbol::mk("name"),
                &v_str(&format!("obj-{step}")),
            )
            .expect("worker update name");
            tx.move_object(&perms, &obj, &SYSTEM_OBJECT)
                .expect("worker move_object");
            tx.define_property(
                &perms,
                &obj,
                &obj,
                step_sym,
                &SYSTEM_OBJECT,
                BitEnum::new_with(PropFlag::Read),
                Some(v_int(step)),
            )
            .expect("worker define_property");

            let history = tx
                .retrieve_property(&perms, &SYSTEM_OBJECT, history_sym)
                .expect("worker retrieve history");
            let updated_history = history.push(&v_obj(obj)).expect("worker push history");
            tx.update_property(&perms, &SYSTEM_OBJECT, history_sym, &updated_history)
                .expect("worker update history");
            tx.update_property(&perms, &SYSTEM_OBJECT, counter_sym, &v_int(step))
                .expect("worker update counter");

            let commit = tx.commit().expect("worker commit");
            assert!(
                matches!(commit, CommitResult::Success { .. }),
                "worker commit failed at step {step}: {commit:?}"
            );

            if step == READY_COMMITS {
                db.wait_for_persistence()
                    .expect("worker wait_for_persistence");
                println!("READY");
                std::io::stdout().flush().expect("worker flush stdout");
            }
        }
    }

    #[test]
    fn sqlite_recovers_cleanly_after_sigkill_mid_commit_stream() {
        let tmpdir = tempfile::tempdir().expect("create tempdir");
        let db_path = tmpdir.path().join("world.db");

        // Seed #0 with counter = 0 and history = {}.
        {
            let (db, fresh) =
                TxDB::try_open(Some(&db_path), sqlite_config()).expect("create SQLite database");
            assert!(fresh);
            let perms = wizard_perms();
            let mut tx = db.new_world_state().expect("init new_world_state");
            let root = tx
                .create_object(
                    &perms,
                    &NOTHING,
                    &SYSTEM_OBJECT,
                    BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write | ObjFlag::Wizard,
                    ObjectKind::Objid(SYSTEM_OBJECT),
                )
                .expect("create #0");
            assert_eq!(root, SYSTEM_OBJECT);
            tx.update_property(&perms, &SYSTEM_OBJECT, Symbol::mk("name"), &v_str("System"))
                .expect("name #0");
            tx.define_property(
                &perms,
                &SYSTEM_OBJECT,
                &SYSTEM_OBJECT,
                Symbol::mk("counter"),
                &SYSTEM_OBJECT,
                BitEnum::new_with(PropFlag::Read) | PropFlag::Write,
                Some(v_int(0)),
            )
            .expect("define counter");
            tx.define_property(
                &perms,
                &SYSTEM_OBJECT,
                &SYSTEM_OBJECT,
                Symbol::mk("history"),
                &SYSTEM_OBJECT,
                BitEnum::new_with(PropFlag::Read) | PropFlag::Write,
                Some(v_list(&[])),
            )
            .expect("define history");
            assert!(matches!(
                tx.commit().expect("seed commit"),
                CommitResult::Success { .. }
            ));
            db.checkpoint().expect("seed checkpoint");
        }

        // Spawn the worker subprocess and SIGKILL it mid-commit-stream after READY_COMMITS.
        let exe = std::env::current_exe().expect("locate current test executable");
        let mut child = Command::new(exe)
            .arg("--exact")
            .arg("tests::sqlite_crash_safety_worker")
            .arg("--ignored")
            .arg("--nocapture")
            .env(ENV_DB_PATH, &db_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn crash-safety worker");

        let stdout = child.stdout.take().expect("capture worker stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut saw_ready = false;
        while reader.read_line(&mut line).expect("read worker stdout") > 0 {
            if line.trim() == "READY" {
                saw_ready = true;
                break;
            }
            line.clear();
        }
        assert!(saw_ready, "worker exited before signaling READY");

        // Let the worker stream additional transactions into WAL before hard kill.
        std::thread::sleep(Duration::from_millis(25));
        child.kill().expect("SIGKILL worker");
        let status = child.wait().expect("reap killed worker");
        assert!(
            !status.success(),
            "expected worker to terminate abnormally via SIGKILL, got {status}"
        );

        // Reopen with auto-detection and validate transaction-boundary consistency.
        let recovered_count;
        {
            let (db, fresh) = TxDB::try_open(Some(&db_path), DatabaseConfig::default())
                .expect("reopen SQLite database after SIGKILL");
            assert!(!fresh, "reopened database should not be fresh");

            let perms = wizard_perms();
            let tx = db.new_world_state().expect("verify new_world_state");

            let counter_var = tx
                .retrieve_property(&perms, &SYSTEM_OBJECT, Symbol::mk("counter"))
                .expect("read counter");
            let Variant::Int(counter) = counter_var.variant() else {
                panic!("expected integer counter, got {counter_var:?}");
            };
            assert!(
                counter >= READY_COMMITS,
                "expected at least {READY_COMMITS} durable commits, recovered {counter}"
            );
            recovered_count = counter;

            let history_var = tx
                .retrieve_property(&perms, &SYSTEM_OBJECT, Symbol::mk("history"))
                .expect("read history");
            let Variant::List(history_list) = history_var.variant() else {
                panic!("expected list history, got {history_var:?}");
            };
            assert_eq!(
                history_list.len() as i64,
                counter,
                "history length must match counter at transaction boundary"
            );

            let contents = tx
                .contents_of(&perms, &SYSTEM_OBJECT)
                .expect("read #0 contents");
            assert_eq!(
                contents.len() as i64,
                counter,
                "#0 contents count must match committed transaction count"
            );

            let expected_flags = BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write;
            for (idx, item) in history_list.iter().enumerate() {
                let step = (idx + 1) as i64;
                let Variant::Obj(obj) = item.variant() else {
                    panic!("expected Obj in history at index {idx}, got {item:?}");
                };
                assert!(tx.valid(&obj).expect("valid"), "object {obj} must exist");
                assert_eq!(
                    tx.name_of(&perms, &obj).expect("name_of"),
                    format!("obj-{step}")
                );
                assert_eq!(
                    tx.parent_of(&perms, &obj).expect("parent_of"),
                    SYSTEM_OBJECT
                );
                assert_eq!(
                    tx.location_of(&perms, &obj).expect("location_of"),
                    SYSTEM_OBJECT
                );
                assert_eq!(tx.flags_of(&obj).expect("flags_of"), expected_flags);
                assert_eq!(
                    tx.retrieve_property(&perms, &obj, Symbol::mk("step_id"))
                        .expect("step_id"),
                    v_int(step)
                );
                assert!(
                    contents.contains(obj),
                    "object {obj} must be present in #0 contents"
                );
            }
            drop(tx);

            // Verify the recovered database continues to accept new commits cleanly.
            let mut post_tx = db.new_world_state().expect("post-recovery tx");
            let post_obj = post_tx
                .create_object(
                    &perms,
                    &SYSTEM_OBJECT,
                    &SYSTEM_OBJECT,
                    expected_flags,
                    ObjectKind::NextObjid,
                )
                .expect("post-recovery create_object");
            let next_step = recovered_count + 1;
            post_tx
                .update_property(
                    &perms,
                    &post_obj,
                    Symbol::mk("name"),
                    &v_str(&format!("obj-{next_step}")),
                )
                .expect("post-recovery update name");
            post_tx
                .update_property(
                    &perms,
                    &SYSTEM_OBJECT,
                    Symbol::mk("counter"),
                    &v_int(next_step),
                )
                .expect("post-recovery update counter");
            assert!(matches!(
                post_tx.commit().expect("post-recovery commit"),
                CommitResult::Success { .. }
            ));
            db.checkpoint().expect("post-recovery checkpoint");
        }

        // Reopen once more to confirm post-recovery commit is durable.
        let (db, fresh) = TxDB::try_open(Some(&db_path), DatabaseConfig::default())
            .expect("final reopen after recovery");
        assert!(!fresh);
        let tx = db.new_world_state().expect("final verify tx");
        let final_counter = tx
            .retrieve_property(&wizard_perms(), &SYSTEM_OBJECT, Symbol::mk("counter"))
            .expect("read final counter");
        assert_eq!(final_counter, v_int(recovered_count + 1));
    }
}

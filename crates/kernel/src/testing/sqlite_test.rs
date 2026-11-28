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

//! Integration and scheduler-level tests for the `sqlite_*()` built-ins.

#[cfg(test)]
mod tests {
    #[cfg(feature = "sqlite")]
    use std::time::{Duration, Instant};
    use std::{
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    #[cfg(feature = "sqlite")]
    use moor_common::tasks::TaskEnding;
    use moor_common::{
        model::{CommitResult, ObjFlag, ObjectKind, PropFlag, TaskPermissions, WorldStateSource},
        tasks::{
            ConnectionDetails, Event, NarrativeEvent, NoopClientSession, NoopSystemControl,
            Session, SessionError, SessionFactory,
        },
        util::BitEnum,
    };
    use moor_db::{Database, DatabaseConfig, TxDB};
    #[cfg(feature = "sqlite")]
    use moor_var::{E_FILE, E_NONE, E_QUOTA, E_RANGE, E_TYPE, v_binary, v_err, v_float, v_str};
    use moor_var::{
        E_INVARG, E_PERM, NOTHING, Obj, SYSTEM_OBJECT, Symbol, Var, v_int, v_list, v_obj,
    };
    use uuid::Uuid;

    use crate::{
        config::{Config, FeaturesConfig, RuntimeConfig},
        tasks::{
            NoopTasksDb,
            scheduler::{Scheduler, SchedulerThreads},
        },
        testing::scheduler_test_utils::call_eval_with_features,
    };

    struct TestSessionFactory;

    impl SessionFactory for TestSessionFactory {
        fn mk_background_session(
            self: Arc<Self>,
            _player: &Obj,
        ) -> Result<Arc<dyn Session>, SessionError> {
            Ok(Arc::new(NoopClientSession::new()))
        }
    }

    struct TestEnv {
        scheduler: Scheduler,
        _threads: SchedulerThreads,
        _sqlite_tempdir: Option<tempfile::TempDir>,
        sqlite_dir: Option<PathBuf>,
        wizard: Obj,
        programmer: Obj,
        server_options: Obj,
        features: Arc<FeaturesConfig>,
    }

    impl TestEnv {
        fn new(enable_sqlite: bool) -> Self {
            let tempdir = tempfile::tempdir().unwrap();
            let dir = tempdir.path().to_path_buf();
            Self::with_options(enable_sqlite, Some(tempdir), Some(dir), Vec::new())
        }

        #[cfg(feature = "sqlite")]
        fn without_sqlite_dir(enable_sqlite: bool) -> Self {
            Self::with_options(enable_sqlite, None, None, Vec::new())
        }

        #[cfg(feature = "sqlite")]
        fn with_protected(protected_storage_paths: Vec<PathBuf>) -> Self {
            let tempdir = tempfile::tempdir().unwrap();
            let dir = tempdir.path().to_path_buf();
            Self::with_options(true, Some(tempdir), Some(dir), protected_storage_paths)
        }

        fn with_options(
            enable_sqlite: bool,
            sqlite_tempdir: Option<tempfile::TempDir>,
            sqlite_dir: Option<PathBuf>,
            protected_storage_paths: Vec<PathBuf>,
        ) -> Self {
            let (db, _) = TxDB::try_open(None, DatabaseConfig::default()).unwrap();
            let mut tx = db.new_world_state().unwrap();
            let sys = TaskPermissions::new(
                SYSTEM_OBJECT,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );

            let wizard = tx
                .create_object(
                    &sys,
                    &NOTHING,
                    &SYSTEM_OBJECT,
                    BitEnum::new_with(ObjFlag::User) | ObjFlag::Wizard | ObjFlag::Programmer,
                    ObjectKind::NextObjid,
                )
                .unwrap();
            assert_eq!(wizard, SYSTEM_OBJECT);
            let wizard_perms = TaskPermissions::new(
                wizard,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );
            let programmer = tx
                .create_object(
                    &wizard_perms,
                    &NOTHING,
                    &wizard,
                    BitEnum::new_with(ObjFlag::User) | ObjFlag::Programmer,
                    ObjectKind::NextObjid,
                )
                .unwrap();
            let server_options = tx
                .create_object(
                    &wizard_perms,
                    &NOTHING,
                    &wizard,
                    BitEnum::new_with(ObjFlag::Read),
                    ObjectKind::NextObjid,
                )
                .unwrap();
            tx.define_property(
                &wizard_perms,
                &SYSTEM_OBJECT,
                &SYSTEM_OBJECT,
                Symbol::mk("server_options"),
                &wizard,
                BitEnum::new_with(PropFlag::Read),
                Some(v_obj(server_options)),
            )
            .unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));

            let features = Arc::new(FeaturesConfig::default());
            let config = Arc::new(Config {
                features: features.clone(),
                runtime: RuntimeConfig {
                    enable_sqlite,
                    sqlite_dir: sqlite_dir.clone(),
                    protected_storage_paths,
                    ..RuntimeConfig::default()
                },
                ..Config::default()
            });

            let scheduler = Scheduler::new(
                semver::Version::new(2, 1, 0),
                Box::new(db),
                Box::new(NoopTasksDb {}),
                config,
                Arc::new(NoopSystemControl::default()),
                None,
                None,
            );
            let threads = scheduler.start(Arc::new(TestSessionFactory)).unwrap();

            Self {
                scheduler,
                _threads: threads,
                _sqlite_tempdir: sqlite_tempdir,
                sqlite_dir,
                wizard,
                programmer,
                server_options,
                features,
            }
        }

        fn eval_as(&self, who: Obj, code: &str) -> Var {
            let client = self.scheduler.client().unwrap();
            let session = Arc::new(NoopClientSession::new());
            call_eval_with_features(
                client,
                session,
                &who,
                code.to_string(),
                self.features.clone(),
            )
            .expect("eval task should finish")
        }

        fn eval_wiz(&self, code: &str) -> Var {
            self.eval_as(self.wizard, code)
        }

        fn eval_prog(&self, code: &str) -> Var {
            self.eval_as(self.programmer, code)
        }

        fn set_server_option(&self, name: &str, value: Var) {
            let mut tx = self.scheduler.database.new_world_state().unwrap();
            let wiz_perms = TaskPermissions::new(
                self.wizard,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );
            let sym = Symbol::mk(name);
            if tx
                .retrieve_property(&wiz_perms, &self.server_options, sym)
                .is_ok()
            {
                tx.update_property(&wiz_perms, &self.server_options, sym, &value)
                    .unwrap();
            } else {
                tx.define_property(
                    &wiz_perms,
                    &self.server_options,
                    &self.server_options,
                    sym,
                    &self.wizard,
                    BitEnum::new_with(PropFlag::Read),
                    Some(value),
                )
                .unwrap();
            }
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        }

        #[cfg(feature = "sqlite")]
        fn delete_server_option(&self, name: &str) {
            let mut tx = self.scheduler.database.new_world_state().unwrap();
            let wiz_perms = TaskPermissions::new(
                self.wizard,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );
            let _ = tx.delete_property(&wiz_perms, &self.server_options, Symbol::mk(name));
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        }
    }

    #[test]
    fn sqlite_builtins_require_wizard_permissions() {
        let env = TestEnv::new(true);

        for expr in [
            r#"return sqlite_open("x.db");"#,
            r#"return sqlite_close(1);"#,
            r#"return sqlite_handles();"#,
            r#"return sqlite_info(1);"#,
            r#"return sqlite_status(1);"#,
            r#"return sqlite_query(1, "select 1");"#,
            r#"return sqlite_execute(1, "select 1", {});"#,
            r#"return sqlite_prepare(1, "select 1");"#,
            r#"return sqlite_next_row(1);"#,
            r#"return sqlite_column_names(1);"#,
            r#"return sqlite_finalize(1);"#,
            r#"return sqlite_delete("x.db");"#,
            r#"return sqlite_last_insert_row_id(1);"#,
            r#"return sqlite_limit(1, "LIMIT_LENGTH", -1);"#,
            r#"return sqlite_interrupt(1);"#,
        ] {
            let r = env.eval_prog(expr);
            assert_eq!(r.as_error().map(|e| e.err_type()), Some(E_PERM), "{expr}");
        }

        assert!(!env.sqlite_dir.as_ref().unwrap().join("x.db").exists());
    }

    #[test]
    fn sqlite_gated_by_runtime_enable_sqlite() {
        let env = TestEnv::new(false);
        assert_eq!(
            env.eval_wiz(r#"return sqlite_open(":memory:");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(r#"return sqlite_open("test.db");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(r#"return sqlite_delete("test.db");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
    }

    #[test]
    fn function_info_and_help_exist_for_all_sqlite_builtins() {
        let env = TestEnv::new(true);
        for name in [
            "sqlite_open",
            "sqlite_close",
            "sqlite_handles",
            "sqlite_info",
            "sqlite_status",
            "sqlite_query",
            "sqlite_execute",
            "sqlite_prepare",
            "sqlite_next_row",
            "sqlite_column_names",
            "sqlite_finalize",
            "sqlite_delete",
            "sqlite_last_insert_row_id",
            "sqlite_limit",
            "sqlite_interrupt",
        ] {
            let info = env.eval_wiz(&format!(r#"return function_info("{name}");"#));
            assert!(info.as_list().is_some(), "function_info({name})");
            let help = env.eval_wiz(&format!(r#"return function_help("{name}");"#));
            assert!(!help.as_list().unwrap().is_empty(), "function_help({name})");
        }
    }

    #[test]
    fn invalid_and_closed_handle_semantics() {
        let env = TestEnv::new(true);
        assert_eq!(env.eval_wiz("return sqlite_handles();"), v_list(&[]));
        // ToastStunt parity: sqlite_query and sqlite_execute return E_INVARG as a value (even
        // without a catch expression).
        assert_eq!(
            env.eval_wiz(r#"return sqlite_query(987654, "select 1");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_INVARG)
        );
        assert_eq!(
            env.eval_wiz(r#"return sqlite_execute(987654, "select 1", {});"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_INVARG)
        );
        // The other handle/cursor builtins raise E_INVARG.
        for expr in [
            r#"return `sqlite_close(987654) ! ANY';"#,
            r#"return `sqlite_prepare(987654, "select 1") ! ANY';"#,
            r#"return `sqlite_info(987654) ! ANY';"#,
            r#"return `sqlite_status(987654) ! ANY';"#,
            r#"return `sqlite_last_insert_row_id(987654) ! ANY';"#,
            r#"return `sqlite_limit(987654, "LIMIT_LENGTH", -1) ! ANY';"#,
            r#"return `sqlite_interrupt(987654) ! ANY';"#,
            r#"return `sqlite_next_row(987654) ! ANY';"#,
            r#"return `sqlite_column_names(987654) ! ANY';"#,
            r#"return `sqlite_finalize(987654) ! ANY';"#,
        ] {
            assert_eq!(
                env.eval_wiz(expr).as_error().map(|e| e.err_type()),
                Some(E_INVARG),
                "{expr}"
            );
        }
    }

    #[cfg(not(feature = "sqlite"))]
    #[test]
    fn without_sqlite_feature_open_and_delete_raise_eperm() {
        let env = TestEnv::new(true);
        assert_eq!(
            env.eval_wiz(r#"return sqlite_open(":memory:");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(r#"return sqlite_delete("x.db");"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn sqlite_dir_none_allows_memory_and_refuses_file_backed() {
        let env = TestEnv::without_sqlite_dir(true);
        // :memory: and "" work without sqlite_dir.
        let r = env.eval_wiz(
            r#"
            h1 = sqlite_open(":memory:");
            h2 = sqlite_open(":memory:");
            h3 = sqlite_open("");
            try
                r1 = sqlite_execute(h1, "select 1", {});
                r2 = sqlite_execute(h2, "select 2", {});
                r3 = sqlite_execute(h3, "select 3", {});
                return {h1 != h2, r1, r2, r3, sqlite_info(h1)["path"]};
            finally
                sqlite_close(h1);
                sqlite_close(h2);
                sqlite_close(h3);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_int(1));
        assert_eq!(l[1], v_list(&[v_list(&[v_int(1)])]));
        assert_eq!(l[2], v_list(&[v_list(&[v_int(2)])]));
        assert_eq!(l[3], v_list(&[v_list(&[v_int(3)])]));
        assert_eq!(l[4], v_str(":memory:"));

        // File-backed open & delete refuse with E_PERM.
        assert_eq!(
            env.eval_wiz(r#"return `sqlite_open("foo.db") ! ANY';"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(r#"return `sqlite_delete("foo.db") ! ANY';"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn create_open_readonly_duplicate_and_delete() {
        let env = TestEnv::new(true);
        let dir = env.sqlite_dir.as_ref().unwrap().clone();

        // "rw" does not create the file -> E_NONE
        assert_eq!(
            env.eval_wiz(r#"try sqlite_open("t.db", 6, "rw"); except e (ANY) return e[1]; endtry"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_NONE)
        );
        assert!(!dir.join("t.db").exists());

        // Invalid mode -> E_INVARG
        assert_eq!(
            env.eval_wiz(r#"return `sqlite_open("t.db", 6, "w") ! ANY';"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_INVARG)
        );

        // Default "rwc" creates DB, lists handle, closes, and removes from handles.
        let r = env.eval_wiz(
            r#"
            h = sqlite_open("t.db");
            in_h = typeof(h) == TYPE_INT && (h in sqlite_handles());
            p = sqlite_info(h)["path"];
            sqlite_query(h, "create table t (a, b)");
            sqlite_close(h);
            return {in_h, !(h in sqlite_handles()), p};
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_int(1));
        assert_eq!(l[1], v_int(1));
        assert_eq!(l[2], v_str("t.db"));
        assert!(dir.join("t.db").exists());

        // Open existing with "rw" and verify persistence + duplicate open rejection.
        let r = env.eval_wiz(
            r#"
            h = sqlite_open("t.db", 6, "rw");
            try
                sqlite_execute(h, "insert into t values (1, 'one')", {});
                rows = sqlite_execute(h, "select * from t", {});
                dup = `sqlite_open("./t.db") ! ANY';
                del_open = `sqlite_delete("t.db") ! ANY';
                return {rows, dup, del_open};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_list(&[v_list(&[v_int(1), v_str("one")])]));
        assert_eq!(l[1].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[2].as_error().map(|e| e.err_type()), Some(E_INVARG));

        // Read-only mode refuses writes.
        let r = env.eval_wiz(
            r#"
            h = sqlite_open("t.db", 6, "ro");
            try
                return {sqlite_info(h)["mode"], sqlite_execute(h, "insert into t values (2, 'two')", {})};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_str("ro"));
        assert_eq!(l[1], v_str("attempt to write a readonly database"));

        // Non-database file fails on sqlite_open() with E_NONE.
        std::fs::write(dir.join("notdb.txt"), b"hello").unwrap();
        assert_eq!(
            env.eval_wiz(r#"try sqlite_open("notdb.txt"); except e (ANY) return e[1]; endtry"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_NONE)
        );

        // Create sidecar files and verify sqlite_delete removes DB + sidecars.
        std::fs::write(dir.join("t.db-wal"), b"wal").unwrap();
        std::fs::write(dir.join("t.db-shm"), b"shm").unwrap();
        std::fs::write(dir.join("t.db-journal"), b"jrn").unwrap();
        assert_eq!(env.eval_wiz(r#"return sqlite_delete("t.db");"#), v_int(0));
        assert!(!dir.join("t.db").exists());
        assert!(!dir.join("t.db-wal").exists());
        assert!(!dir.join("t.db-shm").exists());
        assert!(!dir.join("t.db-journal").exists());

        // Deleting missing DB raises E_FILE.
        assert_eq!(
            env.eval_wiz(r#"return `sqlite_delete("t.db") ! ANY';"#)
                .as_error()
                .map(|e| e.err_type()),
            Some(E_FILE)
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn value_types_options_non_finite_floats_and_invalid_utf8() {
        let env = TestEnv::new(true);

        // Full type round-trip including embedded NUL, emoji, i64::MAX, blobs, NULL, OBJ, BOOL.
        let r = env.eval_wiz(
            r#"
            h = sqlite_open(":memory:");
            try
                sqlite_query(h, "create table t (a, b, c, d, e, f, g, i)");
                nul = sqlite_execute(h, "select char(0)", {})[1][1];
                s = "héllo" + nul + "x";
                row = {-7, 2.5, s, b"AP96", E_NONE, "", #5, 9223372036854775807};
                ins = sqlite_execute(h, "insert into t values (?, ?, ?, ?, ?, ?, ?, ?)", row);
                got = sqlite_execute(h, "select * from t", {});
                types = sqlite_execute(h, "select typeof(a), typeof(b), typeof(c), typeof(d), typeof(e), typeof(f), typeof(g), typeof(i) from t", {});
                bools = sqlite_execute(h, "select ?, ?", {true, false});
                empty_blob = sqlite_execute(h, "select ?", {b""});
                no_rows = sqlite_execute(h, "select 1 where 0", {});
                non_utf8_exec = sqlite_execute(h, "select cast(x'ff41' as text)", {});
                non_utf8_query = sqlite_query(h, "select cast(x'ff41' as text)");
                inf_exec = sqlite_execute(h, "select 9e999, -9e999", {});
                inf_query = sqlite_query(h, "select 9e999, -9e999");
                c = sqlite_prepare(h, "select 9e999, -9e999, cast(x'ff41' as text)");
                inf_cursor = sqlite_next_row(c);
                sqlite_finalize(c);
                return {ins == {}, got == {row}, types, bools, empty_blob, no_rows, non_utf8_exec, non_utf8_query, inf_exec, inf_query, inf_cursor};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_int(1));
        assert_eq!(l[1], v_int(1));
        assert_eq!(
            l[2],
            v_list(&[v_list(&[
                v_str("integer"),
                v_str("real"),
                v_str("text"),
                v_str("blob"),
                v_str("null"),
                v_str("text"),
                v_str("text"),
                v_str("integer"),
            ])])
        );
        assert_eq!(l[3], v_list(&[v_list(&[v_int(1), v_int(0)])]));
        assert_eq!(l[4], v_list(&[v_list(&[v_binary(vec![])])]));
        assert_eq!(l[5], v_list(&[]));
        assert_eq!(l[6], v_list(&[v_list(&[v_binary(vec![0xff, b'A'])])]));
        assert_eq!(l[7], v_list(&[v_list(&[v_binary(vec![0xff, b'A'])])]));
        assert_eq!(l[8], v_list(&[v_list(&[v_str("Inf"), v_str("-Inf")])]));
        assert_eq!(l[9], v_list(&[v_list(&[v_str("Inf"), v_str("-Inf")])]));
        assert_eq!(
            l[10],
            v_list(&[v_str("Inf"), v_str("-Inf"), v_binary(vec![0xff, b'A'])])
        );

        // Options: 0 (no parse_types), 2 (no parse_objects), 14 (sanitize_strings).
        let r = env.eval_wiz(
            r#"
            h0 = sqlite_open(":memory:", 0);
            h2 = sqlite_open(":memory:", 2);
            h14 = sqlite_open(":memory:", 14);
            try
                r0 = sqlite_execute(h0, "select ?, ?, ?, ?, null", {5, 2.5, "x", #5});
                r0_bin = sqlite_execute(h0, "select cast(x'ff41' as text), x'ff42'", {});
                r0_qbin = sqlite_query(h0, "select x'ff43'");
                r2 = sqlite_execute(h2, "select ?", {#5});
                r14_e = sqlite_execute(h14, "select 'a' || char(10) || 'b'", {});
                r14_q = sqlite_query(h14, "select 'a' || char(10) || 'b'");
                return {r0, r0_bin, r0_qbin, r2, r14_e, r14_q};
            finally
                sqlite_close(h0);
                sqlite_close(h2);
                sqlite_close(h14);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(
            l[0],
            v_list(&[v_list(&[
                v_str("5"),
                v_str("2.5"),
                v_str("x"),
                v_str("#5"),
                v_err(E_NONE),
            ])])
        );
        // Lossless TYPE_BINARY even with SQLITE_PARSE_TYPES off and in sqlite_query.
        assert_eq!(
            l[1],
            v_list(&[v_list(&[
                v_binary(vec![0xff, b'A']),
                v_binary(vec![0xff, b'B']),
            ])])
        );
        assert_eq!(l[2], v_list(&[v_list(&[v_binary(vec![0xff, b'C'])])]));
        assert_eq!(l[3], v_list(&[v_list(&[v_str("#5")])]));
        assert_eq!(l[4], v_list(&[v_list(&[v_str("a\tb")])]));
        assert_eq!(l[5], v_list(&[v_list(&[v_str("a\tb")])]));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn parameters_named_positional_errors_query_headers_and_cursors() {
        let env = TestEnv::new(true);

        let r = env.eval_wiz(
            r#"
            h = sqlite_open(":memory:");
            try
                r_list = `sqlite_execute(h, "select ?", {{}}) ! ANY';
                r_err = `sqlite_execute(h, "select ?", {E_PERM}) ! ANY';
                r_type = `sqlite_execute(h, "select ?", 1) ! ANY';
                r_key = `sqlite_execute(h, "select :a", [1 -> 1]) ! ANY';
                too_many = sqlite_execute(h, "select ?", {1, 2});
                no_param = sqlite_execute(h, "select :a", ["b" -> 1]);
                missing_null = sqlite_execute(h, "select ?, ?", {1});
                named = sqlite_execute(h, "select :a, @b, $c, :a", ["a" -> 1, "@b" -> "two", "c" -> 3]);

                // SQL injection safety
                sqlite_execute(h, "create table t (a)", {});
                sqlite_execute(h, "insert into t values (?)", {"x'); drop table t; --"});
                inj = sqlite_execute(h, "select a from t", {});

                // SQL errors as strings, NUL in SQL as E_INVARG
                err1 = sqlite_execute(h, "select nonsense from", {});
                err2 = sqlite_execute(h, "select * from nowhere", {});
                err3 = sqlite_query(h, "select * from nowhere");
                nul = sqlite_execute(h, "select char(0)", {})[1][1];
                err_nul = `sqlite_query(h, "select 1" + nul) ! ANY';

                // Multi-statement sqlite_query + headers
                q_multi = sqlite_query(h, "create table q (a, b, c, d); insert into q values (1, 2.5, 'a', null)");
                q_vals = sqlite_query(h, "select a, b, c, d from q");
                q_hdr = sqlite_query(h, "select 1 as a, 'x' as b", 1);

                // Cursors
                sqlite_execute(h, "create table cur (n, s)", {});
                sqlite_execute(h, "insert into cur values (1, 'one'), (2, 'two'), (3, 'three')", {});
                c = sqlite_prepare(h, "select n, s from cur where n < ? order by n", {3});
                c_cols = sqlite_column_names(c);
                c_close_blocked = `sqlite_close(h) ! ANY';
                c_count = sqlite_info(h)["cursors"];
                c_r1 = sqlite_next_row(c);
                c_r2 = sqlite_next_row(c);
                c_r3 = sqlite_next_row(c);
                c_r4 = `sqlite_next_row(c) ! ANY';

                c2 = sqlite_prepare(h, "select :x", ["x" -> 5]);
                c2_r1 = sqlite_next_row(c2);
                c2_fin = sqlite_finalize(c2);

                prep_err = sqlite_prepare(h, "select * from nowhere");
                prep_multi = sqlite_prepare(h, "select 1; select 2");
                c_after = sqlite_info(h)["cursors"];

                // info == status, changes, last_insert_row_id, limit, REGEXP
                st_eq = sqlite_status(h) == sqlite_info(h);
                sqlite_execute(h, "create table ins (a)", {});
                sqlite_execute(h, "insert into ins values (7)", {});
                info = sqlite_info(h);
                last_id = sqlite_last_insert_row_id(h);
                old_lim = sqlite_limit(h, "LIMIT_LENGTH", 500000);
                cur_lim = sqlite_limit(h, 0, -1);
                bad_lim = `sqlite_limit(h, "BAD_LIMIT", 10) ! ANY';
                re_ok = sqlite_execute(h, "select 'foobar' regexp '^foo.*r$', 'nope' regexp '^foo'", {});

                return {
                    r_list, r_err, r_type, r_key,
                    too_many, no_param, missing_null, named, inj,
                    err1, err2, err3, err_nul,
                    q_multi, q_vals, q_hdr,
                    c_cols, c_close_blocked, c_count, c_r1, c_r2, c_r3, c_r4,
                    c2_r1, c2_fin, prep_err, prep_multi, c_after,
                    st_eq, info["changes"], info["last_insert_rowid"], last_id,
                    old_lim > 0, cur_lim, bad_lim, re_ok
                };
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0].as_error().map(|e| e.err_type()), Some(E_TYPE));
        assert_eq!(l[1].as_error().map(|e| e.err_type()), Some(E_TYPE));
        assert_eq!(l[2].as_error().map(|e| e.err_type()), Some(E_TYPE));
        assert_eq!(l[3].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[4], v_str("Too many parameters"));
        assert_eq!(l[5], v_str("No such parameter: b"));
        assert_eq!(l[6], v_list(&[v_list(&[v_int(1), v_err(E_NONE)])]));
        assert_eq!(
            l[7],
            v_list(&[v_list(&[v_int(1), v_str("two"), v_int(3), v_int(1)])])
        );
        assert_eq!(l[8], v_list(&[v_list(&[v_str("x'); drop table t; --")])]));
        assert_eq!(l[9], v_str("incomplete input"));
        assert_eq!(l[10], v_str("no such table: nowhere"));
        assert_eq!(l[11], v_str("no such table: nowhere"));
        assert_eq!(l[12].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[13], v_list(&[]));
        assert_eq!(
            l[14],
            v_list(&[v_list(&[v_int(1), v_float(2.5), v_str("a"), v_err(E_NONE)])])
        );
        assert_eq!(
            l[15],
            v_list(&[v_list(&[
                v_list(&[v_str("a"), v_int(1)]),
                v_list(&[v_str("b"), v_str("x")]),
            ])])
        );
        assert_eq!(l[16], v_list(&[v_str("n"), v_str("s")]));
        assert_eq!(l[17].as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(l[18], v_int(1));
        assert_eq!(l[19], v_list(&[v_int(1), v_str("one")]));
        assert_eq!(l[20], v_list(&[v_int(2), v_str("two")]));
        assert_eq!(l[21], v_int(0));
        assert_eq!(l[22].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[23], v_list(&[v_int(5)]));
        assert_eq!(l[24], v_int(0));
        assert_eq!(l[25], v_str("no such table: nowhere"));
        assert_eq!(l[26], v_str("Only one SQL statement per cursor"));
        assert_eq!(l[27], v_int(0));
        assert_eq!(l[28], v_int(1));
        assert_eq!(l[29], v_int(1));
        assert_eq!(l[30], v_int(1));
        assert_eq!(l[31], v_int(1));
        assert_eq!(l[32], v_int(1));
        assert_eq!(l[33], v_int(500000));
        assert_eq!(l[34].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[35], v_list(&[v_list(&[v_int(1), v_int(0)])]));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn authorizer_denies_literal_and_non_literal_attach_and_vacuum_into() {
        let env = TestEnv::new(true);
        let dir = env.sqlite_dir.as_ref().unwrap().clone();

        let r = env.eval_wiz(
            r#"
            h = sqlite_open("auth.db");
            try
                a1 = sqlite_query(h, "attach 'other1.db' as o");
                a2 = sqlite_query(h, "attach 'other' || '2.db' as o");
                a3 = sqlite_execute(h, "attach ? as o", {"other3.db"});
                v_into = sqlite_execute(h, "vacuum into 'other4.db'", {});
                v_plain = sqlite_execute(h, "vacuum", {});
                return {a1, a2, a3, v_into, v_plain};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_str("not authorized"));
        assert_eq!(l[1], v_str("not authorized"));
        assert_eq!(l[2], v_str("not authorized"));
        assert_eq!(l[3], v_str("authorization denied"));
        assert_eq!(l[4], v_list(&[]));

        for name in ["other1.db", "other2.db", "other3.db", "other4.db"] {
            assert!(!dir.join(name).exists(), "{name} should not exist");
            assert!(
                !std::path::Path::new(name).exists(),
                "{name} should not exist in cwd"
            );
        }
    }

    #[cfg(all(feature = "sqlite", unix))]
    #[test]
    fn servers_own_database_and_sidecars_cannot_be_opened_or_deleted() {
        let own_dir = tempfile::tempdir().unwrap();
        let own_db = own_dir.path().join("world.db");
        let own_wal = own_dir.path().join("world.db-wal");
        let own_lck = own_dir.path().join("world.db-lck");
        std::fs::write(&own_db, b"world").unwrap();
        std::fs::write(&own_wal, b"wal").unwrap();
        std::fs::write(&own_lck, b"lck").unwrap();

        let env = TestEnv::with_protected(vec![own_db.clone()]);
        let sandbox = env.sqlite_dir.as_ref().unwrap();
        std::os::unix::fs::symlink(&own_db, sandbox.join("own.db")).unwrap();
        std::os::unix::fs::symlink(&own_wal, sandbox.join("own_wal.db")).unwrap();
        std::os::unix::fs::symlink(&own_lck, sandbox.join("own_lck.db")).unwrap();
        std::os::unix::fs::symlink(
            own_dir.path().join("world.db-shm"),
            sandbox.join("own_dangling.db"),
        )
        .unwrap();

        for name in ["own.db", "own_wal.db", "own_lck.db", "own_dangling.db"] {
            assert_eq!(
                env.eval_wiz(&format!(r#"return `sqlite_open("{name}") ! ANY';"#))
                    .as_error()
                    .map(|e| e.err_type()),
                Some(E_PERM),
                "open {name}"
            );
            assert_eq!(
                env.eval_wiz(&format!(r#"return `sqlite_delete("{name}") ! ANY';"#))
                    .as_error()
                    .map(|e| e.err_type()),
                Some(E_PERM),
                "delete {name}"
            );
            assert!(sandbox.join(name).symlink_metadata().is_ok());
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn results_obey_size_limits_and_quotas() {
        let env = TestEnv::new(true);
        env.set_server_option("max_list_value_bytes", v_int(2000));
        env.set_server_option("max_string_concat", v_int(64));

        let r = env.eval_wiz(
            r#"
            h = sqlite_open(":memory:");
            try
                r_exec = sqlite_execute(h, "with recursive n(i) as (select 1 union all select i + 1 from n where i < 1000) select i from n", {});
                r_query = sqlite_query(h, "with recursive n(i) as (select 1 union all select i + 1 from n where i < 1000) select i from n");
                r_str = sqlite_execute(h, "select printf('%0100d', 1)", {});
                r_ok = length(sqlite_execute(h, "select 1 union all select 2 union all select 3", {}));
                return {r_exec, r_query, r_str, r_ok};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        env.delete_server_option("max_list_value_bytes");
        env.delete_server_option("max_string_concat");

        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_str("Result too large"));
        assert_eq!(l[1], v_str("Result too large"));
        assert_eq!(l[2], v_str("Result too large"));
        assert_eq!(l[3], v_int(3));

        // Handle & cursor quotas.
        env.set_server_option("sqlite_max_handles", v_int(1));
        env.set_server_option("sqlite_max_cursors", v_int(1));
        let r = env.eval_wiz(
            r#"
            h = sqlite_open(":memory:");
            try
                h_quota = `sqlite_open(":memory:") ! ANY';
                c = sqlite_prepare(h, "select 1");
                c_quota = `sqlite_prepare(h, "select 2") ! ANY';
                sqlite_finalize(c);
                return {h_quota, c_quota};
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        let l = r.as_list().unwrap();
        assert_eq!(l[0].as_error().map(|e| e.err_type()), Some(E_QUOTA));
        assert_eq!(l[1].as_error().map(|e| e.err_type()), Some(E_QUOTA));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn busy_cursor_interrupt_resume_refusal_and_kill_stops_infinite_cte() {
        let env = TestEnv::new(true);
        let client = env.scheduler.client().unwrap();

        let h = env
            .eval_wiz(r#"return sqlite_open(":memory:");"#)
            .as_integer()
            .unwrap();

        // 1. Infinite recursive CTE in sqlite_execute stopped by kill_task via progress_handler,
        //    while a second queued task on the SAME handle completes normally!
        let inf_handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                format!(
                    r#"return sqlite_execute({h}, "with recursive n(i) as (select 1 union all select i + 1 from n) select count(*) from n", {{}});"#
                ),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let inf_tid = inf_handle.task_id();

        // Wait until the infinite CTE is running (locks >= 1).
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            let locks = env
                .eval_wiz(&format!(r#"return sqlite_info({h})["locks"];"#))
                .as_integer()
                .unwrap();
            if locks >= 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        // resume() on the waiting SQLite task must refuse with E_INVARG.
        assert_eq!(
            env.eval_wiz(&format!("return resume({inf_tid});"))
                .as_error()
                .map(|e| e.err_type()),
            Some(E_INVARG)
        );

        // Queue a second query AND a sqlite_limit call behind the infinite CTE on the same handle.
        let queued_handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                format!(r#"return sqlite_execute({h}, "select 42", {{}});"#),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let limit_handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                format!(r#"return sqlite_limit({h}, "LIMIT_LENGTH", -1);"#),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        std::thread::sleep(Duration::from_millis(20));

        // Kill the infinite CTE task; progress_handler must abort it promptly!
        assert_eq!(
            env.eval_wiz(&format!("return kill_task({inf_tid});")),
            v_int(0)
        );

        // Queued query must NOT be interrupted and must return {{42}}.
        let mut got_queued = None;
        let q_deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < q_deadline {
            match queued_handle
                .receiver()
                .recv_timeout(Duration::from_millis(50))
            {
                Ok((_, outcome)) => match outcome.ending {
                    TaskEnding::Suspended => continue,
                    TaskEnding::Completed(v) => {
                        got_queued = Some(v);
                        break;
                    }
                    other => panic!("unexpected queued ending: {other:?}"),
                },
                Err(flume::RecvTimeoutError::Timeout) => continue,
                Err(e) => panic!("queued recv error: {e:?}"),
            }
        }
        assert_eq!(got_queued, Some(v_list(&[v_list(&[v_int(42)])])));

        let mut got_limit = None;
        let l_deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < l_deadline {
            match limit_handle
                .receiver()
                .recv_timeout(Duration::from_millis(50))
            {
                Ok((_, outcome)) => match outcome.ending {
                    TaskEnding::Suspended => continue,
                    TaskEnding::Completed(v) => {
                        got_limit = Some(v);
                        break;
                    }
                    other => panic!("unexpected limit ending: {other:?}"),
                },
                Err(flume::RecvTimeoutError::Timeout) => continue,
                Err(e) => panic!("limit recv error: {e:?}"),
            }
        }
        assert!(got_limit.and_then(|v| v.as_integer()).unwrap_or(0) > 0);

        // 2. Infinite recursive CTE in sqlite_next_row(c) stopped by kill_task, and busy cursor
        //    refuses concurrent next_row/finalize/close with E_PERM.
        let c = env
            .eval_wiz(&format!(
                r#"return sqlite_prepare({h}, "with recursive n(i) as (select 1 union all select i + 1 from n) select count(*) from n");"#
            ))
            .as_integer()
            .unwrap();
        let cur_handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                format!(r#"return sqlite_next_row({c});"#),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let cur_tid = cur_handle.task_id();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            let locks = env
                .eval_wiz(&format!(r#"return sqlite_info({h})["locks"];"#))
                .as_integer()
                .unwrap();
            if locks >= 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(
            env.eval_wiz(&format!(r#"return `sqlite_next_row({c}) ! ANY';"#))
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(&format!(r#"return `sqlite_finalize({c}) ! ANY';"#))
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );
        assert_eq!(
            env.eval_wiz(&format!(r#"return `sqlite_close({h}) ! ANY';"#))
                .as_error()
                .map(|e| e.err_type()),
            Some(E_PERM)
        );

        // Kill the cursor task -> progress_handler aborts step & auto-finalizes cursor -> locks == 0!
        assert_eq!(
            env.eval_wiz(&format!("return kill_task({cur_tid});")),
            v_int(0)
        );
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut locks = 99;
        while Instant::now() < deadline {
            locks = env
                .eval_wiz(&format!(r#"return sqlite_info({h})["locks"];"#))
                .as_integer()
                .unwrap();
            if locks == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(locks, 0);

        // 3. sqlite_interrupt(h) stops an infinite CTE in sqlite_query and returns "interrupted".
        let q_handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                format!(
                    r#"return sqlite_query({h}, "with recursive n(i) as (select 1 union all select i + 1 from n) select count(*) from n");"#
                ),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            let locks = env
                .eval_wiz(&format!(r#"return sqlite_info({h})["locks"];"#))
                .as_integer()
                .unwrap();
            if locks >= 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            env.eval_wiz(&format!("return sqlite_interrupt({h});")),
            v_int(0)
        );

        let mut got_int = None;
        let i_deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < i_deadline {
            match q_handle.receiver().recv_timeout(Duration::from_millis(50)) {
                Ok((_, outcome)) => match outcome.ending {
                    TaskEnding::Suspended => continue,
                    TaskEnding::Completed(v) => {
                        got_int = Some(v);
                        break;
                    }
                    other => panic!("unexpected interrupt ending: {other:?}"),
                },
                Err(flume::RecvTimeoutError::Timeout) => continue,
                Err(e) => panic!("interrupt recv error: {e:?}"),
            }
        }
        assert_eq!(got_int, Some(v_str("interrupted")));
        assert_eq!(
            env.eval_wiz(&format!("return sqlite_close({h});")),
            v_int(0)
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn concurrent_rwc_opens_and_open_delete_serialize_cleanly() {
        let env = TestEnv::new(true);
        let client = env.scheduler.client().unwrap();

        // Two simultaneous rwc opens of a brand-new file via equivalent paths: exactly one succeeds,
        // the other gets E_INVARG ("Database already open").
        let h1 = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return `sqlite_open("race.db") ! ANY';"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let h2 = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return `sqlite_open("./race.db") ! ANY';"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();

        let wait_result = |handle: crate::tasks::TaskHandle| -> Var {
            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline {
                match handle.receiver().recv_timeout(Duration::from_millis(50)) {
                    Ok((_, outcome)) => match outcome.ending {
                        TaskEnding::Suspended => continue,
                        TaskEnding::Completed(v) => return v,
                        other => panic!("unexpected ending: {other:?}"),
                    },
                    Err(flume::RecvTimeoutError::Timeout) => continue,
                    Err(e) => panic!("recv err: {e:?}"),
                }
            }
            panic!("timed out");
        };

        let r1 = wait_result(h1);
        let r2 = wait_result(h2);
        let ok_handles: Vec<i64> = [&r1, &r2].iter().filter_map(|v| v.as_integer()).collect();
        let errs: Vec<_> = [&r1, &r2]
            .iter()
            .filter_map(|v| v.as_error().map(|e| e.err_type()))
            .collect();
        assert_eq!(ok_handles.len(), 1, "r1={r1:?}, r2={r2:?}");
        assert_eq!(errs, vec![E_INVARG], "r1={r1:?}, r2={r2:?}");

        let open_h = ok_handles[0];
        assert_eq!(
            env.eval_wiz(&format!("return sqlite_close({open_h});")),
            v_int(0)
        );

        // Concurrent open and delete on the now-existing closed file: either delete wins (and open
        // recreates a valid DB) or open wins (and delete fails with E_INVARG). Never an open handle
        // pointing at a deleted file.
        let ho = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return `sqlite_open("race.db", 6, "rw") ! ANY';"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let hd = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return `sqlite_delete("race.db") ! ANY';"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let ro = wait_result(ho);
        let rd = wait_result(hd);
        if let Some(h) = ro.as_integer() {
            // Open won -> delete must have been rejected with E_INVARG, and file still exists.
            assert_eq!(rd.as_error().map(|e| e.err_type()), Some(E_INVARG));
            assert!(env.sqlite_dir.as_ref().unwrap().join("race.db").exists());
            assert_eq!(
                env.eval_wiz(&format!("return sqlite_close({h});")),
                v_int(0)
            );
            assert_eq!(
                env.eval_wiz(r#"return sqlite_delete("race.db");"#),
                v_int(0)
            );
        } else {
            // Delete won -> open ("rw") failed with E_NONE, file is gone.
            assert_eq!(ro.as_error().map(|e| e.err_type()), Some(E_NONE));
            assert_eq!(rd, v_int(0));
            assert!(!env.sqlite_dir.as_ref().unwrap().join("race.db").exists());
        }
    }

    struct ConflictInjectingSession {
        database: Arc<dyn Database>,
        wizard: Obj,
        server_options: Obj,
        injected_pre: AtomicBool,
        injected_post: AtomicBool,
    }

    impl ConflictInjectingSession {
        fn bump_counter(&self, new_val: i64) {
            let mut tx = self.database.new_world_state().unwrap();
            let wiz_perms = TaskPermissions::new(
                self.wizard,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );
            tx.update_property(
                &wiz_perms,
                &self.server_options,
                Symbol::mk("conflict_counter"),
                &v_int(new_val),
            )
            .unwrap();
            assert!(matches!(tx.commit().unwrap(), CommitResult::Success { .. }));
        }
    }

    impl Session for ConflictInjectingSession {
        fn commit(&self) -> Result<(), SessionError> {
            Ok(())
        }
        fn rollback(&self) -> Result<(), SessionError> {
            Ok(())
        }
        fn fork(self: Arc<Self>) -> Result<Arc<dyn Session>, SessionError> {
            Ok(self)
        }
        fn request_input(
            &self,
            _player: Obj,
            _input_request_id: Uuid,
            _metadata: Option<Vec<(Symbol, Var)>>,
        ) -> Result<(), SessionError> {
            Ok(())
        }
        fn send_event(&self, _player: Obj, event: Box<NarrativeEvent>) -> Result<(), SessionError> {
            if let Event::Notify { value, .. } = event.event()
                && let Some(text) = value.as_string()
            {
                if text == "pre" && !self.injected_pre.swap(true, Ordering::SeqCst) {
                    self.bump_counter(100);
                } else if text == "post" && !self.injected_post.swap(true, Ordering::SeqCst) {
                    self.bump_counter(200);
                }
            }
            Ok(())
        }
        fn log_event(&self, _player: Obj, _event: Box<NarrativeEvent>) -> Result<(), SessionError> {
            Ok(())
        }
        fn send_system_msg(&self, _player: Obj, _msg: &str) -> Result<(), SessionError> {
            Ok(())
        }
        fn notify_shutdown(&self, _msg: Option<String>) -> Result<(), SessionError> {
            Ok(())
        }
        fn connection_name(&self, _player: Obj) -> Result<String, SessionError> {
            Ok(String::new())
        }
        fn disconnect(&self, _player: Obj) -> Result<(), SessionError> {
            Ok(())
        }
        fn connected_players(&self, _include_all: bool) -> Result<Vec<Obj>, SessionError> {
            Ok(vec![])
        }
        fn connected_seconds(&self, _player: Obj) -> Result<f64, SessionError> {
            Ok(0.0)
        }
        fn idle_seconds(&self, _player: Obj) -> Result<f64, SessionError> {
            Ok(0.0)
        }
        fn connections(&self, _player: Option<Obj>) -> Result<Vec<Obj>, SessionError> {
            Ok(vec![])
        }
        fn connection_details(
            &self,
            _player: Option<Obj>,
        ) -> Result<Vec<ConnectionDetails>, SessionError> {
            Ok(vec![])
        }
        fn connection_attributes(&self, _obj: Obj) -> Result<Var, SessionError> {
            Ok(v_list(&[]))
        }
        fn set_connection_attribute(
            &self,
            _connection_obj: Obj,
            _key: Symbol,
            _value: Var,
        ) -> Result<(), SessionError> {
            Ok(())
        }
    }

    #[test]
    fn transaction_conflict_launches_sqlite_job_only_once() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.sqlite_manager.clone();

        let (tx, _rx) = flume::unbounded();
        mgr.insert_test_handle(1, tx);
        mgr.set_test_hook(Some(Box::new(|_, _| Some(Ok(v_list(&[v_int(42)]))))));

        env.set_server_option("conflict_counter", v_int(0));

        let session = Arc::new(ConflictInjectingSession {
            database: env.scheduler.database.clone(),
            wizard: env.wizard,
            server_options: env.server_options,
            injected_pre: AtomicBool::new(false),
            injected_post: AtomicBool::new(false),
        });
        let client = env.scheduler.client().unwrap();
        let code = r#"
            v = $server_options.conflict_counter;
            $server_options.conflict_counter = v + 1;
            notify(player, "pre");
            x = sqlite_execute(1, "SELECT 42", {});
            v2 = $server_options.conflict_counter;
            $server_options.conflict_counter = v2 + 1;
            notify(player, "post");
            return {x, $server_options.conflict_counter};
        "#
        .to_string();
        let r = call_eval_with_features(
            client,
            session.clone(),
            &env.wizard,
            code,
            env.features.clone(),
        )
        .expect("eval task should finish");

        assert!(session.injected_pre.load(Ordering::SeqCst));
        assert!(session.injected_post.load(Ordering::SeqCst));
        assert_eq!(r, v_list(&[v_list(&[v_int(42)]), v_int(201)]));
        assert_eq!(mgr.launched_job_count(), 1);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn conflict_retry_safety_for_close_finalize_limit_and_finally_blocks() {
        let env = TestEnv::new(true);
        env.set_server_option("conflict_counter", v_int(0));

        // 1. Pre- and post-conflict around sqlite_limit (must return original limit, not mutated
        //    value from a retried attempt), sqlite_finalize, and sqlite_close!
        let h = env
            .eval_wiz(r#"return sqlite_open(":memory:");"#)
            .as_integer()
            .unwrap();
        let orig_limit = env
            .eval_wiz(&format!(r#"return sqlite_limit({h}, "LIMIT_LENGTH", -1);"#))
            .as_integer()
            .unwrap();
        let c = env
            .eval_wiz(&format!(r#"return sqlite_prepare({h}, "select 1");"#))
            .as_integer()
            .unwrap();

        let run_with_conflicts = |code: String| -> Var {
            let session = Arc::new(ConflictInjectingSession {
                database: env.scheduler.database.clone(),
                wizard: env.wizard,
                server_options: env.server_options,
                injected_pre: AtomicBool::new(false),
                injected_post: AtomicBool::new(false),
            });
            let client = env.scheduler.client().unwrap();
            let r = call_eval_with_features(
                client,
                session.clone(),
                &env.wizard,
                code,
                env.features.clone(),
            )
            .expect("eval task should finish");
            assert!(session.injected_pre.load(Ordering::SeqCst));
            assert!(session.injected_post.load(Ordering::SeqCst));
            r
        };

        let r_lim = run_with_conflicts(format!(
            r#"
            v = $server_options.conflict_counter;
            $server_options.conflict_counter = v + 1;
            notify(player, "pre");
            prev = sqlite_limit({h}, "LIMIT_LENGTH", 123456);
            v2 = $server_options.conflict_counter;
            $server_options.conflict_counter = v2 + 1;
            notify(player, "post");
            return prev;
            "#
        ));
        assert_eq!(r_lim, v_int(orig_limit));

        let r_fin = run_with_conflicts(format!(
            r#"
            v = $server_options.conflict_counter;
            $server_options.conflict_counter = v + 1;
            notify(player, "pre");
            f = sqlite_finalize({c});
            v2 = $server_options.conflict_counter;
            $server_options.conflict_counter = v2 + 1;
            notify(player, "post");
            return f;
            "#
        ));
        assert_eq!(r_fin, v_int(0));

        let r_cls = run_with_conflicts(format!(
            r#"
            v = $server_options.conflict_counter;
            $server_options.conflict_counter = v + 1;
            notify(player, "pre");
            cl = sqlite_close({h});
            v2 = $server_options.conflict_counter;
            $server_options.conflict_counter = v2 + 1;
            notify(player, "post");
            return cl;
            "#
        ));
        assert_eq!(r_cls, v_int(0));
        assert_eq!(env.eval_wiz("return sqlite_handles();"), v_list(&[]));

        // 2. try ... finally sqlite_close(h); endtry on exception unwind preserves exception and
        //    closes handle cleanly.
        let r_exc = env.eval_wiz(
            r#"
            h = sqlite_open(":memory:");
            try
                raise(E_RANGE, "boom");
            finally
                sqlite_close(h);
            endtry
            "#,
        );
        assert_eq!(r_exc.as_error().map(|e| e.err_type()), Some(E_RANGE));
        assert_eq!(env.eval_wiz("return sqlite_handles();"), v_list(&[]));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn scheduler_stop_closes_all_handles_and_ends_workers() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.sqlite_manager.clone();

        let _h = env
            .eval_wiz(r#"return sqlite_open(":memory:");"#)
            .as_integer()
            .unwrap();
        assert_eq!(mgr.list_handles().len(), 1);
        assert_eq!(mgr.active_worker_count(), 1);

        mgr.close_all();
        assert!(mgr.list_handles().is_empty());

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && mgr.active_worker_count() > 0 {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(mgr.active_worker_count(), 0);
    }
}

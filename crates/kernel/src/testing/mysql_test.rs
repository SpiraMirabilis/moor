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

//! Integration and scheduler-level tests for the `mysql_*()` built-ins.
//!
//! Offline tests always run. Live server tests run when `MOO_TEST_MYSQL` is set to
//! `host:port:user:password:database` (and `moor-kernel` is built with `--features mysql`).

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    };

    use moor_common::{
        model::{CommitResult, ObjFlag, ObjectKind, PropFlag, TaskPermissions, WorldStateSource},
        tasks::{
            ConnectionDetails, Event, NarrativeEvent, NoopClientSession, NoopSystemControl,
            Session, SessionError, SessionFactory,
        },
        util::BitEnum,
    };
    use moor_db::{Database, DatabaseConfig, TxDB};
    use moor_var::{
        E_INVARG, E_PERM, E_TYPE, NOTHING, Obj, SYSTEM_OBJECT, Symbol, Var, v_int, v_list, v_obj,
        v_str,
    };
    #[cfg(feature = "mysql")]
    use moor_var::{E_NONE, E_QUOTA, v_binary, v_err, v_float, v_map};
    use moor_vm::MysqlTaskOp;
    #[cfg(feature = "mysql")]
    use moor_vm::{MysqlConnectionOptions, RedactedPassword};
    use uuid::Uuid;

    use crate::{
        config::{Config, FeaturesConfig, RuntimeConfig},
        tasks::{
            NoopTasksDb,
            mysql::AdmittedMysqlOp,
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
        wizard: Obj,
        programmer: Obj,
        server_options: Obj,
        features: Arc<FeaturesConfig>,
    }

    impl TestEnv {
        fn new(enable_mysql: bool) -> Self {
            let (db, _) = TxDB::try_open(None, DatabaseConfig::default()).unwrap();
            let mut tx = db.new_world_state().unwrap();
            let sys = TaskPermissions::new(
                SYSTEM_OBJECT,
                BitEnum::new_with(ObjFlag::Wizard) | ObjFlag::Programmer,
            );

            // Create #0 (SYSTEM_OBJECT) first as wizard & programmer.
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
                    enable_mysql,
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

        #[cfg(feature = "mysql")]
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
    fn mysql_builtins_require_wizard_permissions() {
        let env = TestEnv::new(true);

        for expr in [
            r#"return mysql_connections();"#,
            r#"return mysql_connect("127.0.0.1", 3306, "u", "p", "d");"#,
            r#"return mysql_query(#-2, "SELECT 1");"#,
            r#"return mysql_execute(#-2, "SELECT 1");"#,
            r#"return mysql_next_row(#-2);"#,
            r#"return mysql_field_names(#-2);"#,
            r#"return mysql_set_options(#-2, []);"#,
            r#"return mysql_status(#-2);"#,
            r#"return mysql_ping(#-2);"#,
            r#"return mysql_close(#-2);"#,
        ] {
            let r = env.eval_prog(expr);
            assert_eq!(r.as_error().map(|e| e.err_type()), Some(E_PERM), "{expr}");
        }

        // mysql_escape_string is callable by non-wizards.
        assert_eq!(
            env.eval_prog(r#"return mysql_escape_string("it's");"#),
            v_str("it\\'s")
        );
    }

    #[test]
    fn mysql_connect_gated_by_runtime_enable_mysql() {
        let env = TestEnv::new(false);
        let r = env.eval_wiz(r#"return mysql_connect("127.0.0.1", 3306, "u", "p", "d");"#);
        assert_eq!(r.as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(
            env.eval_wiz(r#"return mysql_escape_string("a\\b");"#),
            v_str("a\\\\b")
        );
    }

    #[test]
    fn unknown_connections_and_escape_string() {
        let env = TestEnv::new(true);

        assert_eq!(env.eval_wiz("return mysql_connections();"), v_list(&[]));
        assert_eq!(env.eval_wiz("return mysql_ping(#-12345);"), v_int(0));
        assert_eq!(env.eval_wiz("return mysql_close(#-12345);"), v_int(0));
        assert_eq!(env.eval_wiz("return mysql_close(#-12345, 1);"), v_int(0));

        for expr in [
            r#"return mysql_query(#-12345, "SELECT 1");"#,
            r#"return mysql_execute(#-12345, "SELECT 1");"#,
            r#"return mysql_status(#-12345);"#,
            r#"return mysql_field_names(#-12345);"#,
            r#"return mysql_next_row(#-12345);"#,
            r#"return mysql_set_options(#-12345, []);"#,
            r#"return mysql_escape_string(#-12345, "x");"#,
        ] {
            let r = env.eval_wiz(expr);
            assert_eq!(r.as_error().map(|e| e.err_type()), Some(E_INVARG), "{expr}");
        }

        assert_eq!(
            env.eval_wiz(r#"return mysql_escape_string("it's");"#),
            v_str("it\\'s")
        );
        assert_eq!(
            env.eval_wiz(r#"return mysql_escape_string("a\\b");"#),
            v_str("a\\\\b")
        );
        assert_eq!(
            env.eval_wiz("return mysql_escape_string(1);")
                .as_error()
                .map(|e| e.err_type()),
            Some(E_TYPE)
        );
        // function_info and function_help
        let info = env.eval_wiz(r#"return function_info("mysql_connect");"#);
        assert!(info.as_list().is_some());
        let close_info = env.eval_wiz(r#"return function_info("mysql_close");"#);
        let close_list = close_info.as_list().unwrap();
        assert_eq!(close_list[1], v_int(1));
        assert_eq!(close_list[2], v_int(2));
        let help = env.eval_wiz(r#"return function_help("mysql_connect");"#);
        assert!(!help.as_list().unwrap().is_empty());
    }

    #[cfg(not(feature = "mysql"))]
    #[test]
    fn without_mysql_feature_connect_raises_eperm() {
        let env = TestEnv::new(true);
        let r = env.eval_wiz(r#"return mysql_connect("127.0.0.1", 3306, "u", "p", "d");"#);
        assert_eq!(r.as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(
            env.eval_wiz(r#"return mysql_escape_string("it's");"#),
            v_str("it\\'s")
        );
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn failed_connect_returns_error_string_and_recycles_id() {
        let env = TestEnv::new(true);
        // Pick a guaranteed closed local port by binding then immediately dropping a listener.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = listener.local_addr().unwrap().port();
        drop(listener);

        let r = env.eval_wiz(&format!(
            r#"return mysql_connect("127.0.0.1", {closed_port}, "u", "p", "d");"#
        ));
        let msg = r.as_string().expect("failed connect should return STR");
        assert!(msg.starts_with("Error "), "unexpected message: {msg}");
        assert_eq!(env.eval_wiz("return mysql_connections();"), v_list(&[]));
    }

    #[test]
    fn ping_never_raises_for_missing_busy_or_connecting() {
        let env = TestEnv::new(true);
        let mgr = &env.scheduler.mysql_manager;

        let connecting_id = Obj::mk_id(-10);
        mgr.insert_test_connecting(connecting_id);

        assert_eq!(env.eval_wiz("return mysql_ping(#-999);"), v_int(0));
        assert_eq!(env.eval_wiz("return mysql_ping(#-10);"), v_int(2));

        // Verify post-commit admit() also returns Immediate(0) / Immediate(2) without raising.
        match mgr.admit(MysqlTaskOp::Ping {
            conn_id: Obj::mk_id(-999),
        }) {
            AdmittedMysqlOp::Immediate(Ok(v)) => assert_eq!(v, v_int(0)),
            _ => panic!("expected Immediate(Ok(0))"),
        }
        match mgr.admit(MysqlTaskOp::Ping {
            conn_id: connecting_id,
        }) {
            AdmittedMysqlOp::Immediate(Ok(v)) => assert_eq!(v, v_int(2)),
            _ => panic!("expected Immediate(Ok(2))"),
        }
    }

    #[test]
    fn post_commit_admission_races_raise_expected_errors() {
        let env = TestEnv::new(true);
        let mgr = &env.scheduler.mysql_manager;

        // Missing handle
        match mgr.admit(MysqlTaskOp::Query {
            conn_id: Obj::mk_id(-77),
            sql: "SELECT 1".into(),
            params: None,
            max_result_bytes: 0,
        }) {
            AdmittedMysqlOp::Immediate(Err(e)) => assert_eq!(e.err_type(), E_INVARG),
            _ => panic!("expected E_INVARG"),
        }

        // Connecting (busy) handle
        let connecting = Obj::mk_id(-78);
        mgr.insert_test_connecting(connecting);
        match mgr.admit(MysqlTaskOp::Execute {
            conn_id: connecting,
            sql: "SELECT 1".into(),
            params: None,
            json_max_depth: 100,
            max_string_concat: 1024,
            max_list_value_bytes: 1024,
            max_result_bytes: 0,
            use_boolean_returns: false,
        }) {
            AdmittedMysqlOp::Immediate(Err(e)) => assert_eq!(e.err_type(), E_PERM),
            _ => panic!("expected E_PERM"),
        }

        // Quota exceeded
        #[cfg(feature = "mysql")]
        match mgr.admit(MysqlTaskOp::Connect {
            host: "127.0.0.1".into(),
            port: 3306,
            user: "u".into(),
            password: RedactedPassword::new("p"),
            database: "d".into(),
            explicit_id: None,
            max_connections: 1,
            connect_timeout_secs: 1,
            read_timeout_secs: 0,
            write_timeout_secs: 0,
            default_options: MysqlConnectionOptions::default(),
        }) {
            AdmittedMysqlOp::Immediate(Err(e)) => assert_eq!(e.err_type(), E_QUOTA),
            _ => panic!("expected E_QUOTA"),
        }
    }

    #[test]
    fn resume_refuses_waiting_mysql_task_and_kill_leaves_conn_usable() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.mysql_manager.clone();

        let (cmd_tx, cmd_rx) = flume::bounded(1);
        let cid = Obj::mk_id(-20);
        let _gen = mgr.insert_test_connection(cid, cmd_tx, false);

        // Start a task that blocks on mysql_execute(#-20, "SELECT 1").
        let client = env.scheduler.client().unwrap();
        let handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return mysql_execute(#-20, "SELECT 1");"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();
        let blocked_tid = handle.task_id();

        // Wait until the worker receives the command (proving task is suspended on WakeCondition::Mysql).
        let cmd = cmd_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("should receive mysql command");
        assert_eq!(mgr.connection_busy(cid), Some(true));

        // resume() must refuse with E_INVARG and leave the task suspended.
        let resume_res = env.eval_wiz(&format!("return resume({blocked_tid});"));
        assert_eq!(resume_res.as_error().map(|e| e.err_type()), Some(E_INVARG));

        // Kill the waiting task, then complete the worker job.
        let kill_res = env.eval_wiz(&format!("return kill_task({blocked_tid});"));
        assert_eq!(kill_res, v_int(0));

        // Simulate worker clearing busy & finishing after the task was killed.
        // Drop `cmd` which triggers `CompletionGuard::drop` -> delivers error to already-killed task.
        // First clear busy as worker would.
        drop(cmd);
        // Verify task was killed (either delivered Aborted/Killed or closed the channel) and did
        // not resurrect as Completed when `cmd` dropped.
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut saw_non_completed = false;
        while Instant::now() < deadline {
            match handle.receiver().recv_timeout(Duration::from_millis(50)) {
                Ok((_, outcome)) => {
                    if matches!(outcome.ending, moor_common::tasks::TaskEnding::Suspended) {
                        continue;
                    }
                    assert!(
                        !matches!(outcome.ending, moor_common::tasks::TaskEnding::Completed(_)),
                        "killed task should not complete: {:?}",
                        outcome.ending
                    );
                    saw_non_completed = true;
                    break;
                }
                Err(flume::RecvTimeoutError::Disconnected) => {
                    saw_non_completed = true;
                    break;
                }
                Err(flume::RecvTimeoutError::Timeout) => {}
            }
        }
        assert!(saw_non_completed);
    }

    #[test]
    fn handle_id_reuse_generation_guard_protects_new_connection() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.mysql_manager.clone();

        let (tx1, rx1) = flume::bounded(1);
        let cid = Obj::mk_id(-50);
        let gen1 = mgr.insert_test_connection(cid, tx1, false);

        // Admit a command on gen1 so it becomes busy.
        let job = match mgr.admit(MysqlTaskOp::Ping { conn_id: cid }) {
            AdmittedMysqlOp::Run(job) => job,
            _ => panic!("expected Run"),
        };
        let completed = Arc::new(AtomicBool::new(false));
        let completed_c = completed.clone();
        mgr.launch_job(
            job,
            Box::new(move |_, _| {
                completed_c.store(true, Ordering::SeqCst);
            }),
        );
        let cmd1 = rx1.recv_timeout(Duration::from_secs(2)).unwrap();

        // Force-close #-50 while gen1 is busy, then immediately reuse #-50 for gen2.
        assert_eq!(env.eval_wiz("return mysql_close(#-50, 1);"), v_int(1));
        let (tx2, _rx2) = flume::bounded(1);
        let gen2 = mgr.insert_test_connection(cid, tx2, false);
        assert_ne!(gen1, gen2);

        // Now gen1 finishes/drops; gen2 must remain intact and idle.
        drop(cmd1);
        assert!(completed.load(Ordering::SeqCst));
        assert_eq!(mgr.connection_generation(cid), Some(gen2));
        assert_eq!(mgr.connection_busy(cid), Some(false));
    }

    #[test]
    fn forced_close_while_connecting_wakes_waiting_task() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.mysql_manager.clone();

        // Use a test hook that waits until #-60 is force-closed, then completes with E_INVARG
        // (mirroring the real connect thread seeing its entry removed/replaced).
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        mgr.set_test_hook(Some(Box::new(move |_job_id, _kind| {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(3));
            Some(Err(E_INVARG.msg("MySQL connection closed")))
        })));

        let cid = Obj::mk_id(-60);
        let (tx, _rx) = flume::bounded(1);
        mgr.insert_test_connection(cid, tx, false);

        let client = env.scheduler.client().unwrap();
        let handle = client
            .submit_eval_task(
                &env.wizard,
                &env.wizard,
                r#"return `mysql_execute(#-60, "SELECT 1") ! ANY';"#.to_string(),
                None,
                Arc::new(NoopClientSession::new()),
                env.features.clone(),
            )
            .unwrap();

        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(env.eval_wiz("return mysql_close(#-60, 1);"), v_int(1));
        let _ = release_tx.send(());

        loop {
            let (_, outcome) = handle
                .receiver()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            match outcome.ending {
                moor_common::tasks::TaskEnding::Suspended => continue,
                moor_common::tasks::TaskEnding::Completed(v) => {
                    assert_eq!(v.as_error().map(|e| e.err_type()), Some(E_INVARG));
                    break;
                }
                other => panic!("unexpected ending: {other:?}"),
            }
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
    fn transaction_conflict_launches_mysql_job_only_once() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.mysql_manager.clone();

        // Synthetic handle + test hook returning `{42}` immediately while counting launches.
        let cid = Obj::mk_id(-30);
        let (tx, _rx) = flume::bounded(1);
        mgr.insert_test_connection(cid, tx, false);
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
            x = mysql_execute(#-30, "SELECT 42");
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

        // Both conflicts fired:
        // - pre-suspend conflict bumped counter to 100, retried -> committed 101 -> launched 1 job
        // - post-resume conflict bumped counter to 200, replayed from delivered `x` -> committed 201
        //   without launching a second job.
        assert!(session.injected_pre.load(Ordering::SeqCst));
        assert!(session.injected_post.load(Ordering::SeqCst));
        assert_eq!(r, v_list(&[v_list(&[v_int(42)]), v_int(201)]));
        assert_eq!(mgr.launched_job_count(), 1);
    }

    #[test]
    fn scheduler_stop_closes_all_connections() {
        let env = TestEnv::new(true);
        let mgr = env.scheduler.mysql_manager.clone();

        let (tx, rx) = flume::bounded(1);
        mgr.insert_test_connection(Obj::mk_id(-40), tx, false);
        assert_eq!(mgr.list_connections().len(), 1);

        mgr.close_all();
        assert!(mgr.list_connections().is_empty());
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err());
        assert_eq!(mgr.active_worker_count(), 0);
    }

    /**** Live MySQL / MariaDB integration tests (gated by MOO_TEST_MYSQL) ****/

    #[cfg(feature = "mysql")]
    fn live_mysql_args() -> Option<(String, u16, String, String, String)> {
        let raw = std::env::var("MOO_TEST_MYSQL").ok()?;
        let parts: Vec<&str> = raw.splitn(5, ':').collect();
        if parts.len() != 5 {
            return None;
        }
        Some((
            parts[0].to_string(),
            parts[1].parse().ok()?,
            parts[2].to_string(),
            parts[3].to_string(),
            parts[4].to_string(),
        ))
    }

    #[cfg(feature = "mysql")]
    fn live_connect_expr(args: &(String, u16, String, String, String)) -> String {
        format!(
            r#"mysql_connect("{}", {}, "{}", "{}", "{}")"#,
            args.0, args.1, args.2, args.3, args.4
        )
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn live_mysql_full_suite() {
        let Some(args) = live_mysql_args() else {
            return;
        };
        let env = TestEnv::new(true);
        let conn_expr = live_connect_expr(&args);

        // 1. Round trip, field names, row-type, empty result, ping, status, close
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                q1 = mysql_query(c, "SELECT 1 AS a, 'x' AS b, 2.5 AS c");
                fields = mysql_field_names(c);
                row1 = mysql_next_row(c);
                row2 = mysql_next_row(c);
                mysql_set_options(c, ["row-type" -> "value-list"]);
                q2 = mysql_query(c, "SELECT 1, 'y'");
                row3 = mysql_next_row(c);
                q_empty = mysql_query(c, "SELECT 1 FROM DUAL WHERE 1 = 0");
                p = mysql_ping(c);
                st = mysql_status(c);
                return {{typeof(c) == TYPE_OBJ, q1, fields, row1, row2, q2, row3, q_empty, p, st["database"], st["row-type"]}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        let l = r
            .as_list()
            .unwrap_or_else(|| panic!("round trip list, got: {r:?}"));
        assert_eq!(l[0], v_int(1));
        assert_eq!(l[1], v_int(1));
        assert_eq!(l[2], v_list(&[v_str("a"), v_str("b"), v_str("c")]));
        assert_eq!(
            l[3],
            v_map(&[
                (v_str("a"), v_int(1)),
                (v_str("b"), v_str("x")),
                (v_str("c"), v_float(2.5)),
            ])
        );
        assert_eq!(l[4], v_int(0));
        assert_eq!(l[5], v_int(1));
        assert_eq!(l[6], v_list(&[v_int(1), v_str("y")]));
        assert_eq!(l[7], v_err(E_NONE));
        assert_eq!(l[8], v_int(1));
        assert_eq!(l[9], v_str(&args.4));
        assert_eq!(l[10], v_str("value-list"));

        // 2. Types, auto-json (common-subset & embedded-types), and multi-statement queries
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                mysql_set_options(c, ["row-type" -> "value-list"]);
                esc = mysql_escape_string(c, "it's");
                mysql_query(c, "SELECT NULL, 9223372036854775807, CAST('a\\nb' AS CHAR)");
                row = mysql_next_row(c);
                mysql_next_row(c);
                mysql_set_options(c, ["auto-json" -> "yes", "json-mode" -> "common-subset"]);
                mysql_execute(c, "DROP TABLE IF EXISTS moor_t; CREATE TABLE moor_t (j TEXT); INSERT INTO moor_t VALUES ('[1, 2, {{\"a\": 3}}]'), ('not json')");
                rows = mysql_execute(c, "SELECT j, 0 FROM moor_t");
                mysql_execute(c, "DROP TABLE moor_t");
                return {{esc, row, rows}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_str("it\\'s"));
        assert_eq!(
            l[1],
            v_list(&[v_err(E_NONE), v_int(i64::MAX), v_str("a\nb")])
        );
        assert_eq!(
            l[2],
            v_list(&[
                v_list(&[
                    v_list(&[v_int(1), v_int(2), v_map(&[(v_str("a"), v_int(3))])]),
                    v_int(0),
                ]),
                v_list(&[v_str("not json"), v_int(0)]),
            ])
        );

        // 3. Parameters & typed round-trip + SQL injection immunity + comments/backticks
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                mysql_execute(c, "DROP TABLE IF EXISTS moor_p");
                mysql_execute(c, "CREATE TABLE moor_p (i BIGINT, f DOUBLE, s TEXT, b BLOB, n INT, v VARBINARY(4))");
                ins = mysql_execute(c, "INSERT INTO moor_p VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)", {{9223372036854775807, 2.5, "helo'x\"\\", b"AP8n", E_NONE, b"YWI=", -1, 1.0e20, "two", b"", true, b""}});
                mysql_set_options(c, ["row-type" -> "value-list"]);
                rows = mysql_execute(c, "SELECT * FROM moor_p ORDER BY i DESC");
                mysql_set_options(c, ["row-type" -> "key-value-pair"]);
                inj = mysql_execute(c, "SELECT COUNT(*) AS cnt FROM moor_p WHERE s = ?", {{"x' OR '1' = '1"}});
                cmt = mysql_execute(c, "SELECT '?' AS a, ? AS b -- ?\n, `x?`.y FROM (SELECT 1 AS y) AS `x?` /* ? */", {{"q"}});
                e1 = `mysql_execute(c, "SELECT ?, ?", {{1}}) ! ANY';
                e2 = `mysql_execute(c, "SELECT ?", {{1, 2}}) ! ANY';
                e3 = `mysql_execute(c, "SELECT ?", {{{{}}}}) ! ANY';
                e4 = `mysql_execute(c, "SELECT ?", 1) ! ANY';
                mysql_execute(c, "DROP TABLE moor_p");
                return {{ins, rows, inj, cmt, e1, e2, e3, e4}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_int(2));
        assert_eq!(
            l[1],
            v_list(&[
                v_list(&[
                    v_int(i64::MAX),
                    v_float(2.5),
                    v_str("helo'x\"\\"),
                    v_binary(vec![0x00, 0xff, b'\'']),
                    v_err(E_NONE),
                    v_binary(b"ab".to_vec()),
                ]),
                v_list(&[
                    v_int(-1),
                    v_float(1.0e20),
                    v_str("two"),
                    v_binary(vec![]),
                    v_int(1),
                    v_binary(vec![]),
                ]),
            ])
        );
        assert_eq!(l[2], v_list(&[v_map(&[(v_str("cnt"), v_int(0))])]));
        assert_eq!(
            l[3],
            v_list(&[v_map(&[
                (v_str("a"), v_str("?")),
                (v_str("b"), v_str("q")),
                (v_str("y"), v_int(1)),
            ])])
        );
        assert_eq!(l[4].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[5].as_error().map(|e| e.err_type()), Some(E_INVARG));
        assert_eq!(l[6].as_error().map(|e| e.err_type()), Some(E_TYPE));
        assert_eq!(l[7].as_error().map(|e| e.err_type()), Some(E_TYPE));

        // 4. Multi-statement stepping, cursor preservation, E_QUOTA on unread result
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                mysql_set_options(c, ["row-type" -> "value-list"]);
                s = {{
                    mysql_query(c, "SELECT ? UNION SELECT 2; DO 1; SELECT 'x' FROM DUAL WHERE 0; SELECT nonsense FROM nowhere; SELECT 3", {{1}}),
                    mysql_next_row(c)[1],
                    mysql_next_row(c)[1],
                    mysql_next_row(c),
                    mysql_next_row(c),
                    mysql_next_row(c)[1..3],
                    mysql_next_row(c),
                    mysql_next_row(c)
                }};
                q = mysql_query(c, "SELECT 1 UNION SELECT 2");
                quota = `mysql_query(c, "SELECT 3") ! ANY';
                ex = mysql_execute(c, "SELECT 4");
                kept = mysql_next_row(c);
                return {{s, q, quota, ex, kept}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        let l = r.as_list().unwrap();
        assert_eq!(
            l[0],
            v_list(&[
                v_int(2),
                v_int(1),
                v_int(2),
                v_str("0 rows affected."),
                v_err(E_NONE),
                v_str("ERR"),
                v_int(0),
                v_int(0),
            ])
        );
        assert_eq!(l[1], v_int(2));
        assert_eq!(l[2].as_error().map(|e| e.err_type()), Some(E_QUOTA));
        assert_eq!(l[3], v_list(&[v_list(&[v_int(4)])]));
        assert_eq!(l[4], v_list(&[v_int(1)]));

        // 5. Legacy mode + $server_options.default_mysql_options
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                mysql_set_options(c, ["row-type" -> "value-list", "legacy" -> "yes"]);
                rows = mysql_execute(c, "SELECT NULL, CAST('a\\nb' AS CHAR), CAST(x'0041' AS BINARY)");
                return {{@rows[1], mysql_status(c)["legacy"]}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        assert_eq!(
            r,
            v_list(&[v_str(""), v_str("a\tb"), v_str(""), v_str("yes")])
        );

        env.set_server_option(
            "default_mysql_options",
            v_map(&[(v_str("legacy"), v_str("yes"))]),
        );
        let r = env.eval_wiz(&format!(
            r#"c = {conn_expr}; try return mysql_status(c)["legacy"]; finally mysql_close(c); endtry"#
        ));
        env.delete_server_option("default_mysql_options");
        assert_eq!(r, v_str("yes"));

        // 6. sql_mode = 'NO_BACKSLASH_ESCAPES' round-trip
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                mysql_set_options(c, ["row-type" -> "value-list"]);
                mysql_execute(c, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'");
                return mysql_execute(c, "SELECT ?", {{"a\\b'c"}})[1][1];
            finally
                mysql_close(c);
            endtry
            "#
        ));
        assert_eq!(r, v_str("a\\b'c"));

        // 7. max_mysql_result_bytes cap leaves connection synchronized & usable
        env.set_server_option("max_mysql_result_bytes", v_int(32));
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            try
                big = mysql_query(c, "SELECT REPEAT('a', 100)");
                ok = mysql_execute(c, "SELECT 1 AS ok");
                return {{big, ok}};
            finally
                mysql_close(c);
            endtry
            "#
        ));
        env.delete_server_option("max_mysql_result_bytes");
        let l = r.as_list().unwrap();
        assert_eq!(l[0], v_str("ERR: Result too large"));
        assert_eq!(l[1], v_list(&[v_map(&[(v_str("ok"), v_int(1))])]));

        // 8. Busy connection (E_PERM on 1-arg close, ping=2, busy=1) + forced close (2-arg close)
        let started = Instant::now();
        let r = env.eval_wiz(&format!(
            r#"
            c = {conn_expr};
            fork (0)
                mysql_execute(c, "SELECT SLEEP(10)");
            endfork
            suspend(0.2);
            r_exec = `mysql_execute(c, "SELECT 1") ! ANY';
            r_query = `mysql_query(c, "SELECT 1") ! ANY';
            r_row = `mysql_next_row(c) ! ANY';
            r_close = `mysql_close(c) ! ANY';
            p = mysql_ping(c);
            b = mysql_status(c)["busy"];
            forced = mysql_close(c, 1);
            after = mysql_connections();
            return {{r_exec, r_query, r_row, r_close, p, b, forced, after}};
            "#
        ));
        let elapsed = started.elapsed();
        let l = r.as_list().unwrap();
        assert_eq!(l[0].as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(l[1].as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(l[2].as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(l[3].as_error().map(|e| e.err_type()), Some(E_PERM));
        assert_eq!(l[4], v_int(2));
        assert_eq!(l[5], v_int(1));
        assert_eq!(l[6], v_int(1));
        assert_eq!(l[7], v_list(&[]));
        assert!(
            elapsed < Duration::from_secs(5),
            "forced close should unblock promptly, took {elapsed:?}"
        );

        // 9. $server_options.mysql_connect_timeout enforcement (connect to a silent local socket
        //    that accepts TCP but never sends a MySQL greeting packet, using read_timeout/connect_timeout)
        env.set_server_option("mysql_connect_timeout", v_int(1));
        env.set_server_option("mysql_read_timeout", v_int(1));
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let silent_port = silent.local_addr().unwrap().port();
        let silent_handle = std::thread::spawn(move || {
            let _accepted = silent.accept();
            std::thread::sleep(Duration::from_secs(3));
        });
        let t0 = Instant::now();
        let r = env.eval_wiz(&format!(
            r#"r = mysql_connect("127.0.0.1", {silent_port}, "u", "p", "d"); return {{typeof(r) == TYPE_STR, mysql_connections()}};"#
        ));
        let dt = t0.elapsed();
        env.delete_server_option("mysql_connect_timeout");
        env.delete_server_option("mysql_read_timeout");
        let _ = silent_handle.join();
        assert_eq!(r, v_list(&[v_int(1), v_list(&[])]));
        assert!(
            dt < Duration::from_secs(4),
            "connect timeout should fire promptly, took {dt:?}"
        );
    }
}

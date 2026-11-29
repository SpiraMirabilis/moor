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

//! Storage engine benchmark gate harness (Phase D).
//!
//! Measures per-engine startup time, direct engine point-read latency, large list-append commit
//! throughput and write amplification, checkpoint export duration (objdef + JSONL), disk footprint,
//! and resident memory.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use clap::Parser;
use clap_derive::{Parser, ValueEnum};
use eyre::Result;
use moor_common::{
    model::{
        CommitResult, HasUuid, ObjAttrs, ObjFlag, ObjectKind, PropFlag, TaskPermissions,
        VerbArgsSpec, VerbFlag, WorldStateSource,
    },
    util::BitEnum,
};
use moor_compiler::{CompileOptions, compile};
use moor_db::{Database, DatabaseConfig, EngineKind, RedbConfig, TxDB};
use moor_jsonl::{JsonlExportOptions, export_snapshot_to_path};
use moor_model_checker::bench_common::{calculate_percentiles, format_duration, format_throughput};
use moor_objdef::{ObjectDumpOptions, dump_snapshot_object_definitions_with_options};
use moor_textdump::{TextdumpImportOptions, textdump_load};
use moor_var::{NOTHING, Obj, SYSTEM_OBJECT, Symbol, program::ProgramType, v_int, v_list, v_str};
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DbEngineArg {
    Fjall,
    Sqlite,
    Redb,
}

impl From<DbEngineArg> for EngineKind {
    fn from(value: DbEngineArg) -> Self {
        match value {
            DbEngineArg::Fjall => EngineKind::Fjall,
            DbEngineArg::Sqlite => EngineKind::Sqlite,
            DbEngineArg::Redb => EngineKind::Redb,
        }
    }
}

#[derive(Clone, Parser, Debug)]
#[command(
    about = "Benchmark storage engines across startup, point reads, list appends, and exports"
)]
struct Args {
    #[arg(long, value_enum, default_value_t = DbEngineArg::Fjall)]
    db_engine: DbEngineArg,

    #[arg(
        long,
        help = "Disable per-commit fsync in redb (Durability::None; syncs on checkpoint/shutdown)"
    )]
    redb_non_durable: bool,

    #[arg(
        long,
        help = "Optional textdump file to benchmark instead of synthetic world"
    )]
    textdump: Option<PathBuf>,

    #[arg(long, default_value = "2000", help = "Objects in synthetic workload")]
    objects: usize,

    #[arg(long, default_value = "10", help = "Scalar properties per object")]
    props_per_object: usize,

    #[arg(long, default_value = "2", help = "Compiled verbs per object")]
    verbs_per_object: usize,

    #[arg(
        long,
        default_value = "256",
        help = "Payload bytes per scalar string property"
    )]
    value_bytes: usize,

    #[arg(
        long,
        default_value = "20",
        help = "Number of large list properties for append benchmark"
    )]
    list_props: usize,

    #[arg(
        long,
        default_value = "2000",
        help = "Initial elements per large list property"
    )]
    list_initial_len: usize,

    #[arg(long, default_value = "4000", help = "Total list-append transactions")]
    append_txs: usize,

    #[arg(
        long,
        default_value = "4",
        help = "Concurrent workers for list-append benchmark"
    )]
    append_workers: usize,

    #[arg(
        long,
        default_value = "10000",
        help = "Number of random snapshot point reads per table"
    )]
    point_reads: usize,

    #[arg(
        long,
        help = "Run Phase E Gate 2 paged benchmark (lazy reopen, bounded eviction at --db-cache-mb, cold/warm tx fault-in latency)"
    )]
    paged: bool,

    #[arg(
        long,
        default_value = "1",
        help = "Memory budget in MiB for --paged benchmark"
    )]
    db_cache_mb: usize,
}

fn dir_or_file_bytes(path: &Path) -> u64 {
    let Ok(meta) = fs::metadata(path) else {
        return 0;
    };
    if meta.is_file() {
        return meta.len();
    }
    if meta.is_dir() {
        let mut total = 0u64;
        if let Ok(entries) = fs::read_dir(path) {
            for entry in entries.flatten() {
                total = total.saturating_add(dir_or_file_bytes(&entry.path()));
            }
        }
        return total;
    }
    0
}

fn total_storage_bytes(paths: &[PathBuf]) -> u64 {
    paths.iter().map(|p| dir_or_file_bytes(p)).sum()
}

fn format_mib(bytes: u64) -> String {
    format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn read_vm_rss_kib() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(kib);
        }
    }
    None
}

fn format_rss() -> String {
    match read_vm_rss_kib() {
        Some(kib) => format!("{:.1} MiB", kib as f64 / 1024.0),
        None => "n/a".to_string(),
    }
}

fn db_config(args: &Args) -> DatabaseConfig {
    DatabaseConfig {
        engine: Some(args.db_engine.into()),
        redb: args.redb_non_durable.then(|| RedbConfig {
            durable_commits: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn run_point_read_bench(
    db: &TxDB,
    verb_keys: &[(Obj, Uuid)],
    prop_keys: &[(Obj, Uuid)],
    num_reads: usize,
) -> Result<()> {
    let snapshot = db.create_snapshot()?;
    let mut rng = SmallRng::seed_from_u64(0x5eed_cafe);

    if !verb_keys.is_empty() {
        let mut latencies = Vec::with_capacity(num_reads);
        let start = Instant::now();
        for _ in 0..num_reads {
            let (obj, uuid) = verb_keys[rng.random_range(0..verb_keys.len())];
            let t0 = Instant::now();
            let _prog = snapshot.get_verb_program(&obj, uuid)?;
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        let (p50, p95, p99, max) = calculate_percentiles(latencies);
        println!(
            "  point_read verb_program ({num_reads} reads): {}  p50={} p95={} p99={} max={}",
            format_throughput(num_reads as f64 / elapsed.as_secs_f64()),
            format_duration(p50),
            format_duration(p95),
            format_duration(p99),
            format_duration(max),
        );
    }

    if !prop_keys.is_empty() {
        let mut latencies = Vec::with_capacity(num_reads);
        let start = Instant::now();
        for _ in 0..num_reads {
            let (obj, uuid) = prop_keys[rng.random_range(0..prop_keys.len())];
            let t0 = Instant::now();
            let _val = snapshot.get_property_value(&obj, uuid)?;
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        let (p50, p95, p99, max) = calculate_percentiles(latencies);
        println!(
            "  point_read prop_value   ({num_reads} reads): {}  p50={} p95={} p99={} max={}",
            format_throughput(num_reads as f64 / elapsed.as_secs_f64()),
            format_duration(p50),
            format_duration(p95),
            format_duration(p99),
            format_duration(max),
        );
    }

    Ok(())
}

fn run_paged_bench(
    db_path: &Path,
    args: &Args,
    storage_paths: &[PathBuf],
    wizard_obj: Obj,
    prop_targets: &[(Obj, Symbol)],
    verb_targets: &[(Obj, Uuid)],
) -> Result<()> {
    let t_open = Instant::now();
    let mut lazy_cfg = DatabaseConfig {
        lazy_load: Some(true),
        db_cache_mb: Some(args.db_cache_mb),
        ..Default::default()
    };
    if args.redb_non_durable {
        lazy_cfg.redb = Some(RedbConfig {
            durable_commits: Some(false),
            ..Default::default()
        });
    }
    let (db, fresh) = TxDB::try_open(Some(db_path), lazy_cfg)?;
    let lazy_open_elapsed = t_open.elapsed();
    assert!(!fresh);
    let init_stats = db.paging_stats();
    println!(
        "  reopen (lazy, cache={}MiB): {}  cached_props={} cached_verbs={}  disk={}  rss={}",
        args.db_cache_mb,
        format_duration(lazy_open_elapsed),
        init_stats.cached_propvalues,
        init_stats.cached_verbs,
        format_mib(total_storage_bytes(storage_paths)),
        format_rss(),
    );

    let perms = TaskPermissions::new(wizard_obj, BitEnum::new_with(ObjFlag::Wizard));
    let mut rng = SmallRng::seed_from_u64(0xface_b00c);

    // Cold fault-in pass under bounded db_cache_mb eviction
    if !prop_targets.is_empty() {
        db.evict_all()?;
        let n = args.point_reads;
        let mut latencies = Vec::with_capacity(n);
        let start = Instant::now();
        for i in 0..n {
            let (obj, sym) = prop_targets[rng.random_range(0..prop_targets.len())];
            let t0 = Instant::now();
            let tx = db.new_world_state()?;
            let _val = tx.retrieve_property(&perms, &obj, sym)?;
            let _ = tx.commit()?;
            latencies.push(t0.elapsed());
            if (i + 1) % 2000 == 0 {
                let _ = db.evict_now();
            }
        }
        let elapsed = start.elapsed();
        let (p50, p95, p99, max) = calculate_percentiles(latencies);
        let stats = db.paging_stats();
        println!(
            "  paged tx prop_read ({n} reads, cache={}MiB): {}  p50={} p95={} p99={} max={}",
            args.db_cache_mb,
            format_throughput(n as f64 / elapsed.as_secs_f64()),
            format_duration(p50),
            format_duration(p95),
            format_duration(p99),
            format_duration(max),
        );
        println!(
            "    paging_stats: loads={} evictions={} reloads={} cached_props={} ({}) cached_verbs={} ({}) rss={}",
            stats.paged_loads,
            stats.evictions,
            stats.reloads,
            stats.cached_propvalues,
            format_mib(stats.cached_propvalue_bytes as u64),
            stats.cached_verbs,
            format_mib(stats.cached_verb_bytes as u64),
            format_rss(),
        );
    }

    // Pure cold single-pass fault-in latency (after evict_all, distinct keys)
    if !prop_targets.is_empty() {
        db.evict_all()?;
        let n = prop_targets.len().min(args.point_reads);
        let mut latencies = Vec::with_capacity(n);
        let start = Instant::now();
        for &(obj, sym) in prop_targets.iter().take(n) {
            let t0 = Instant::now();
            let tx = db.new_world_state()?;
            let _val = tx.retrieve_property(&perms, &obj, sym)?;
            let _ = tx.commit()?;
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        let (p50, p95, p99, max) = calculate_percentiles(latencies);
        println!(
            "  paged cold_fault prop  ({n} unique): {}  p50={} p95={} p99={} max={}",
            format_throughput(n as f64 / elapsed.as_secs_f64()),
            format_duration(p50),
            format_duration(p95),
            format_duration(p99),
            format_duration(max),
        );
    }

    if !verb_targets.is_empty() {
        db.evict_all()?;
        let n = verb_targets.len().min(args.point_reads);
        let mut latencies = Vec::with_capacity(n);
        let start = Instant::now();
        for &(obj, uuid) in verb_targets.iter().take(n) {
            let t0 = Instant::now();
            let tx = db.new_world_state()?;
            let (_prog, _vdef) = tx.retrieve_verb(&perms, &obj, uuid)?;
            let _ = tx.commit()?;
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        let (p50, p95, p99, max) = calculate_percentiles(latencies);
        println!(
            "  paged cold_fault verb  ({n} unique): {}  p50={} p95={} p99={} max={}",
            format_throughput(n as f64 / elapsed.as_secs_f64()),
            format_duration(p50),
            format_duration(p95),
            format_duration(p99),
            format_duration(max),
        );
    }

    db.audit_consistency()
        .map_err(|errs| eyre::eyre!("audit_consistency failed: {}", errs.join("; ")))?;
    Ok(())
}

fn run_export_bench(db: &TxDB) -> Result<()> {
    let export_dir = tempfile::tempdir()?;

    // Objdef checkpoint export
    let objdef_path = export_dir.path().join("objdef_export");
    let t0 = Instant::now();
    let snapshot = db.create_snapshot()?;
    let stats = dump_snapshot_object_definitions_with_options(
        snapshot.as_ref(),
        &objdef_path,
        ObjectDumpOptions {
            include_baselines: false,
        },
    )?;
    let objdef_elapsed = t0.elapsed();
    let objdef_bytes = dir_or_file_bytes(&objdef_path);
    println!(
        "  export objdef: {} ({} objects, {})",
        format_duration(objdef_elapsed),
        stats.objects,
        format_mib(objdef_bytes),
    );

    // JSONL export
    let jsonl_path = export_dir.path().join("world.jsonl");
    let t0 = Instant::now();
    let snapshot = db.create_snapshot()?;
    let jstats = export_snapshot_to_path(
        snapshot.as_ref(),
        &jsonl_path,
        &JsonlExportOptions {
            server_version: "bench".to_string(),
            include_uuids: true,
            gzip: Some(false),
        },
    )?;
    let jsonl_elapsed = t0.elapsed();
    let jsonl_bytes = dir_or_file_bytes(&jsonl_path);
    println!(
        "  export jsonl : {} ({} objects, {} verbs, {} props, {})",
        format_duration(jsonl_elapsed),
        jstats.objects,
        jstats.verbs,
        jstats.properties,
        format_mib(jsonl_bytes),
    );

    Ok(())
}

fn run_textdump_bench(args: &Args, textdump_path: &Path) -> Result<()> {
    let tmpdir = tempfile::tempdir()?;
    let db_path = tmpdir.path().join("world.db");

    println!(
        "=== storage-bench [engine={:?}, mode=textdump({})] ===",
        args.db_engine,
        textdump_path.display()
    );

    let storage_paths;
    {
        let t0 = Instant::now();
        let (db, fresh) = TxDB::try_open(Some(&db_path), db_config(args))?;
        assert!(fresh);
        storage_paths = db.storage_paths();

        let mut loader = db.loader_client()?;
        textdump_load(
            loader.as_mut(),
            textdump_path.to_path_buf(),
            semver::Version::new(2, 1, 0),
            CompileOptions::default(),
            TextdumpImportOptions {
                continue_on_compile_errors: true,
            },
        )?;
        let load_elapsed = t0.elapsed();

        let t_commit = Instant::now();
        let commit_res = loader.commit()?;
        assert!(matches!(commit_res, CommitResult::Success { .. }));
        let commit_elapsed = t_commit.elapsed();

        let t_persist = Instant::now();
        db.wait_for_persistence()?;
        let persist_elapsed = t_persist.elapsed();
        let pre_ckpt_bytes = total_storage_bytes(&storage_paths);

        let t_ckpt = Instant::now();
        db.checkpoint()?;
        let ckpt_elapsed = t_ckpt.elapsed();
        let post_ckpt_bytes = total_storage_bytes(&storage_paths);

        println!(
            "  import: load={} commit={} drain={} ckpt={} disk(pre={}, post={}) rss={}",
            format_duration(load_elapsed),
            format_duration(commit_elapsed),
            format_duration(persist_elapsed),
            format_duration(ckpt_elapsed),
            format_mib(pre_ckpt_bytes),
            format_mib(post_ckpt_bytes),
            format_rss(),
        );
    }

    // Reopen to measure eager startup time
    let t_open = Instant::now();
    let mut reopen_cfg = DatabaseConfig::default();
    if args.redb_non_durable {
        reopen_cfg.redb = Some(RedbConfig {
            durable_commits: Some(false),
            ..Default::default()
        });
    }
    let (db, fresh) = TxDB::try_open(Some(&db_path), reopen_cfg)?;
    let open_elapsed = t_open.elapsed();
    assert!(!fresh);
    println!(
        "  reopen (eager): {}  disk={}  rss={}",
        format_duration(open_elapsed),
        format_mib(total_storage_bytes(&storage_paths)),
        format_rss(),
    );

    // Collect sample verb & property keys for point-read benchmark
    let snapshot = db.create_snapshot()?;
    let mut verb_keys = Vec::new();
    let mut prop_keys = Vec::new();
    let mut prop_targets = Vec::new();
    let mut wizard_obj = None;
    {
        let mut session = snapshot.begin_export(&[])?;
        while let Some(obj) = session.next_object()? {
            if wizard_obj.is_none() && obj.flags.contains(ObjFlag::Wizard) {
                wizard_obj = Some(obj.oid);
            }
            for v in &obj.verbs {
                verb_keys.push((obj.oid, v.uuid));
            }
            for p in &obj.properties {
                if p.value.is_some() {
                    prop_keys.push((obj.oid, p.definition.uuid()));
                    prop_targets.push((obj.oid, p.definition.name()));
                }
            }
        }
    }
    drop(snapshot);
    println!(
        "  inventory: {} verb rows, {} property-value rows",
        verb_keys.len(),
        prop_keys.len()
    );

    run_point_read_bench(&db, &verb_keys, &prop_keys, args.point_reads)?;
    run_export_bench(&db)?;
    if args.paged {
        drop(db);
        run_paged_bench(
            &db_path,
            args,
            &storage_paths,
            wizard_obj.unwrap_or(SYSTEM_OBJECT),
            &prop_targets,
            &verb_keys,
        )?;
    }
    Ok(())
}

fn run_synthetic_bench(args: &Args) -> Result<()> {
    let tmpdir = tempfile::tempdir()?;
    let db_path = tmpdir.path().join("world.db");

    println!(
        "=== storage-bench [engine={:?}, objects={}, props/obj={}, verbs/obj={}, value={}B, lists={}x{}, appends={}] ===",
        args.db_engine,
        args.objects,
        args.props_per_object,
        args.verbs_per_object,
        args.value_bytes,
        args.list_props,
        args.list_initial_len,
        args.append_txs,
    );

    let program = ProgramType::MooR(compile("return 1 + 2;", CompileOptions::default())?);
    let payload: String = (0..args.value_bytes)
        .map(|i| (b'a' + (i % 26) as u8) as char)
        .collect();
    let payload_var = v_str(&payload);

    let mut verb_keys = Vec::with_capacity(args.objects * args.verbs_per_object);
    let mut prop_keys = Vec::with_capacity(args.objects * args.props_per_object);
    let mut list_objs = Vec::with_capacity(args.list_props);
    let list_prop_sym = Symbol::mk("big_list");

    let storage_paths;
    {
        let t0 = Instant::now();
        let (db, fresh) = TxDB::try_open(Some(&db_path), db_config(args))?;
        assert!(fresh);
        storage_paths = db.storage_paths();

        let mut loader = db.loader_client()?;
        let root_attrs = ObjAttrs::new(
            SYSTEM_OBJECT,
            NOTHING,
            NOTHING,
            BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write | ObjFlag::Wizard,
            "Root",
        );
        loader.create_object(ObjectKind::Objid(SYSTEM_OBJECT), &root_attrs)?;

        let prop_syms: Vec<Symbol> = (0..args.props_per_object)
            .map(|i| Symbol::mk(&format!("p_{i}")))
            .collect();
        let verb_syms: Vec<Symbol> = (0..args.verbs_per_object)
            .map(|i| Symbol::mk(&format!("v_{i}")))
            .collect();

        for i in 1..=args.objects {
            let attrs = ObjAttrs::new(
                SYSTEM_OBJECT,
                SYSTEM_OBJECT,
                SYSTEM_OBJECT,
                BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write,
                &format!("obj_{i}"),
            );
            let obj = loader.create_object(ObjectKind::NextObjid, &attrs)?;
            for &psym in &prop_syms {
                let uuid = Uuid::new_v4();
                loader.define_property_with_uuid(
                    &obj,
                    &obj,
                    Some(uuid),
                    psym,
                    &SYSTEM_OBJECT,
                    BitEnum::new_with(PropFlag::Read) | PropFlag::Write,
                    Some(payload_var.clone()),
                )?;
                prop_keys.push((obj, uuid));
            }
            for &vsym in &verb_syms {
                let uuid = Uuid::new_v4();
                loader.add_verb_with_uuid(
                    &obj,
                    Some(uuid),
                    &[vsym],
                    &SYSTEM_OBJECT,
                    VerbFlag::rxd(),
                    VerbArgsSpec::this_none_this(),
                    program.clone(),
                )?;
                verb_keys.push((obj, uuid));
            }
        }

        let initial_list_items: Vec<_> = (0..args.list_initial_len as i64).map(v_int).collect();
        let initial_list = v_list(&initial_list_items);
        for i in 0..args.list_props {
            let attrs = ObjAttrs::new(
                SYSTEM_OBJECT,
                SYSTEM_OBJECT,
                SYSTEM_OBJECT,
                BitEnum::new_with(ObjFlag::Read) | ObjFlag::Write,
                &format!("list_holder_{i}"),
            );
            let obj = loader.create_object(ObjectKind::NextObjid, &attrs)?;
            loader.define_property(
                &obj,
                &obj,
                list_prop_sym,
                &SYSTEM_OBJECT,
                BitEnum::new_with(PropFlag::Read) | PropFlag::Write,
                Some(initial_list.clone()),
            )?;
            list_objs.push(obj);
        }

        let build_elapsed = t0.elapsed();
        let t_commit = Instant::now();
        assert!(matches!(loader.commit()?, CommitResult::Success { .. }));
        let commit_elapsed = t_commit.elapsed();

        let t_drain = Instant::now();
        db.wait_for_persistence()?;
        let drain_elapsed = t_drain.elapsed();
        let pre_ckpt_bytes = total_storage_bytes(&storage_paths);

        let t_ckpt = Instant::now();
        db.checkpoint()?;
        let ckpt_elapsed = t_ckpt.elapsed();
        let post_ckpt_bytes = total_storage_bytes(&storage_paths);

        println!(
            "  populate: build={} commit={} drain={} ckpt={} disk(pre={}, post={}) rss={}",
            format_duration(build_elapsed),
            format_duration(commit_elapsed),
            format_duration(drain_elapsed),
            format_duration(ckpt_elapsed),
            format_mib(pre_ckpt_bytes),
            format_mib(post_ckpt_bytes),
            format_rss(),
        );
    }

    // Reopen (eager startup)
    let t_open = Instant::now();
    let mut reopen_cfg = DatabaseConfig::default();
    if args.redb_non_durable {
        reopen_cfg.redb = Some(RedbConfig {
            durable_commits: Some(false),
            ..Default::default()
        });
    }
    let (db, fresh) = TxDB::try_open(Some(&db_path), reopen_cfg)?;
    let open_elapsed = t_open.elapsed();
    assert!(!fresh);
    println!(
        "  reopen (eager): {}  disk={}  rss={}",
        format_duration(open_elapsed),
        format_mib(total_storage_bytes(&storage_paths)),
        format_rss(),
    );

    // Direct engine point reads via snapshot
    run_point_read_bench(&db, &verb_keys, &prop_keys, args.point_reads)?;

    // Large list-append workload
    let disk_before_appends = total_storage_bytes(&storage_paths);
    let perms = TaskPermissions::new(SYSTEM_OBJECT, BitEnum::new_with(ObjFlag::Wizard));
    let completed = Arc::new(AtomicU64::new(0));
    let conflicts = Arc::new(AtomicU64::new(0));
    let target = args.append_txs as u64;
    let t_appends = Instant::now();

    let handles: Vec<_> = (0..args.append_workers)
        .map(|worker_id| {
            let db = db.clone();
            let list_objs = list_objs.clone();
            let completed = Arc::clone(&completed);
            let conflicts = Arc::clone(&conflicts);
            let perms = perms.clone();
            std::thread::spawn(move || -> Vec<Duration> {
                let mut rng = SmallRng::seed_from_u64(0x1234_5678 + worker_id as u64);
                let mut latencies = Vec::new();
                loop {
                    let seq = completed.load(Ordering::Relaxed);
                    if seq >= target {
                        break;
                    }
                    let obj = list_objs[rng.random_range(0..list_objs.len())];
                    let t0 = Instant::now();
                    let mut tx = db.new_world_state().expect("new_world_state");
                    let cur = tx
                        .retrieve_property(&perms, &obj, list_prop_sym)
                        .expect("retrieve big_list");
                    let next = cur.push(&v_int(seq as i64)).expect("push");
                    tx.update_property(&perms, &obj, list_prop_sym, &next)
                        .expect("update big_list");
                    match tx.commit().expect("commit") {
                        CommitResult::Success { .. } => {
                            latencies.push(t0.elapsed());
                            if completed.fetch_add(1, Ordering::Relaxed) + 1 >= target {
                                break;
                            }
                        }
                        CommitResult::ConflictRetry { .. } => {
                            conflicts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                latencies
            })
        })
        .collect();

    let mut all_latencies = Vec::with_capacity(args.append_txs);
    for h in handles {
        all_latencies.extend(h.join().expect("worker panicked"));
    }
    let appends_elapsed = t_appends.elapsed();
    let t_drain = Instant::now();
    db.wait_for_persistence()?;
    let drain_elapsed = t_drain.elapsed();
    let disk_after_appends = total_storage_bytes(&storage_paths);
    let t_ckpt = Instant::now();
    db.checkpoint()?;
    let ckpt_elapsed = t_ckpt.elapsed();
    let disk_after_ckpt = total_storage_bytes(&storage_paths);

    let done = completed.load(Ordering::Relaxed);
    let conf = conflicts.load(Ordering::Relaxed);
    let (p50, p95, p99, max) = calculate_percentiles(all_latencies);
    let conflict_pct = conf as f64 / (done + conf).max(1) as f64 * 100.0;
    println!(
        "  list_appends ({done} commits, {conf} conflicts / {conflict_pct:.1}%): {}  p50={} p95={} p99={} max={}",
        format_throughput(done as f64 / appends_elapsed.as_secs_f64()),
        format_duration(p50),
        format_duration(p95),
        format_duration(p99),
        format_duration(max),
    );
    println!(
        "    drain={} ckpt={} disk(before={}, after_drain={}, after_ckpt={}) rss={}",
        format_duration(drain_elapsed),
        format_duration(ckpt_elapsed),
        format_mib(disk_before_appends),
        format_mib(disk_after_appends),
        format_mib(disk_after_ckpt),
        format_rss(),
    );

    // Checkpoint exports
    run_export_bench(&db)?;
    if args.paged {
        let mut prop_targets = Vec::new();
        let snapshot = db.create_snapshot()?;
        {
            let mut session = snapshot.begin_export(&[])?;
            while let Some(obj) = session.next_object()? {
                for p in &obj.properties {
                    if p.value.is_some() {
                        prop_targets.push((obj.oid, p.definition.name()));
                    }
                }
            }
        }
        drop(snapshot);
        drop(db);
        run_paged_bench(
            &db_path,
            args,
            &storage_paths,
            SYSTEM_OBJECT,
            &prop_targets,
            &verb_keys,
        )?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(ref textdump) = args.textdump {
        run_textdump_bench(&args, textdump)
    } else {
        run_synthetic_bench(&args)
    }
}

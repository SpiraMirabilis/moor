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

//! Reusable contract tests run against every [`StorageEngine`] implementation.

use super::{KeyRange, StorageEngine, WriteOp};
use crate::TableConfig;
use byteview::ByteView;
use std::{path::Path, sync::Arc};

fn bv(bytes: &[u8]) -> ByteView {
    ByteView::from(bytes)
}

fn collect_range(
    engine: &dyn StorageEngine,
    table: super::TableId,
    bounds: KeyRange,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    engine
        .range(table, bounds)
        .expect("range scan")
        .map(|entry| {
            let (k, v) = entry.expect("range entry");
            (k.to_vec(), v.to_vec())
        })
        .collect()
}

pub(crate) fn run_storage_engine_contract_tests<F>(open: F)
where
    F: Fn(&Path) -> Arc<dyn StorageEngine>,
{
    test_table_lifecycle(&open);
    test_point_ops_and_ordering(&open);
    test_range_bounds_and_prefix(&open);
    test_atomic_multi_table_commit(&open);
    test_concurrent_multi_cursor_snapshot_isolation(&open);
    test_reopen_persistence(&open);
    test_storage_paths_and_disk_bytes(&open);
}

fn test_table_lifecycle<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    assert!(!engine.table_exists("alpha"));
    assert_eq!(engine.table_count(), 0);

    let alpha = engine.open_table("alpha", &TableConfig::default()).unwrap();
    assert!(engine.table_exists("alpha"));
    assert_eq!(engine.table_count(), 1);

    // Re-opening the same table name returns the same handle without creating a second table.
    let alpha_again = engine.open_table("alpha", &TableConfig::default()).unwrap();
    assert_eq!(alpha, alpha_again);
    assert_eq!(engine.table_count(), 1);

    let beta = engine.open_table("beta", &TableConfig::default()).unwrap();
    assert_ne!(alpha, beta);
    assert!(engine.table_exists("beta"));
    assert_eq!(engine.table_count(), 2);
}

fn test_point_ops_and_ordering<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    let table = engine.open_table("items", &TableConfig::default()).unwrap();

    assert_eq!(engine.get(table, b"missing").unwrap(), None);

    let keys: &[&[u8]] = &[
        b"\xff\xff",
        b"\x00",
        b"b",
        b"a",
        b"aa",
        b"\x00\x00",
        b"\xff",
    ];
    let ops: Vec<WriteOp> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| WriteOp::Put {
            table,
            key: bv(k),
            value: bv(&[i as u8]),
        })
        .collect();
    let stats = engine.commit(&mut ops.into_iter()).unwrap();
    assert_eq!(stats.op_count, keys.len());

    // Overwrite and delete
    let ops = [
        WriteOp::Put {
            table,
            key: bv(b"a"),
            value: bv(b"updated"),
        },
        WriteOp::Delete {
            table,
            key: bv(b"b"),
        },
    ];
    engine.commit(&mut ops.into_iter()).unwrap();

    assert_eq!(engine.get(table, b"a").unwrap(), Some(bv(b"updated")));
    assert_eq!(engine.get(table, b"b").unwrap(), None);

    let all = collect_range(engine.as_ref(), table, KeyRange::All);
    let actual_keys: Vec<Vec<u8>> = all.into_iter().map(|(k, _)| k).collect();
    let expected_keys: Vec<Vec<u8>> = vec![
        b"\x00".to_vec(),
        b"\x00\x00".to_vec(),
        b"a".to_vec(),
        b"aa".to_vec(),
        b"\xff".to_vec(),
        b"\xff\xff".to_vec(),
    ];
    assert_eq!(actual_keys, expected_keys);
}

fn test_range_bounds_and_prefix<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    let table = engine
        .open_table("ranges", &TableConfig::default())
        .unwrap();

    let entries: &[(&[u8], &[u8])] = &[
        (b"a0", b"0"),
        (b"a1", b"1"),
        (b"a2", b"2"),
        (b"b0", b"3"),
        (b"\xff\x00", b"4"),
        (b"\xff\xff", b"5"),
        (b"\xff\xff\x01", b"6"),
    ];
    engine
        .commit(&mut entries.iter().map(|(k, v)| WriteOp::Put {
            table,
            key: bv(k),
            value: bv(v),
        }))
        .unwrap();

    // Inclusive range includes both endpoints
    let mid = collect_range(
        engine.as_ref(),
        table,
        KeyRange::Inclusive(bv(b"a1"), bv(b"b0")),
    );
    assert_eq!(
        mid,
        vec![
            (b"a1".to_vec(), b"1".to_vec()),
            (b"a2".to_vec(), b"2".to_vec()),
            (b"b0".to_vec(), b"3".to_vec()),
        ]
    );

    // Single-key inclusive range
    let single = collect_range(
        engine.as_ref(),
        table,
        KeyRange::Inclusive(bv(b"a2"), bv(b"a2")),
    );
    assert_eq!(single, vec![(b"a2".to_vec(), b"2".to_vec())]);

    // Inverted inclusive range is empty
    let empty = collect_range(
        engine.as_ref(),
        table,
        KeyRange::Inclusive(bv(b"b0"), bv(b"a0")),
    );
    assert!(empty.is_empty());

    // Prefix scan
    let pref_a = collect_range(engine.as_ref(), table, KeyRange::Prefix(bv(b"a")));
    assert_eq!(
        pref_a,
        vec![
            (b"a0".to_vec(), b"0".to_vec()),
            (b"a1".to_vec(), b"1".to_vec()),
            (b"a2".to_vec(), b"2".to_vec()),
        ]
    );

    // All-0xff prefix must not overflow upper-bound calculation
    let pref_ff = collect_range(engine.as_ref(), table, KeyRange::Prefix(bv(b"\xff\xff")));
    assert_eq!(
        pref_ff,
        vec![
            (b"\xff\xff".to_vec(), b"5".to_vec()),
            (b"\xff\xff\x01".to_vec(), b"6".to_vec()),
        ]
    );

    // Empty prefix matches all keys
    let pref_empty = collect_range(engine.as_ref(), table, KeyRange::Prefix(bv(b"")));
    assert_eq!(pref_empty.len(), entries.len());
}

fn test_atomic_multi_table_commit<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    let t1 = engine.open_table("t1", &TableConfig::default()).unwrap();
    let t2 = engine.open_table("t2", &TableConfig::default()).unwrap();

    let ops = [
        WriteOp::Put {
            table: t1,
            key: bv(b"k"),
            value: bv(b"v1"),
        },
        WriteOp::Put {
            table: t2,
            key: bv(b"k"),
            value: bv(b"v2"),
        },
    ];
    engine.commit(&mut ops.into_iter()).unwrap();
    assert_eq!(engine.get(t1, b"k").unwrap(), Some(bv(b"v1")));
    assert_eq!(engine.get(t2, b"k").unwrap(), Some(bv(b"v2")));

    let ops = [
        WriteOp::Delete {
            table: t1,
            key: bv(b"k"),
        },
        WriteOp::Put {
            table: t2,
            key: bv(b"k"),
            value: bv(b"v2-next"),
        },
    ];
    engine.commit(&mut ops.into_iter()).unwrap();
    assert_eq!(engine.get(t1, b"k").unwrap(), None);
    assert_eq!(engine.get(t2, b"k").unwrap(), Some(bv(b"v2-next")));
}

fn test_concurrent_multi_cursor_snapshot_isolation<F: Fn(&Path) -> Arc<dyn StorageEngine>>(
    open: &F,
) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    let t1 = engine.open_table("s1", &TableConfig::default()).unwrap();
    let t2 = engine.open_table("s2", &TableConfig::default()).unwrap();

    engine
        .commit(
            &mut [
                WriteOp::Put {
                    table: t1,
                    key: bv(b"a"),
                    value: bv(b"1"),
                },
                WriteOp::Put {
                    table: t1,
                    key: bv(b"b"),
                    value: bv(b"2"),
                },
                WriteOp::Put {
                    table: t2,
                    key: bv(b"x"),
                    value: bv(b"10"),
                },
                WriteOp::Put {
                    table: t2,
                    key: bv(b"y"),
                    value: bv(b"20"),
                },
            ]
            .into_iter(),
        )
        .unwrap();

    let snap_before = engine.snapshot().unwrap();

    // Mutate both tables after snapshot creation
    engine
        .commit(
            &mut [
                WriteOp::Put {
                    table: t1,
                    key: bv(b"a"),
                    value: bv(b"1-mutated"),
                },
                WriteOp::Delete {
                    table: t1,
                    key: bv(b"b"),
                },
                WriteOp::Put {
                    table: t2,
                    key: bv(b"z"),
                    value: bv(b"30"),
                },
            ]
            .into_iter(),
        )
        .unwrap();

    // Interleave two cursors on the same snapshot (like SnapshotExportSession)
    {
        let mut c1 = snap_before.range(t1, KeyRange::All).unwrap();
        let mut c2 = snap_before.range(t2, KeyRange::All).unwrap();
        assert_eq!(c1.next().unwrap().unwrap(), (bv(b"a"), bv(b"1")));
        assert_eq!(c2.next().unwrap().unwrap(), (bv(b"x"), bv(b"10")));
        assert_eq!(c1.next().unwrap().unwrap(), (bv(b"b"), bv(b"2")));
        assert_eq!(c2.next().unwrap().unwrap(), (bv(b"y"), bv(b"20")));
        assert!(c1.next().is_none());
        assert!(c2.next().is_none());
    }

    // Verify snapshot + cursors can be moved across threads (Send bound)
    let moved_result = std::thread::spawn(move || {
        let mut iter = snap_before.range(t1, KeyRange::Prefix(bv(b"a"))).unwrap();
        let first = iter.next().unwrap().unwrap();
        assert!(iter.next().is_none());
        (first, snap_before.get(t2, b"z").unwrap())
    })
    .join()
    .unwrap();
    assert_eq!(moved_result.0, (bv(b"a"), bv(b"1")));
    assert_eq!(moved_result.1, None);

    // Live engine and a fresh snapshot see the mutations
    let snap_after = engine.snapshot().unwrap();
    assert_eq!(snap_after.get(t1, b"a").unwrap(), Some(bv(b"1-mutated")));
    assert_eq!(snap_after.get(t1, b"b").unwrap(), None);
    assert_eq!(snap_after.get(t2, b"z").unwrap(), Some(bv(b"30")));
}

fn test_reopen_persistence<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    {
        let engine = open(&db_path);
        let t1 = engine
            .open_table("persist_a", &TableConfig::default())
            .unwrap();
        let t2 = engine
            .open_table("persist_b", &TableConfig::default())
            .unwrap();
        engine
            .commit(
                &mut [
                    WriteOp::Put {
                        table: t1,
                        key: bv(b"hello"),
                        value: bv(b"world"),
                    },
                    WriteOp::Put {
                        table: t2,
                        key: bv(b"num"),
                        value: bv(b"42"),
                    },
                ]
                .into_iter(),
            )
            .unwrap();
        engine.sync().unwrap();
    }

    let reopened = open(&db_path);
    assert!(reopened.table_exists("persist_a"));
    assert!(reopened.table_exists("persist_b"));
    let t1 = reopened
        .open_table("persist_a", &TableConfig::default())
        .unwrap();
    let t2 = reopened
        .open_table("persist_b", &TableConfig::default())
        .unwrap();
    assert_eq!(reopened.get(t1, b"hello").unwrap(), Some(bv(b"world")));
    assert_eq!(reopened.get(t2, b"num").unwrap(), Some(bv(b"42")));
}

fn test_storage_paths_and_disk_bytes<F: Fn(&Path) -> Arc<dyn StorageEngine>>(open: &F) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let engine = open(&db_path);
    let paths = engine.storage_paths();
    assert!(!paths.is_empty());
    assert!(paths.iter().any(|p| p == &db_path));
    let _bytes = engine.disk_bytes();
}

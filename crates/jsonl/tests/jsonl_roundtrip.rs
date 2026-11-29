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

use moor_common::model::{CommitResult, HasUuid, PropFlag, ValSet, WorldStateSource};
use moor_db::{Database, DatabaseConfig, TxDB};
use moor_jsonl::{
    JsonlError, JsonlExportOptions, JsonlImportOptions, JsonlReader, JsonlRecord,
    UnsupportedPolicy, convert_textdump_reader_to_jsonl, export_snapshot_to_path,
    export_snapshot_to_writer, import_jsonl_path, import_jsonl_reader,
};
use moor_objdef::{ObjectDumpOptions, dump_snapshot_object_definitions_with_options};
use moor_var::{ErrorCode, NOTHING, Obj, Sequence, Symbol, UuObjid, Variant, program::ProgramType};
use pretty_assertions::assert_eq;
use std::{
    collections::BTreeMap,
    fs,
    io::Cursor,
    path::{Path, PathBuf},
};
use tempfile::tempdir;
use uuid::Uuid;

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(name)
}

fn open_temp_db() -> (TxDB, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let (db, fresh) = TxDB::try_open(
        Some(&dir.path().join("world.db")),
        DatabaseConfig::for_test(),
    )
    .unwrap();
    assert!(fresh);
    (db, dir)
}

fn collect_dir_files(dir: &Path) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_file() {
            let name = entry.file_name().to_string_lossy().to_string();
            let contents = fs::read_to_string(&path).unwrap();
            files.insert(name, contents);
        }
    }
    files
}

#[test]
fn fixture_minimal_imports_and_roundtrips() {
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    let report = import_jsonl_path(
        loader.as_mut(),
        &fixture_path("minimal.jsonl"),
        &JsonlImportOptions::default(),
    )
    .unwrap();
    assert_eq!(report.objects, 3);
    assert_eq!(report.verbs, 1);
    assert_eq!(report.properties, 2);
    assert_eq!(report.overrides, 1);
    assert!(matches!(
        loader.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db.wait_for_persistence().unwrap();

    let snapshot = db.create_snapshot().unwrap();
    assert_eq!(snapshot.max_object().unwrap(), Obj::mk_id(2));
}

#[test]
fn fixture_truncated_is_rejected() {
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    let err = import_jsonl_path(
        loader.as_mut(),
        &fixture_path("truncated.jsonl"),
        &JsonlImportOptions::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, JsonlError::MissingEnd { objects: 1 }),
        "{err:?}"
    );
}

#[test]
fn fixture_all_values_roundtrip_matches_objdef_and_preserves_uuids() {
    let (db1, _dir1) = open_temp_db();
    let mut loader1 = db1.loader_client().unwrap();
    let opts = JsonlImportOptions {
        on_unsupported: UnsupportedPolicy::Fail,
        continue_on_compile_errors: false,
        allow_native_verbs: true,
        bool_type: true,
        anonymous_objects: true,
        custom_errors: true,
        compile_options: Default::default(),
    };
    let report1 =
        import_jsonl_path(loader1.as_mut(), &fixture_path("all_values.jsonl"), &opts).unwrap();
    assert_eq!(report1.objects, 4);
    assert_eq!(report1.verbs, 3);
    assert_eq!(report1.properties, 14);
    assert_eq!(report1.overrides, 1);
    assert!(matches!(
        loader1.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db1.wait_for_persistence().unwrap();

    // Verify UUIDs, max_object, custom error case, -0.0, native verb, clobber flag, last_move.
    let snap1 = db1.create_snapshot().unwrap();
    assert_eq!(snap1.max_object().unwrap(), Obj::mk_id(5));

    let sys = Obj::mk_id(0);
    let verbs1 = snap1.get_object_verbs(&sys).unwrap();
    let expected_verb_uuid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
    assert_eq!(verbs1.iter().next().unwrap().uuid(), expected_verb_uuid);

    let native_uuid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440002").unwrap();
    let native_prog = snap1.get_verb_program(&sys, native_uuid).unwrap();
    assert!(matches!(native_prog, ProgramType::Native(_)));

    let props1 = snap1.get_property_snapshots(&sys).unwrap();
    let big_int_prop = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("big_int"))
        .unwrap();
    assert_eq!(
        big_int_prop.definition.uuid(),
        Uuid::parse_str("6ba7b810-9dad-11d1-80b4-00c04fd430c8").unwrap()
    );
    assert_eq!(
        big_int_prop.value.as_ref().and_then(|v| v.as_integer()),
        Some(9007199254740993)
    );

    let err_custom_prop = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("err_custom"))
        .unwrap();
    let Variant::Err(e) = err_custom_prop.value.as_ref().unwrap().variant() else {
        panic!("expected custom error");
    };
    assert_eq!(
        e.err_type(),
        ErrorCode::ErrCustom(Symbol::mk("E_CustomCase"))
    );
    assert_eq!(e.msg(), Some("denied"));
    assert_eq!(e.value().and_then(|v| v.as_integer()), Some(42));

    let neg_zero_prop = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("neg_zero"))
        .unwrap();
    let neg_zero = neg_zero_prop.value.as_ref().unwrap().as_float().unwrap();
    assert_eq!(neg_zero, 0.0);

    // Verify the JSONL reader itself preserves the negative zero sign bit before FlatBuffers persistence.
    let mut raw_reader =
        JsonlReader::new(moor_jsonl::open_jsonl_reader(&fixture_path("all_values.jsonl")).unwrap())
            .unwrap();
    let Some(JsonlRecord::Object(raw_sys)) = raw_reader.next_record().unwrap() else {
        panic!("expected system object");
    };
    let raw_neg_zero = raw_sys
        .properties
        .iter()
        .find(|p| p.name == "neg_zero")
        .unwrap();
    assert!(
        matches!(raw_neg_zero.value, Some(moor_jsonl::JsonlValue::Float(f)) if f == 0.0 && f.is_sign_negative())
    );

    let clobber_prop = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("clobber_prop"))
        .unwrap();
    assert!(
        clobber_prop
            .permissions
            .as_ref()
            .unwrap()
            .flags()
            .contains(PropFlag::Clobber)
    );
    assert_eq!(clobber_prop.metadata.len(), 1);

    let clear_prop = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("clear_defined"))
        .unwrap();
    assert!(clear_prop.value.is_none());

    let override_only = props1
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("base_prop"))
        .unwrap();
    assert!(override_only.value.is_none());
    assert!(override_only.permissions.is_none());
    assert_eq!(override_only.metadata.len(), 1);

    // Export DB1 to objdef1 AND to gzipped JSONL.
    let tmp = tempdir().unwrap();
    let objdef1 = tmp.path().join("objdef1");
    dump_snapshot_object_definitions_with_options(
        snap1.as_ref(),
        &objdef1,
        ObjectDumpOptions {
            include_baselines: false,
        },
    )
    .unwrap();

    let jsonl_gz = tmp.path().join("world.jsonl.gz");
    let export_stats =
        export_snapshot_to_path(snap1.as_ref(), &jsonl_gz, &JsonlExportOptions::default()).unwrap();
    assert_eq!(export_stats.objects, 4);
    assert_eq!(export_stats.verbs, 3);
    assert_eq!(export_stats.properties, 14);
    assert_eq!(export_stats.overrides, 1);

    // Import gzipped JSONL into DB2, export objdef2, compare objdef dumps byte-for-byte.
    let (db2, _dir2) = open_temp_db();
    let mut loader2 = db2.loader_client().unwrap();
    import_jsonl_path(loader2.as_mut(), &jsonl_gz, &opts).unwrap();
    assert!(matches!(
        loader2.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db2.wait_for_persistence().unwrap();

    let snap2 = db2.create_snapshot().unwrap();
    assert_eq!(snap2.max_object().unwrap(), Obj::mk_id(5));
    assert_eq!(
        snap2
            .get_object_verbs(&sys)
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .uuid(),
        expected_verb_uuid
    );
    // Verify last_move survived round-trip.
    let mut sess2 = snap2.begin_export(&[]).unwrap();
    let mut found_last_move = false;
    while let Some(obj) = sess2.next_object().unwrap() {
        if obj.oid == sys {
            assert!(obj.last_move.is_some());
            found_last_move = true;
        }
    }
    assert!(found_last_move);
    drop(sess2);

    let objdef2 = tmp.path().join("objdef2");
    dump_snapshot_object_definitions_with_options(
        snap2.as_ref(),
        &objdef2,
        ObjectDumpOptions {
            include_baselines: false,
        },
    )
    .unwrap();

    assert_eq!(collect_dir_files(&objdef1), collect_dir_files(&objdef2));
}

#[test]
fn fixture_multiple_inheritance_fail_and_substitute() {
    // Under Fail policy, rejected up front by header features.
    let (db_fail, _dir_fail) = open_temp_db();
    let mut loader_fail = db_fail.loader_client().unwrap();
    let err = import_jsonl_path(
        loader_fail.as_mut(),
        &fixture_path("multiple_inheritance.jsonl"),
        &JsonlImportOptions::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, JsonlError::UnsupportedFeature { .. }),
        "{err:?}"
    );

    // Under Substitute policy, imports cleanly with expected substitutions.
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    let opts = JsonlImportOptions {
        on_unsupported: UnsupportedPolicy::Substitute,
        ..Default::default()
    };
    let report = import_jsonl_path(
        loader.as_mut(),
        &fixture_path("multiple_inheritance.jsonl"),
        &opts,
    )
    .unwrap();
    assert_eq!(report.objects, 4);
    assert_eq!(report.substitutions.get("waif"), Some(&2));
    assert_eq!(report.substitutions.get("color"), Some(&1));
    assert_eq!(report.substitutions.get("extra_parent"), Some(&1));
    assert_eq!(report.substitutions.get("unreachable_override"), Some(&1));
    assert!(matches!(
        loader.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db.wait_for_persistence().unwrap();

    let snap = db.create_snapshot().unwrap();
    let child = Obj::mk_id(4);
    let props = snap.get_property_snapshots(&child).unwrap();
    let top_waif = props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("top_waif"))
        .unwrap();
    assert_eq!(
        top_waif.value.as_ref().and_then(|v| v.as_object()),
        Some(NOTHING)
    );

    let tint = props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("tint"))
        .unwrap();
    assert_eq!(
        tint.value.as_ref().and_then(|v| v.as_string()),
        Some("#ff00aa")
    );
}

#[test]
fn fixture_anonymous_objects_preserve_identity_and_roundtrip() {
    let (db1, _dir1) = open_temp_db();
    let mut loader1 = db1.loader_client().unwrap();
    let opts = JsonlImportOptions {
        anonymous_objects: true,
        ..Default::default()
    };
    let report = import_jsonl_path(
        loader1.as_mut(),
        &fixture_path("anonymous_objects.jsonl"),
        &opts,
    )
    .unwrap();
    assert_eq!(report.objects, 3);
    assert_eq!(report.anonymous_objects, 1);
    assert!(matches!(
        loader1.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db1.wait_for_persistence().unwrap();

    let snap1 = db1.create_snapshot().unwrap();
    let root_props = snap1.get_property_snapshots(&Obj::mk_id(1)).unwrap();
    let ref_a = root_props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("ref_a"))
        .unwrap()
        .value
        .as_ref()
        .unwrap()
        .as_object()
        .unwrap();
    let ref_b_elem = root_props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("ref_b"))
        .unwrap()
        .value
        .as_ref()
        .unwrap()
        .as_list()
        .unwrap()
        .index(0)
        .unwrap()
        .as_object()
        .unwrap();
    assert!(ref_a.is_anonymous());
    assert_eq!(ref_a, ref_b_elem);

    // Export -> reimport -> verify shared anonymous object identity survives.
    let mut buf = Vec::new();
    let stats = export_snapshot_to_writer(snap1.as_ref(), &mut buf, &JsonlExportOptions::default())
        .unwrap();
    assert_eq!(stats.anonymous_objects, 1);

    let (db2, _dir2) = open_temp_db();
    let mut loader2 = db2.loader_client().unwrap();
    let report2 = import_jsonl_reader(loader2.as_mut(), Cursor::new(&buf), &opts).unwrap();
    assert_eq!(report2.anonymous_objects, 1);
    assert!(matches!(
        loader2.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db2.wait_for_persistence().unwrap();

    let snap2 = db2.create_snapshot().unwrap();
    let root_props2 = snap2.get_property_snapshots(&Obj::mk_id(1)).unwrap();
    let ref_a2 = root_props2
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("ref_a"))
        .unwrap()
        .value
        .as_ref()
        .unwrap()
        .as_object()
        .unwrap();
    let ref_b2 = root_props2
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("ref_b"))
        .unwrap()
        .value
        .as_ref()
        .unwrap()
        .as_list()
        .unwrap()
        .index(0)
        .unwrap()
        .as_object()
        .unwrap();
    assert!(ref_a2.is_anonymous());
    assert_eq!(ref_a2, ref_b2);
    let anon_props = snap2.get_property_snapshots(&ref_a2).unwrap();
    let tag = anon_props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("tag"))
        .unwrap();
    assert_eq!(
        tag.value.as_ref().and_then(|v| v.as_string()),
        Some("shared")
    );
}

#[test]
fn top_level_none_property_is_rejected() {
    let jsonl = concat!(
        r#"{"t":"header","format":"moo-jsonl","version":3,"source":{"server":"moor","version":"1.0.0","dialect":"moor"},"features":[],"max_object":0,"players":[]}"#,
        "\n",
        r#"{"t":"object","id":{"obj":0},"name":"Sys","flags":[],"owner":{"obj":0},"location":{"obj":-1},"parents":[],"last_move":null,"verbs":[],"properties":[{"name":"bad","owner":{"obj":0},"perms":"rc","value":{"none":true}}],"overrides":[]}"#,
        "\n",
        r#"{"t":"end","objects":1}"#,
        "\n"
    );
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    let err = import_jsonl_reader(
        loader.as_mut(),
        Cursor::new(jsonl.as_bytes()),
        &JsonlImportOptions::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, JsonlError::TopLevelNoneProperty { .. }),
        "{err:?}"
    );
}

#[test]
fn bool_downgrade_follows_bool_type_flag() {
    let jsonl = concat!(
        r#"{"t":"header","format":"moo-jsonl","version":3,"source":{"server":"moor","version":"1.0.0","dialect":"moor"},"features":["bool"],"max_object":0,"players":[]}"#,
        "\n",
        r#"{"t":"object","id":{"obj":0},"name":"Sys","flags":[],"owner":{"obj":0},"location":{"obj":-1},"parents":[],"last_move":null,"verbs":[],"properties":[{"name":"flag","owner":{"obj":0},"perms":"rc","value":true}],"overrides":[]}"#,
        "\n",
        r#"{"t":"end","objects":1}"#,
        "\n"
    );
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    let opts = JsonlImportOptions {
        on_unsupported: UnsupportedPolicy::Substitute,
        bool_type: false,
        ..Default::default()
    };
    let report =
        import_jsonl_reader(loader.as_mut(), Cursor::new(jsonl.as_bytes()), &opts).unwrap();
    assert_eq!(report.substitutions.get("bool_to_int"), Some(&1));
    assert!(matches!(
        loader.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db.wait_for_persistence().unwrap();

    let snap = db.create_snapshot().unwrap();
    let props = snap.get_property_snapshots(&Obj::mk_id(0)).unwrap();
    let flag = props
        .iter()
        .find(|p| p.definition.name() == Symbol::mk("flag"))
        .unwrap();
    assert_eq!(flag.value.as_ref().and_then(|v| v.as_integer()), Some(1));
}

#[test]
fn textdump_to_jsonl_fixes_vf_debug_and_preserves_max_object() {
    // Minimal LambdaMOO v4 textdump: 2 objects allocated (#0 live, #1 recycled),
    // 1 verb with VF_WRITE (2) only (must NOT set Debug!), 1 property.
    let td = concat!(
        "** LambdaMOO Database, Format Version 4 **\n",
        "2\n",
        "1\n",
        "0\n",
        "1\n",
        "0\n",
        "#0\n",
        "Root\n",
        "\n",
        "1\n",
        "0\n",
        "-1\n",
        "-1\n",
        "-1\n",
        "-1\n",
        "-1\n",
        "-1\n",
        "1\n",
        "test_verb\n",
        "0\n",
        "2\n",
        "-1\n",
        "1\n",
        "hello\n",
        "1\n",
        "2\n",
        "world\n",
        "0\n",
        "5\n",
        "#1 recycled\n",
        "#0:0\n",
        "return 42;\n",
        ".\n"
    );

    let mut out = Vec::new();
    let stats = convert_textdump_reader_to_jsonl(Cursor::new(td.as_bytes()), &mut out).unwrap();
    assert_eq!(stats.objects, 1);
    assert_eq!(stats.verbs, 1);
    assert_eq!(stats.properties, 1);

    let mut reader = JsonlReader::new(Cursor::new(&out)).unwrap();
    assert_eq!(reader.header().max_object, 1);
    let Some(JsonlRecord::Object(obj)) = reader.next_record().unwrap() else {
        panic!("expected object record");
    };
    assert_eq!(obj.verbs[0].perms, "w", "VF_WRITE must not set 'd' flag");
    assert_eq!(
        obj.verbs[0].code.as_deref(),
        Some(&["return 42;".to_string()][..])
    );

    // Ensure the converted JSONL imports cleanly into mooR.
    let (db, _dir) = open_temp_db();
    let mut loader = db.loader_client().unwrap();
    import_jsonl_reader(
        loader.as_mut(),
        Cursor::new(&out),
        &JsonlImportOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        loader.commit().unwrap(),
        CommitResult::Success { .. }
    ));
    db.wait_for_persistence().unwrap();
    let snap = db.create_snapshot().unwrap();
    assert_eq!(snap.max_object().unwrap(), Obj::mk_id(1));
    let _ = UuObjid::from_uuid_string("048D05-1234567890").unwrap();
    let _ = db.new_world_state().unwrap();
}

#[test]
#[ignore = "requires TOASTSTUNT_BIN environment variable pointing to a moo-jsonl v3 ToastStunt binary"]
fn cross_server_toaststunt_roundtrip() {
    let bin = std::env::var("TOASTSTUNT_BIN")
        .expect("set TOASTSTUNT_BIN to run cross-server ToastStunt JSONL test");
    assert!(Path::new(&bin).exists(), "TOASTSTUNT_BIN not found: {bin}");
    // Placeholder harness for cross-server verification once ToastStunt Task A9 lands.
    let _ = fixture_path("minimal.jsonl");
}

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

use crate::{
    error::JsonlError,
    io::{JsonlWriter, open_jsonl_writer, path_is_gzip},
    model::{
        JSONL_FORMAT_NAME, JSONL_FORMAT_VERSION, JsonlCodeForm, JsonlErrorValue, JsonlFlyweight,
        JsonlHeader, JsonlLambda, JsonlLastMove, JsonlMetadata, JsonlNativeVerb, JsonlObjRef,
        JsonlObject, JsonlOverride, JsonlProperty, JsonlSource, JsonlValue, JsonlVerb, features,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use moor_common::{
    matching::Preposition,
    model::{
        HasUuid, ObjFlag, PrepSpec, PropFlag, VerbFlag,
        loader::{SnapshotExportObject, SnapshotInterface},
        preposition_to_string,
    },
    util::BitEnum,
};
use moor_compiler::{program_to_tree, unparse_lambda_source, unparse_objsub};
use moor_var::{Associative, ErrorCode, NOTHING, Obj, Symbol, Var, Variant, program::ProgramType};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    io::Write,
    path::Path,
};

#[derive(Debug, Clone)]
pub struct JsonlExportOptions {
    pub server_version: String,
    pub include_uuids: bool,
    pub gzip: Option<bool>,
}

impl Default for JsonlExportOptions {
    fn default() -> Self {
        Self {
            server_version: env!("CARGO_PKG_VERSION").to_string(),
            include_uuids: true,
            gzip: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JsonlExportStats {
    pub objects: usize,
    pub anonymous_objects: usize,
    pub verbs: usize,
    pub properties: usize,
    pub overrides: usize,
}

struct ExportContext {
    features: BTreeSet<&'static str>,
    anon_ids: HashMap<Obj, u64>,
    next_anon_id: u64,
    include_uuids: bool,
}

impl ExportContext {
    fn new(include_uuids: bool) -> Self {
        Self {
            features: BTreeSet::new(),
            anon_ids: HashMap::new(),
            next_anon_id: 0,
            include_uuids,
        }
    }

    fn register_live_anon(&mut self, obj: Obj) {
        if obj.is_anonymous() {
            self.features.insert(features::ANON);
            self.anon_ids.entry(obj).or_insert_with(|| {
                let id = self.next_anon_id;
                self.next_anon_id += 1;
                id
            });
        }
    }

    fn obj_to_ref(&mut self, obj: Obj) -> JsonlObjRef {
        if obj.is_anonymous() {
            self.features.insert(features::ANON);
            JsonlObjRef::Anon(self.anon_ids.get(&obj).copied())
        } else if let Some(uu) = obj.uuobjid() {
            self.features.insert(features::UUOBJID);
            JsonlObjRef::UuObj(uu.to_uuid_string())
        } else {
            JsonlObjRef::Obj(obj.id().0)
        }
    }

    fn var_to_value(&mut self, var: &Var) -> Result<JsonlValue, JsonlError> {
        match var.variant() {
            Variant::None => Ok(JsonlValue::None),
            Variant::Bool(b) => {
                self.features.insert(features::BOOL);
                Ok(JsonlValue::Bool(b))
            }
            Variant::Int(i) => Ok(JsonlValue::Int(i)),
            Variant::Float(f) => {
                if !f.is_finite() {
                    return Err(JsonlError::NonFiniteFloat);
                }
                self.features.insert(features::FLOAT);
                Ok(JsonlValue::Float(f))
            }
            Variant::Obj(obj) => Ok(JsonlValue::Obj(self.obj_to_ref(obj))),
            Variant::Sym(sym) => {
                self.features.insert(features::SYMBOL);
                Ok(JsonlValue::Sym(sym.as_string()))
            }
            Variant::Str(s) => Ok(JsonlValue::Str(s.as_str().to_string())),
            Variant::List(list) => {
                let mut items = Vec::with_capacity(list.len());
                for item in list.iter() {
                    items.push(self.var_to_value(&item)?);
                }
                Ok(JsonlValue::List(items))
            }
            Variant::Map(map) => {
                self.features.insert(features::MAP);
                let mut pairs = Vec::with_capacity(map.len());
                for (k, v) in map.iter() {
                    pairs.push((self.var_to_value(&k)?, self.var_to_value(&v)?));
                }
                Ok(JsonlValue::Map(pairs))
            }
            Variant::Err(err) => {
                let name = match err.err_type() {
                    ErrorCode::ErrCustom(sym) => {
                        self.features.insert(features::CUSTOM_ERRORS);
                        sym.as_string()
                    }
                    builtin => String::from(builtin),
                };
                let msg = err.msg().map(str::to_string);
                let value = match err.value() {
                    Some(v) => Some(Box::new(self.var_to_value(v)?)),
                    None => None,
                };
                if msg.is_some() || value.is_some() {
                    self.features.insert(features::ERROR_PAYLOADS);
                }
                Ok(JsonlValue::Err(JsonlErrorValue { name, msg, value }))
            }
            Variant::Binary(bin) => {
                self.features.insert(features::BYTES);
                Ok(JsonlValue::Bytes(BASE64_STANDARD.encode(bin.as_bytes())))
            }
            Variant::Flyweight(fw) => {
                self.features.insert(features::FLYWEIGHT);
                let delegate = self.obj_to_ref(*fw.delegate());
                let mut slots = Vec::with_capacity(fw.slots_storage().len());
                for (k, v) in fw.slots_storage().iter() {
                    slots.push((k.as_string(), self.var_to_value(v)?));
                }
                let mut contents = Vec::with_capacity(fw.contents().len());
                for item in fw.contents().iter() {
                    contents.push(self.var_to_value(&item)?);
                }
                Ok(JsonlValue::Flyweight(Box::new(JsonlFlyweight {
                    delegate,
                    slots,
                    contents,
                })))
            }
            Variant::Lambda(lambda) => {
                self.features.insert(features::LAMBDA);
                let source = unparse_lambda_source(lambda, None).map_err(|e| {
                    JsonlError::DecompileError {
                        object: "<lambda>".to_string(),
                        verb: "<closure>".to_string(),
                        detail: e.to_string(),
                    }
                })?;
                let var_names = lambda.0.body.var_names();
                let mut captured = Vec::new();
                for (scope_depth, frame) in lambda.0.captured_env.iter().enumerate() {
                    let mut frame_entries = Vec::new();
                    for (var_offset, var_value) in frame.iter().enumerate() {
                        if var_value.is_none() {
                            continue;
                        }
                        let maybe_name = var_names.names().iter().find_map(|name| {
                            if name.1 as usize == scope_depth && name.0 as usize == var_offset {
                                var_names.ident_for_name(name)
                            } else {
                                None
                            }
                        });
                        if let Some(symbol) = maybe_name {
                            frame_entries.push((symbol.as_string(), self.var_to_value(var_value)?));
                        }
                    }
                    if !frame_entries.is_empty() {
                        captured.push(frame_entries);
                    }
                }
                let self_var = lambda
                    .0
                    .self_var
                    .and_then(|name| var_names.ident_for_name(&name))
                    .map(|sym| sym.as_string());
                Ok(JsonlValue::Lambda(Box::new(JsonlLambda {
                    source,
                    captured,
                    self_var,
                })))
            }
        }
    }

    fn metadata_to_map(&mut self, entries: &[(Symbol, Var)]) -> Result<JsonlMetadata, JsonlError> {
        let mut map = BTreeMap::new();
        for (k, v) in entries {
            map.insert(k.as_string(), self.var_to_value(v)?);
        }
        Ok(map)
    }

    fn export_last_move(
        &mut self,
        last_move: Option<&Var>,
    ) -> Result<Option<JsonlLastMove>, JsonlError> {
        let Some(var) = last_move else {
            return Ok(None);
        };
        let Variant::Map(m) = var.variant() else {
            return Ok(None);
        };
        if m.is_empty() {
            return Ok(None);
        }
        let mut source = None;
        let mut time = None;
        for (k, v) in m.iter() {
            let Some(key_str) = k.as_string() else {
                continue;
            };
            if key_str.eq_ignore_ascii_case("source") {
                source = v.as_object();
            } else if key_str.eq_ignore_ascii_case("time") {
                time = v.as_integer();
            }
        }
        match (source, time) {
            (Some(src), Some(ts)) => Ok(Some(JsonlLastMove {
                source: self.obj_to_ref(src),
                time: ts,
            })),
            _ => Ok(None),
        }
    }

    fn export_object(
        &mut self,
        obj: SnapshotExportObject,
        stats: &mut JsonlExportStats,
    ) -> Result<JsonlObject, JsonlError> {
        let id = self.obj_to_ref(obj.oid);
        let flags = obj_flags_to_names(obj.flags);
        let owner = self.obj_to_ref(obj.owner);
        let location = self.obj_to_ref(obj.location);
        let parents = if obj.parent == NOTHING {
            Vec::new()
        } else {
            vec![self.obj_to_ref(obj.parent)]
        };
        let last_move = self.export_last_move(obj.last_move.as_ref())?;
        let metadata = self.metadata_to_map(&obj.metadata)?;

        let mut verbs = Vec::with_capacity(obj.verbs.len());
        let empty_subs = HashMap::new();
        for verb in obj.verbs {
            let names: Vec<String> = verb.names.iter().map(Symbol::as_string).collect();
            let verb_label = names.first().cloned().unwrap_or_default();
            let perms = verb_flags_to_perms(verb.flags);
            let args = [
                verb.argspec.dobj.to_string().to_string(),
                verb.argspec.iobj.to_string().to_string(),
            ];
            if matches!(verb.argspec.prep, PrepSpec::Other(Preposition::NamedCalled)) {
                self.features.insert(features::NAMED_PREPOSITION);
            }
            let prep = preposition_to_string(&verb.argspec.prep).to_string();
            let (code, code_form, native) = match verb.program {
                ProgramType::MooR(program) => {
                    let tree =
                        program_to_tree(&program).map_err(|e| JsonlError::DecompileError {
                            object: obj.oid.to_string(),
                            verb: verb_label.clone(),
                            detail: e.to_string(),
                        })?;
                    let lines = unparse_objsub(&tree, false, true, &empty_subs).map_err(|e| {
                        JsonlError::DecompileError {
                            object: obj.oid.to_string(),
                            verb: verb_label.clone(),
                            detail: e.to_string(),
                        }
                    })?;
                    (Some(lines), Some(JsonlCodeForm::Listing), None)
                }
                ProgramType::Native(native) => {
                    self.features.insert(features::NATIVE_VERBS);
                    (
                        None,
                        None,
                        Some(JsonlNativeVerb {
                            library: native.library.as_string(),
                            function: native.function.as_string(),
                        }),
                    )
                }
            };
            let verb_metadata = self.metadata_to_map(&verb.metadata)?;
            verbs.push(JsonlVerb {
                uuid: self.include_uuids.then(|| verb.uuid.to_string()),
                names,
                owner: self.obj_to_ref(verb.owner),
                perms,
                args,
                prep,
                code,
                code_form,
                native,
                metadata: verb_metadata,
            });
        }

        let mut properties = Vec::new();
        let mut overrides = Vec::new();
        for prop in obj.properties {
            let prop_name = prop.definition.name().as_string();
            let prop_metadata = self.metadata_to_map(&prop.metadata)?;
            let value = match prop.value {
                Some(ref v) => Some(self.var_to_value(v)?),
                None => None,
            };
            if prop.definition.definer() == obj.oid {
                let perms = prop.permissions.ok_or_else(|| {
                    JsonlError::InvalidValue(format!(
                        "missing canonical permissions on definer {} for property '{}'",
                        obj.oid, prop_name
                    ))
                })?;
                if perms.flags().contains(PropFlag::Clobber) {
                    self.features.insert(features::CLOBBER);
                }
                properties.push(JsonlProperty {
                    uuid: self
                        .include_uuids
                        .then(|| prop.definition.uuid().to_string()),
                    name: prop_name,
                    owner: self.obj_to_ref(perms.owner()),
                    perms: prop_flags_to_perms(perms.flags()),
                    value,
                    metadata: prop_metadata,
                });
            } else {
                let (prop_owner, prop_perms) = match prop.permissions {
                    Some(perms) => {
                        if perms.flags().contains(PropFlag::Clobber) {
                            self.features.insert(features::CLOBBER);
                        }
                        (
                            Some(self.obj_to_ref(perms.owner())),
                            Some(prop_flags_to_perms(perms.flags())),
                        )
                    }
                    None => (None, None),
                };
                overrides.push(JsonlOverride {
                    definer: self.obj_to_ref(prop.definition.definer()),
                    name: prop_name,
                    owner: prop_owner,
                    perms: prop_perms,
                    value,
                    metadata: prop_metadata,
                });
            }
        }

        properties.sort_by(|a, b| a.name.cmp(&b.name));
        overrides.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.definer.cmp(&b.definer)));

        stats.objects += 1;
        if obj.oid.is_anonymous() {
            stats.anonymous_objects += 1;
        }
        stats.verbs += verbs.len();
        stats.properties += properties.len();
        stats.overrides += overrides.len();

        Ok(JsonlObject {
            id,
            name: obj.name,
            flags,
            owner,
            location,
            parents,
            contents: None,
            children: None,
            last_move,
            metadata,
            verbs,
            properties,
            overrides,
        })
    }
}

fn obj_sort_key(obj: Obj) -> (u8, i64, u64) {
    if obj.is_anonymous() {
        (2, 0, obj.as_u64())
    } else if obj.is_uuobjid() {
        (1, 0, obj.as_u64())
    } else {
        (0, i64::from(obj.id().0), 0)
    }
}

pub fn obj_flags_to_names(flags: BitEnum<ObjFlag>) -> Vec<String> {
    let mut out = Vec::new();
    if flags.contains(ObjFlag::User) {
        out.push("player".to_string());
    }
    if flags.contains(ObjFlag::Programmer) {
        out.push("programmer".to_string());
    }
    if flags.contains(ObjFlag::Wizard) {
        out.push("wizard".to_string());
    }
    if flags.contains(ObjFlag::Read) {
        out.push("read".to_string());
    }
    if flags.contains(ObjFlag::Write) {
        out.push("write".to_string());
    }
    if flags.contains(ObjFlag::Fertile) {
        out.push("fertile".to_string());
    }
    out
}

pub fn verb_flags_to_perms(flags: BitEnum<VerbFlag>) -> String {
    let mut out = String::with_capacity(4);
    if flags.contains(VerbFlag::Read) {
        out.push('r');
    }
    if flags.contains(VerbFlag::Write) {
        out.push('w');
    }
    if flags.contains(VerbFlag::Exec) {
        out.push('x');
    }
    if flags.contains(VerbFlag::Debug) {
        out.push('d');
    }
    out
}

pub fn prop_flags_to_perms(flags: BitEnum<PropFlag>) -> String {
    let mut out = String::with_capacity(4);
    if flags.contains(PropFlag::Read) {
        out.push('r');
    }
    if flags.contains(PropFlag::Write) {
        out.push('w');
    }
    if flags.contains(PropFlag::Chown) {
        out.push('c');
    }
    if flags.contains(PropFlag::Clobber) {
        out.push('o');
    }
    out
}

/// Export a database snapshot as `moo-jsonl` v3 to an arbitrary `Write` sink.
pub fn export_snapshot_to_writer<W: Write>(
    snapshot: &dyn SnapshotInterface,
    writer: W,
    options: &JsonlExportOptions,
) -> Result<JsonlExportStats, JsonlError> {
    let mut session = snapshot.begin_export(&[])?;
    let mut raw_objects = Vec::with_capacity(session.object_count());
    while let Some(object) = session.next_object()? {
        raw_objects.push(object);
    }
    raw_objects.sort_by_key(|o| obj_sort_key(o.oid));

    let max_object_obj = snapshot.max_object()?;
    let max_object = if max_object_obj == NOTHING {
        -1
    } else {
        max_object_obj.id().0
    };

    let mut ctx = ExportContext::new(options.include_uuids);
    // Pre-assign deterministic dump-local anonymous IDs in sorted object order.
    for obj in &raw_objects {
        ctx.register_live_anon(obj.oid);
    }

    let mut players = Vec::new();
    let mut stats = JsonlExportStats::default();
    let mut exported_objects = Vec::with_capacity(raw_objects.len());
    for obj in raw_objects {
        let is_player = obj.flags.contains(ObjFlag::User);
        let exported = ctx.export_object(obj, &mut stats)?;
        if is_player {
            players.push(exported.id.clone());
        }
        exported_objects.push(exported);
    }

    let header = JsonlHeader {
        format: JSONL_FORMAT_NAME.to_string(),
        version: JSONL_FORMAT_VERSION,
        source: JsonlSource {
            server: "moor".to_string(),
            version: options.server_version.clone(),
            dialect: "moor".to_string(),
        },
        features: ctx.features.into_iter().map(str::to_string).collect(),
        max_object,
        players,
    };

    let mut jsonl_writer = JsonlWriter::new(writer);
    jsonl_writer.write_header(&header)?;
    for object in &exported_objects {
        jsonl_writer.write_object(object)?;
    }
    jsonl_writer.finish()?;

    Ok(stats)
}

/// Export a database snapshot atomically to `path` via `<path>.in-progress` -> rename.
/// Uses gzip compression automatically when `path` ends with `.gz` (or when `options.gzip == Some(true)`).
pub fn export_snapshot_to_path(
    snapshot: &dyn SnapshotInterface,
    path: &Path,
    options: &JsonlExportOptions,
) -> Result<JsonlExportStats, JsonlError> {
    let Some(file_name) = path.file_name() else {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "JSONL export path must name a file",
        )));
    };
    if path.exists() {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("JSONL output path already exists: {}", path.display()),
        )));
    }
    let mut in_progress_name = file_name.to_os_string();
    in_progress_name.push(".in-progress");
    let in_progress_path = path.with_file_name(in_progress_name);
    if in_progress_path.exists() {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "Incomplete JSONL output path already exists: {}",
                in_progress_path.display()
            ),
        )));
    }

    let use_gzip = options.gzip.unwrap_or_else(|| path_is_gzip(path));
    let result = (|| {
        let writer = open_jsonl_writer(&in_progress_path, use_gzip)?;
        export_snapshot_to_writer(snapshot, writer, options)
    })();

    match result {
        Ok(stats) => {
            fs::rename(&in_progress_path, path)?;
            Ok(stats)
        }
        Err(err) => {
            let _ = fs::remove_file(&in_progress_path);
            Err(err)
        }
    }
}

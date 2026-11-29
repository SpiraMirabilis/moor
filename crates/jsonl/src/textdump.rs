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

//! Lossless offline conversion from LambdaMOO / ToastStunt / mooR textdumps to `moo-jsonl` v3.

use crate::{
    error::JsonlError,
    export::{JsonlExportStats, obj_flags_to_names, prop_flags_to_perms, verb_flags_to_perms},
    io::{JsonlWriter, open_jsonl_writer, path_is_gzip},
    model::{
        JSONL_FORMAT_NAME, JSONL_FORMAT_VERSION, JsonlCodeForm, JsonlErrorValue, JsonlFlyweight,
        JsonlHeader, JsonlLambda, JsonlLastMove, JsonlObjRef, JsonlObject, JsonlOverride,
        JsonlProperty, JsonlSource, JsonlValue, JsonlVerb, features,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use moor_common::{
    matching::Preposition,
    model::{ArgSpec, ObjFlag, PrepSpec, PropFlag, VerbFlag, preposition_to_string},
    util::BitEnum,
};
use moor_compiler::unparse_lambda_source;
use moor_textdump::{Object, Textdump, TextdumpReader, TextdumpVersion};
use moor_var::{Associative, ErrorCode, Obj, Symbol, Var, Variant};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::{self, File},
    io::{BufReader, Read, Write},
    path::Path,
};

// LambdaMOO / ToastStunt verb permission bits (octal 01, 02, 04, 010).
const TD_VF_READ: u16 = 0x1;
const TD_VF_WRITE: u16 = 0x2;
const TD_VF_EXEC: u16 = 0x4;
const TD_VF_DEBUG: u16 = 0x8;
const TD_VF_DOBJSHIFT: u16 = 4;
const TD_VF_IOBJSHIFT: u16 = 6;
const TD_VF_OBJMASK: u16 = 0x3;

const TD_ASPEC_NONE: u16 = 0;
const TD_ASPEC_ANY: u16 = 1;
const TD_ASPEC_THIS: u16 = 2;

const TD_PREP_ANY: i16 = -2;
const TD_PREP_NONE: i16 = -1;

#[derive(Debug, Clone, Default)]
pub struct TextdumpToJsonlOptions {
    pub gzip: Option<bool>,
}

struct ConvertContext {
    features: BTreeSet<&'static str>,
    anon_ids: HashMap<Obj, u64>,
    next_anon_id: u64,
}

impl ConvertContext {
    fn new() -> Self {
        Self {
            features: BTreeSet::new(),
            anon_ids: HashMap::new(),
            next_anon_id: 0,
        }
    }

    fn obj_to_ref(&mut self, obj: Obj) -> JsonlObjRef {
        if obj.is_anonymous() {
            self.features.insert(features::ANON);
            let id = *self.anon_ids.entry(obj).or_insert_with(|| {
                let id = self.next_anon_id;
                self.next_anon_id += 1;
                id
            });
            JsonlObjRef::Anon(Some(id))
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
                    JsonlError::TextdumpConversion(format!("failed to unparse lambda: {e}"))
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

    fn convert_last_move(&mut self, lm: Option<&Var>) -> Option<JsonlLastMove> {
        let var = lm?;
        let Variant::Map(m) = var.variant() else {
            return None;
        };
        if m.is_empty() {
            return None;
        }
        let mut source = None;
        let mut time = None;
        for (k, v) in m.iter() {
            let Some(ks) = k.as_string() else {
                continue;
            };
            if ks.eq_ignore_ascii_case("source") {
                source = v.as_object();
            } else if ks.eq_ignore_ascii_case("time") {
                time = v.as_integer();
            }
        }
        match (source, time) {
            (Some(src), Some(ts)) => Some(JsonlLastMove {
                source: self.obj_to_ref(src),
                time: ts,
            }),
            _ => None,
        }
    }
}

/// Linearize property definition slots for `obj` matching LambdaMOO and ToastStunt's BFS ancestor
/// traversal order (`[obj]` followed by breadth-first deduplicated ancestors).
fn collect_prop_slots(all_objects: &HashMap<Obj, &Object>, obj: &Object) -> Vec<(Obj, Symbol)> {
    let mut slots = Vec::new();
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();

    visited.insert(obj.id);
    for name in &obj.propdefs {
        slots.push((obj.id, *name));
    }
    for &p in &obj.parents {
        if visited.insert(p) {
            queue.push_back(p);
        }
    }

    while let Some(ancestor_id) = queue.pop_front() {
        let Some(ancestor) = all_objects.get(&ancestor_id) else {
            continue;
        };
        for name in &ancestor.propdefs {
            slots.push((ancestor.id, *name));
        }
        for &p in &ancestor.parents {
            if visited.insert(p) {
                queue.push_back(p);
            }
        }
    }

    slots
}

fn decode_verb_flags(raw: u16) -> BitEnum<VerbFlag> {
    let mut flags = BitEnum::new();
    if raw & TD_VF_READ != 0 {
        flags.set(VerbFlag::Read);
    }
    if raw & TD_VF_WRITE != 0 {
        flags.set(VerbFlag::Write);
    }
    if raw & TD_VF_EXEC != 0 {
        flags.set(VerbFlag::Exec);
    }
    if raw & TD_VF_DEBUG != 0 {
        flags.set(VerbFlag::Debug);
    }
    flags
}

fn decode_aspec(raw: u16) -> Result<ArgSpec, JsonlError> {
    match raw {
        TD_ASPEC_NONE => Ok(ArgSpec::None),
        TD_ASPEC_ANY => Ok(ArgSpec::Any),
        TD_ASPEC_THIS => Ok(ArgSpec::This),
        other => Err(JsonlError::TextdumpConversion(format!(
            "invalid textdump argspec {other}"
        ))),
    }
}

fn decode_prep(raw: i16) -> Result<PrepSpec, JsonlError> {
    match raw {
        TD_PREP_ANY => Ok(PrepSpec::Any),
        TD_PREP_NONE => Ok(PrepSpec::None),
        other => {
            let prep = Preposition::from_repr(other as u16).ok_or_else(|| {
                JsonlError::TextdumpConversion(format!("invalid textdump preposition {other}"))
            })?;
            Ok(PrepSpec::Other(prep))
        }
    }
}

fn source_from_version(version_string: &str) -> JsonlSource {
    match TextdumpVersion::parse(version_string) {
        Some(TextdumpVersion::LambdaMOO(v)) => JsonlSource {
            server: "lambdamoo".to_string(),
            version: format!("dbv-{}", v as u16),
            dialect: "lambdamoo".to_string(),
        },
        Some(TextdumpVersion::ToastStunt(v)) => JsonlSource {
            server: "toaststunt".to_string(),
            version: format!("dbv-{}", v as u16),
            dialect: "toaststunt".to_string(),
        },
        Some(TextdumpVersion::Moor(ver, _, _)) => JsonlSource {
            server: "moor".to_string(),
            version: ver.to_string(),
            dialect: "moor".to_string(),
        },
        None => JsonlSource {
            server: "unknown".to_string(),
            version: version_string.to_string(),
            dialect: "lambdamoo".to_string(),
        },
    }
}

/// Convert an already-parsed `Textdump` into `moo-jsonl` v3 and write it to `writer`.
pub fn convert_textdump_model_to_writer<W: Write>(
    td: &Textdump,
    writer: W,
) -> Result<JsonlExportStats, JsonlError> {
    let mut all_objects: HashMap<Obj, &Object> =
        HashMap::with_capacity(td.objects.len() + td.anonymous_objects.len());
    for (oid, obj) in &td.objects {
        all_objects.insert(*oid, obj);
    }
    for (oid, obj) in &td.anonymous_objects {
        all_objects.insert(*oid, obj);
    }

    let mut ctx = ConvertContext::new();
    for oid in td.anonymous_objects.keys() {
        ctx.obj_to_ref(*oid);
    }

    let mut stats = JsonlExportStats::default();
    let mut exported_objects = Vec::with_capacity(td.objects.len() + td.anonymous_objects.len());

    let ordered_objects = td.objects.values().chain(td.anonymous_objects.values());
    for obj in ordered_objects {
        if obj.parents.len() > 1 {
            ctx.features.insert(features::MULTIPLE_INHERITANCE);
        }
        let id = ctx.obj_to_ref(obj.id);
        let flags = obj_flags_to_names(BitEnum::<ObjFlag>::from_u8(obj.flags));
        let owner = ctx.obj_to_ref(obj.owner);
        let location = ctx.obj_to_ref(obj.location);
        let parents: Vec<JsonlObjRef> = obj.parents.iter().map(|p| ctx.obj_to_ref(*p)).collect();
        let last_move = ctx.convert_last_move(obj.last_move.as_ref());

        let mut verbs = Vec::with_capacity(obj.verbdefs.len());
        for (verbnum, vd) in obj.verbdefs.iter().enumerate() {
            let vflags = decode_verb_flags(vd.flags);
            let dobj = decode_aspec((vd.flags >> TD_VF_DOBJSHIFT) & TD_VF_OBJMASK)?;
            let iobj = decode_aspec((vd.flags >> TD_VF_IOBJSHIFT) & TD_VF_OBJMASK)?;
            let prep_spec = decode_prep(vd.prep)?;
            if matches!(prep_spec, PrepSpec::Other(Preposition::NamedCalled)) {
                ctx.features.insert(features::NAMED_PREPOSITION);
            }
            let code_lines: Vec<String> = td
                .verbs
                .get(&(obj.id, verbnum))
                .and_then(|v| v.program.as_ref())
                .map(|src| src.lines().map(str::to_string).collect())
                .unwrap_or_default();
            let names: Vec<String> = vd.name.split(' ').map(str::to_string).collect();
            verbs.push(JsonlVerb {
                uuid: None,
                names,
                owner: ctx.obj_to_ref(vd.owner),
                perms: verb_flags_to_perms(vflags),
                args: [dobj.to_string().to_string(), iobj.to_string().to_string()],
                prep: preposition_to_string(&prep_spec).to_string(),
                code: Some(code_lines),
                code_form: Some(JsonlCodeForm::Source),
                native: None,
                metadata: BTreeMap::new(),
            });
        }

        let slots = collect_prop_slots(&all_objects, obj);
        if slots.len() < obj.propvals.len() {
            return Err(JsonlError::TextdumpConversion(format!(
                "object {} has {} propvals but ancestor linearization found only {} propdefs",
                obj.id,
                obj.propvals.len(),
                slots.len()
            )));
        }

        let mut properties = Vec::new();
        let mut overrides = Vec::new();
        for (idx, pval) in obj.propvals.iter().enumerate() {
            let (definer, name) = slots[idx];
            let pflags = BitEnum::<PropFlag>::from_u8(pval.flags);
            if pflags.contains(PropFlag::Clobber) {
                ctx.features.insert(features::CLOBBER);
            }
            let value = if pval.is_clear || pval.value.is_none() {
                None
            } else {
                Some(ctx.var_to_value(&pval.value)?)
            };
            if definer == obj.id {
                properties.push(JsonlProperty {
                    uuid: None,
                    name: name.as_string(),
                    owner: ctx.obj_to_ref(pval.owner),
                    perms: prop_flags_to_perms(pflags),
                    value,
                    metadata: BTreeMap::new(),
                });
            } else {
                // Compare against the definer's canonical permissions to avoid noisy overrides.
                let definer_slot = all_objects.get(&definer).and_then(|d| {
                    d.propdefs
                        .iter()
                        .position(|n| *n == name)
                        .and_then(|pos| d.propvals.get(pos))
                });
                let expected_owner = definer_slot.map(|ds| {
                    let dflags = BitEnum::<PropFlag>::from_u8(ds.flags);
                    if dflags.contains(PropFlag::Chown) {
                        obj.owner
                    } else {
                        ds.owner
                    }
                });
                let expected_flags = definer_slot.map(|ds| ds.flags);
                let owner_differs = expected_owner != Some(pval.owner);
                let flags_differ = expected_flags != Some(pval.flags);

                if value.is_some() || owner_differs || flags_differ {
                    overrides.push(JsonlOverride {
                        definer: ctx.obj_to_ref(definer),
                        name: name.as_string(),
                        owner: owner_differs.then(|| ctx.obj_to_ref(pval.owner)),
                        perms: flags_differ.then(|| prop_flags_to_perms(pflags)),
                        value,
                        metadata: BTreeMap::new(),
                    });
                }
            }
        }

        properties.sort_by(|a, b| a.name.cmp(&b.name));
        overrides.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.definer.cmp(&b.definer)));

        stats.objects += 1;
        if obj.id.is_anonymous() {
            stats.anonymous_objects += 1;
        }
        stats.verbs += verbs.len();
        stats.properties += properties.len();
        stats.overrides += overrides.len();

        exported_objects.push(JsonlObject {
            id,
            name: obj.name.clone(),
            flags,
            owner,
            location,
            parents,
            contents: None,
            children: None,
            last_move,
            metadata: BTreeMap::new(),
            verbs,
            properties,
            overrides,
        });
    }

    let players: Vec<JsonlObjRef> = td.users.iter().map(|u| ctx.obj_to_ref(*u)).collect();
    let header = JsonlHeader {
        format: JSONL_FORMAT_NAME.to_string(),
        version: JSONL_FORMAT_VERSION,
        source: source_from_version(&td.version_string),
        features: ctx.features.into_iter().map(str::to_string).collect(),
        max_object: td.max_object,
        players,
    };

    let mut jsonl_writer = JsonlWriter::new(writer);
    jsonl_writer.write_header(&header)?;
    for obj in &exported_objects {
        jsonl_writer.write_object(obj)?;
    }
    jsonl_writer.finish()?;

    Ok(stats)
}

/// Read a textdump from `reader` and write `moo-jsonl` v3 directly to `writer` without running a
/// database server.
pub fn convert_textdump_reader_to_jsonl<R: Read, W: Write>(
    reader: R,
    writer: W,
) -> Result<JsonlExportStats, JsonlError> {
    let mut tdr = TextdumpReader::new(BufReader::new(reader))
        .map_err(|e| JsonlError::TextdumpConversion(e.to_string()))?;
    let td = tdr
        .read_textdump()
        .map_err(|e| JsonlError::TextdumpConversion(e.to_string()))?;
    convert_textdump_model_to_writer(&td, writer)
}

/// Convert a textdump file to a `moo-jsonl` v3 file atomically via `<out>.in-progress` -> rename.
pub fn convert_textdump_to_jsonl_path(
    textdump_path: &Path,
    out_path: &Path,
    options: &TextdumpToJsonlOptions,
) -> Result<JsonlExportStats, JsonlError> {
    let Some(file_name) = out_path.file_name() else {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "JSONL output path must name a file",
        )));
    };
    if out_path.exists() {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("JSONL output path already exists: {}", out_path.display()),
        )));
    }
    let mut in_progress_name = file_name.to_os_string();
    in_progress_name.push(".in-progress");
    let in_progress_path = out_path.with_file_name(in_progress_name);
    if in_progress_path.exists() {
        return Err(JsonlError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "Incomplete JSONL output path already exists: {}",
                in_progress_path.display()
            ),
        )));
    }

    let use_gzip = options.gzip.unwrap_or_else(|| path_is_gzip(out_path));
    let result = (|| {
        let input = File::open(textdump_path)?;
        let writer = open_jsonl_writer(&in_progress_path, use_gzip)?;
        convert_textdump_reader_to_jsonl(input, writer)
    })();

    match result {
        Ok(stats) => {
            fs::rename(&in_progress_path, out_path)?;
            Ok(stats)
        }
        Err(err) => {
            let _ = fs::remove_file(&in_progress_path);
            Err(err)
        }
    }
}

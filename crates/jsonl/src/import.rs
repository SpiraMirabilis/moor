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
    io::{JsonlReader, open_jsonl_reader},
    model::{
        JsonlHeader, JsonlLambda, JsonlObjRef, JsonlObject, JsonlRecord, JsonlValue, features,
        validate_uuobj_str,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use moor_common::{
    model::{
        ArgSpec, ObjAttrs, ObjFlag, ObjectKind, PrepSpec, PropFlag, VerbArgsSpec, VerbFlag,
        loader::LoaderInterface,
    },
    util::BitEnum,
};
use moor_compiler::{CompileOptions, EMPTY_PROGRAM, Op, compile};
use moor_var::{
    Error, ErrorCode, NOTHING, Obj, Symbol, UuObjid, Var, Variant,
    program::{NativeProgram, ProgramType},
    v_binary, v_bool, v_bool_int, v_error, v_float, v_flyweight, v_int, v_list, v_map, v_none,
    v_nothing, v_obj, v_str, v_sym,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    io::BufRead,
    path::Path,
};
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UnsupportedPolicy {
    #[default]
    Fail,
    Substitute,
}

#[derive(Debug, Clone)]
pub struct JsonlImportOptions {
    pub on_unsupported: UnsupportedPolicy,
    pub continue_on_compile_errors: bool,
    pub allow_native_verbs: bool,
    pub bool_type: bool,
    pub anonymous_objects: bool,
    pub custom_errors: bool,
    pub compile_options: CompileOptions,
}

impl Default for JsonlImportOptions {
    fn default() -> Self {
        Self {
            on_unsupported: UnsupportedPolicy::Fail,
            continue_on_compile_errors: false,
            allow_native_verbs: false,
            bool_type: true,
            anonymous_objects: false,
            custom_errors: false,
            compile_options: CompileOptions::default(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JsonlImportReport {
    pub objects: usize,
    pub anonymous_objects: usize,
    pub verbs: usize,
    pub properties: usize,
    pub overrides: usize,
    pub compile_errors: usize,
    pub substitutions: BTreeMap<String, usize>,
}

impl JsonlImportReport {
    fn record_substitution(&mut self, kind: &str) {
        *self.substitutions.entry(kind.to_string()).or_insert(0) += 1;
    }
}

struct ImportContext<'a> {
    options: &'a JsonlImportOptions,
    verb_compile_options: CompileOptions,
    anon_map: HashMap<u64, Obj>,
    invalid_anon_obj: Option<Obj>,
    report: JsonlImportReport,
}

impl<'a> ImportContext<'a> {
    fn new(options: &'a JsonlImportOptions, header: &JsonlHeader) -> Self {
        let mut verb_compile_options = options.compile_options.clone();
        if !header.source.dialect.eq_ignore_ascii_case("moor") {
            verb_compile_options.legacy_type_constants = true;
            verb_compile_options.call_unsupported_builtins = true;
        }
        Self {
            options,
            verb_compile_options,
            anon_map: HashMap::new(),
            invalid_anon_obj: None,
            report: JsonlImportReport::default(),
        }
    }

    fn check_header_features(&self, header: &JsonlHeader) -> Result<(), JsonlError> {
        if self.options.on_unsupported == UnsupportedPolicy::Substitute {
            return Ok(());
        }
        for feature in &header.features {
            match feature.as_str() {
                features::WAIF => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail: "mooR does not support WAIF values (use on_unsupported=substitute)"
                            .to_string(),
                    });
                }
                features::COLOR => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail:
                            "mooR does not support colour values (use on_unsupported=substitute)"
                                .to_string(),
                    });
                }
                features::MULTIPLE_INHERITANCE => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail:
                            "mooR supports single inheritance only (use on_unsupported=substitute)"
                                .to_string(),
                    });
                }
                features::ANON if !self.options.anonymous_objects => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail: "anonymous_objects feature is disabled".to_string(),
                    });
                }
                features::ANONYMOUS_FLAG => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail:
                            "mooR does not have a per-object 'anonymous' flag (use on_unsupported=substitute)"
                                .to_string(),
                    });
                }
                features::BOOL if !self.options.bool_type => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail: "bool_type feature is disabled".to_string(),
                    });
                }
                features::CUSTOM_ERRORS if !self.options.custom_errors => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail: "custom_errors feature is disabled".to_string(),
                    });
                }
                features::NATIVE_VERBS if !self.options.allow_native_verbs => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: feature.clone(),
                        detail: "native verbs are disallowed in this import context".to_string(),
                    });
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn resolve_obj_ref(&mut self, obj_ref: &JsonlObjRef) -> Result<Obj, JsonlError> {
        match obj_ref {
            JsonlObjRef::Obj(id) => Ok(Obj::mk_id(*id)),
            JsonlObjRef::UuObj(s) => {
                validate_uuobj_str(s).map_err(JsonlError::InvalidObjRef)?;
                let uu = UuObjid::from_uuid_string(s)
                    .map_err(|e| JsonlError::InvalidObjRef(format!("invalid uuobj '{s}': {e}")))?;
                Ok(Obj::mk_uuobjid(uu))
            }
            JsonlObjRef::Anon(local_id) => {
                if !self.options.anonymous_objects {
                    return match self.options.on_unsupported {
                        UnsupportedPolicy::Fail => Err(JsonlError::UnsupportedFeature {
                            feature: features::ANON.to_string(),
                            detail: "anonymous_objects feature is disabled".to_string(),
                        }),
                        UnsupportedPolicy::Substitute => {
                            self.report.record_substitution("anonymous_object_ref");
                            Ok(NOTHING)
                        }
                    };
                }
                match local_id {
                    Some(id) => {
                        let mapped = *self
                            .anon_map
                            .entry(*id)
                            .or_insert_with(Obj::mk_anonymous_generated);
                        Ok(mapped)
                    }
                    None => Ok(*self
                        .invalid_anon_obj
                        .get_or_insert_with(Obj::mk_anonymous_generated)),
                }
            }
        }
    }

    fn value_to_var(&mut self, value: &JsonlValue) -> Result<Var, JsonlError> {
        match value {
            JsonlValue::Int(i) => Ok(v_int(*i)),
            JsonlValue::Str(s) => Ok(v_str(s)),
            JsonlValue::Bool(b) => {
                if self.options.bool_type {
                    Ok(v_bool(*b))
                } else {
                    match self.options.on_unsupported {
                        UnsupportedPolicy::Fail => Err(JsonlError::UnsupportedFeature {
                            feature: features::BOOL.to_string(),
                            detail: "bool_type feature is disabled".to_string(),
                        }),
                        UnsupportedPolicy::Substitute => {
                            self.report.record_substitution("bool_to_int");
                            Ok(v_bool_int(*b))
                        }
                    }
                }
            }
            JsonlValue::List(items) => {
                let mut vars = Vec::with_capacity(items.len());
                for item in items {
                    vars.push(self.value_to_var(item)?);
                }
                Ok(v_list(&vars))
            }
            JsonlValue::Obj(obj_ref) => Ok(v_obj(self.resolve_obj_ref(obj_ref)?)),
            JsonlValue::Float(f) => {
                if !f.is_finite() {
                    return Err(JsonlError::NonFiniteFloat);
                }
                Ok(v_float(*f))
            }
            JsonlValue::Err(err) => {
                let code = match parse_builtin_error_code(&err.name) {
                    Some(builtin) => builtin,
                    None => {
                        if self.options.custom_errors {
                            ErrorCode::ErrCustom(Symbol::mk(&err.name))
                        } else {
                            match self.options.on_unsupported {
                                UnsupportedPolicy::Fail => {
                                    return Err(JsonlError::UnsupportedFeature {
                                        feature: features::CUSTOM_ERRORS.to_string(),
                                        detail: format!(
                                            "custom error '{}' requires custom_errors feature",
                                            err.name
                                        ),
                                    });
                                }
                                UnsupportedPolicy::Substitute => {
                                    self.report.record_substitution("custom_error");
                                    let msg = match &err.msg {
                                        Some(m) => Some(format!("{}: {m}", err.name)),
                                        None => Some(err.name.clone()),
                                    };
                                    let val = match &err.value {
                                        Some(v) => Some(self.value_to_var(v)?),
                                        None => None,
                                    };
                                    return Ok(v_error(Error::new(ErrorCode::E_NONE, msg, val)));
                                }
                            }
                        }
                    }
                };
                let val = match &err.value {
                    Some(v) => Some(self.value_to_var(v)?),
                    None => None,
                };
                Ok(v_error(Error::new(code, err.msg.clone(), val)))
            }
            JsonlValue::Map(entries) => {
                let mut pairs = Vec::with_capacity(entries.len());
                let mut seen_keys: BTreeSet<Var> = BTreeSet::new();
                for (k, v) in entries {
                    let key_var = self.value_to_var(k)?;
                    validate_map_key(&key_var)?;
                    let val_var = self.value_to_var(v)?;
                    if !seen_keys.insert(key_var.clone()) {
                        match self.options.on_unsupported {
                            UnsupportedPolicy::Fail => {
                                return Err(JsonlError::InvalidValue(format!(
                                    "duplicate or colliding map key: {key_var:?}"
                                )));
                            }
                            UnsupportedPolicy::Substitute => {
                                self.report.record_substitution("map_key_collision");
                            }
                        }
                    }
                    pairs.push((key_var, val_var));
                }
                Ok(v_map(&pairs))
            }
            JsonlValue::Bytes(b64) => {
                let decoded = BASE64_STANDARD
                    .decode(b64)
                    .map_err(|e| JsonlError::InvalidValue(format!("invalid base64 bytes: {e}")))?;
                Ok(v_binary(decoded))
            }
            JsonlValue::Sym(sym) => Ok(v_sym(Symbol::mk(sym))),
            JsonlValue::Flyweight(fw) => {
                let delegate = self.resolve_obj_ref(&fw.delegate)?;
                let mut slots = Vec::with_capacity(fw.slots.len());
                for (k, v) in &fw.slots {
                    if k.eq_ignore_ascii_case("delegate") || k.eq_ignore_ascii_case("slots") {
                        return Err(JsonlError::InvalidValue(format!(
                            "flyweight slot name '{k}' is reserved"
                        )));
                    }
                    slots.push((Symbol::mk(k), self.value_to_var(v)?));
                }
                let mut contents = Vec::with_capacity(fw.contents.len());
                for item in &fw.contents {
                    contents.push(self.value_to_var(item)?);
                }
                Ok(v_flyweight(
                    delegate,
                    &slots,
                    moor_var::List::from_iter(contents),
                ))
            }
            JsonlValue::Lambda(lambda) => self.compile_lambda(lambda),
            JsonlValue::Waif(_) => match self.options.on_unsupported {
                UnsupportedPolicy::Fail => Err(JsonlError::UnsupportedFeature {
                    feature: features::WAIF.to_string(),
                    detail: "mooR does not support WAIF values".to_string(),
                }),
                UnsupportedPolicy::Substitute => {
                    self.report.record_substitution("waif");
                    Ok(v_nothing())
                }
            },
            JsonlValue::Color(color) => match self.options.on_unsupported {
                UnsupportedPolicy::Fail => Err(JsonlError::UnsupportedFeature {
                    feature: features::COLOR.to_string(),
                    detail: "mooR does not support colour values".to_string(),
                }),
                UnsupportedPolicy::Substitute => {
                    self.report.record_substitution("color");
                    Ok(v_str(color))
                }
            },
            JsonlValue::None => Ok(v_none()),
            JsonlValue::UnknownTag { tag, .. } => match self.options.on_unsupported {
                UnsupportedPolicy::Fail => Err(JsonlError::UnsupportedFeature {
                    feature: tag.clone(),
                    detail: format!("unknown JSONL value tag '{tag}'"),
                }),
                UnsupportedPolicy::Substitute => {
                    self.report
                        .record_substitution(&format!("unknown_tag:{tag}"));
                    Ok(v_nothing())
                }
            },
        }
    }

    fn compile_lambda(&mut self, lambda: &JsonlLambda) -> Result<Var, JsonlError> {
        let source = format!("return {};", lambda.source);
        let program = compile(&source, self.verb_compile_options.clone())
            .map_err(|e| JsonlError::LambdaCompileError(format!("{e}")))?;

        let Some((scatter_offset, program_offset, compiled_self_var)) =
            program.main_vector().iter().find_map(|op| match op {
                Op::MakeLambda {
                    scatter_offset,
                    program_offset,
                    self_var,
                    ..
                } => Some((*scatter_offset, *program_offset, *self_var)),
                _ => None,
            })
        else {
            return Err(JsonlError::LambdaCompileError(
                "compiled lambda source did not produce Op::MakeLambda".to_string(),
            ));
        };

        let params = program.scatter_table(scatter_offset).clone();
        let body = program.lambda_program(program_offset).clone();
        let names = body.var_names();

        let mut captured_env: Vec<Vec<Var>> = Vec::new();
        for (source_depth, frame) in lambda.captured.iter().enumerate() {
            for (var_name, json_val) in frame {
                let symbol = Symbol::mk(var_name);
                let val = self.value_to_var(json_val)?;
                let mut candidates: Vec<_> = names
                    .names()
                    .iter()
                    .copied()
                    .filter(|name| names.ident_for_name(name) == Some(symbol))
                    .collect();
                candidates.sort_unstable();

                let name = candidates
                    .iter()
                    .find(|name| name.1 as usize == source_depth)
                    .copied()
                    .or_else(|| (candidates.len() == 1).then_some(candidates[0]))
                    .ok_or_else(|| {
                        JsonlError::LambdaCompileError(format!(
                            "captured variable '{var_name}' does not match one variable in lambda body"
                        ))
                    })?;

                let scope_depth = name.1 as usize;
                let var_offset = name.0 as usize;
                if captured_env.len() <= scope_depth {
                    captured_env.resize_with(scope_depth + 1, Vec::new);
                }
                let target_frame = &mut captured_env[scope_depth];
                if target_frame.len() <= var_offset {
                    target_frame.resize(var_offset + 1, v_none());
                }
                target_frame[var_offset] = val;
            }
        }

        let self_var = match &lambda.self_var {
            Some(self_name) => {
                let sym = Symbol::mk(self_name);
                let mut candidates: Vec<_> = names
                    .names()
                    .iter()
                    .copied()
                    .filter(|name| names.ident_for_name(name) == Some(sym))
                    .collect();
                candidates.sort_unstable();
                let resolved = candidates
                    .iter()
                    .find(|name| name.1 == 0)
                    .copied()
                    .or_else(|| candidates.first().copied())
                    .ok_or_else(|| {
                        JsonlError::LambdaCompileError(format!(
                            "lambda self_var '{self_name}' not found in lambda body"
                        ))
                    })?;
                Some(resolved)
            }
            None => compiled_self_var,
        };

        Ok(Var::mk_lambda(params, body, captured_env, self_var))
    }
}

fn validate_map_key(key: &Var) -> Result<(), JsonlError> {
    match key.variant() {
        Variant::List(_) | Variant::Map(_) | Variant::None => Err(JsonlError::InvalidValue(
            format!("invalid MOO map key type: {:?}", key.type_code()),
        )),
        _ => Ok(()),
    }
}

/// Match the 19 built-in MOO error names case-insensitively without uppercasing custom errors.
fn parse_builtin_error_code(name: &str) -> Option<ErrorCode> {
    match name.to_ascii_uppercase().as_str() {
        "E_NONE" => Some(ErrorCode::E_NONE),
        "E_TYPE" => Some(ErrorCode::E_TYPE),
        "E_DIV" => Some(ErrorCode::E_DIV),
        "E_PERM" => Some(ErrorCode::E_PERM),
        "E_PROPNF" => Some(ErrorCode::E_PROPNF),
        "E_VERBNF" => Some(ErrorCode::E_VERBNF),
        "E_VARNF" => Some(ErrorCode::E_VARNF),
        "E_INVIND" => Some(ErrorCode::E_INVIND),
        "E_RECMOVE" => Some(ErrorCode::E_RECMOVE),
        "E_MAXREC" => Some(ErrorCode::E_MAXREC),
        "E_RANGE" => Some(ErrorCode::E_RANGE),
        "E_ARGS" => Some(ErrorCode::E_ARGS),
        "E_NACC" => Some(ErrorCode::E_NACC),
        "E_INVARG" => Some(ErrorCode::E_INVARG),
        "E_QUOTA" => Some(ErrorCode::E_QUOTA),
        "E_FLOAT" => Some(ErrorCode::E_FLOAT),
        "E_FILE" => Some(ErrorCode::E_FILE),
        "E_EXEC" => Some(ErrorCode::E_EXEC),
        "E_INTRPT" => Some(ErrorCode::E_INTRPT),
        _ => None,
    }
}

fn parse_obj_flags(
    names: &[String],
    policy: UnsupportedPolicy,
    report: &mut JsonlImportReport,
) -> Result<BitEnum<ObjFlag>, JsonlError> {
    let mut flags = BitEnum::new();
    for name in names {
        match name.as_str() {
            "player" => flags.set(ObjFlag::User),
            "programmer" => flags.set(ObjFlag::Programmer),
            "wizard" => flags.set(ObjFlag::Wizard),
            "read" => flags.set(ObjFlag::Read),
            "write" => flags.set(ObjFlag::Write),
            "fertile" => flags.set(ObjFlag::Fertile),
            "anonymous" => match policy {
                UnsupportedPolicy::Fail => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: "anonymous_flag".to_string(),
                        detail: "mooR does not have a per-object 'anonymous' flag".to_string(),
                    });
                }
                UnsupportedPolicy::Substitute => {
                    report.record_substitution("object_flag:anonymous");
                }
            },
            other => {
                return Err(JsonlError::InvalidPerms(
                    other.to_string(),
                    "unknown object flag".to_string(),
                ));
            }
        }
    }
    Ok(flags)
}

fn parse_verb_perms(perms: &str) -> Result<BitEnum<VerbFlag>, JsonlError> {
    let mut flags = BitEnum::new();
    for ch in perms.chars() {
        match ch {
            'r' => flags.set(VerbFlag::Read),
            'w' => flags.set(VerbFlag::Write),
            'x' => flags.set(VerbFlag::Exec),
            'd' => flags.set(VerbFlag::Debug),
            other => {
                return Err(JsonlError::InvalidPerms(
                    perms.to_string(),
                    format!("unknown verb flag '{other}'"),
                ));
            }
        }
    }
    Ok(flags)
}

fn parse_prop_perms(perms: &str) -> Result<BitEnum<PropFlag>, JsonlError> {
    let mut flags = BitEnum::new();
    for ch in perms.chars() {
        match ch {
            'r' => flags.set(PropFlag::Read),
            'w' => flags.set(PropFlag::Write),
            'c' => flags.set(PropFlag::Chown),
            'o' => flags.set(PropFlag::Clobber),
            other => {
                return Err(JsonlError::InvalidPerms(
                    perms.to_string(),
                    format!("unknown property flag '{other}'"),
                ));
            }
        }
    }
    Ok(flags)
}

fn parse_verb_args(args: &[String; 2], prep: &str) -> Result<VerbArgsSpec, JsonlError> {
    let dobj = ArgSpec::from_string(&args[0])
        .ok_or_else(|| JsonlError::InvalidArgs(format!("unknown dobj argspec '{}'", args[0])))?;
    let iobj = ArgSpec::from_string(&args[1])
        .ok_or_else(|| JsonlError::InvalidArgs(format!("unknown iobj argspec '{}'", args[1])))?;
    let prep = PrepSpec::parse(prep).ok_or_else(|| JsonlError::InvalidPrep(prep.to_string()))?;
    Ok(VerbArgsSpec { dobj, prep, iobj })
}

fn parse_optional_uuid(raw: Option<&str>) -> Result<Option<Uuid>, JsonlError> {
    match raw {
        Some(s) => Uuid::parse_str(s)
            .map(Some)
            .map_err(|e| JsonlError::InvalidUuid(s.to_string(), e.to_string())),
        None => Ok(None),
    }
}

fn is_ancestor(parent_map: &HashMap<Obj, Obj>, obj: Obj, candidate: Obj) -> bool {
    let mut cur = parent_map.get(&obj).copied().unwrap_or(NOTHING);
    let mut visited = HashSet::new();
    while cur != NOTHING && visited.insert(cur) {
        if cur == candidate {
            return true;
        }
        cur = parent_map.get(&cur).copied().unwrap_or(NOTHING);
    }
    false
}

/// Import a `moo-jsonl` v3 stream into `loader`.
pub fn import_jsonl_reader<R: BufRead>(
    loader: &mut dyn LoaderInterface,
    reader: R,
    options: &JsonlImportOptions,
) -> Result<JsonlImportReport, JsonlError> {
    let mut stream = JsonlReader::new(reader)?;
    let header = stream.header().clone();
    let mut ctx = ImportContext::new(options, &header);
    ctx.check_header_features(&header)?;

    let mut objects = Vec::new();
    let mut seen_ids = HashSet::new();
    while let Some(record) = stream.next_record()? {
        match record {
            JsonlRecord::Object(obj) => {
                if !seen_ids.insert(obj.id.clone()) {
                    return Err(JsonlError::DuplicateObject(obj.id.to_string()));
                }
                objects.push(*obj);
            }
            JsonlRecord::Runtime(rt) => {
                if !rt.server.eq_ignore_ascii_case("moor") {
                    info!(
                        server = %rt.server,
                        version = %rt.version,
                        "Ignoring opaque runtime record from another server"
                    );
                }
            }
            JsonlRecord::End(_) => break,
            JsonlRecord::Unknown { tag, .. } => match options.on_unsupported {
                UnsupportedPolicy::Fail => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: tag.clone(),
                        detail: format!("unknown JSONL record type '{tag}'"),
                    });
                }
                UnsupportedPolicy::Substitute => {
                    ctx.report
                        .record_substitution(&format!("unknown_record:{tag}"));
                }
            },
            JsonlRecord::Header(_) => unreachable!("JsonlReader rejects duplicate headers"),
        }
    }

    // Validate that header.players matches the set of objects carrying the "player" flag.
    let mut header_players = HashSet::with_capacity(header.players.len());
    for player in &header.players {
        if !header_players.insert(player.clone()) {
            match options.on_unsupported {
                UnsupportedPolicy::Fail => {
                    return Err(JsonlError::PlayerMismatch(format!(
                        "duplicate player entry {player} in header.players"
                    )));
                }
                UnsupportedPolicy::Substitute => {
                    warn!(%player, "Ignoring duplicate entry in header.players");
                    ctx.report.record_substitution("player_list_repair");
                }
            }
        }
    }
    let mut flagged_players = HashSet::new();
    for obj in &objects {
        if obj.flags.iter().any(|flag| flag == "player") {
            flagged_players.insert(obj.id.clone());
        }
    }
    if header_players != flagged_players {
        match options.on_unsupported {
            UnsupportedPolicy::Fail => {
                let mut missing_flag: Vec<String> = header_players
                    .difference(&flagged_players)
                    .map(ToString::to_string)
                    .collect();
                missing_flag.sort();
                let mut missing_header: Vec<String> = flagged_players
                    .difference(&header_players)
                    .map(ToString::to_string)
                    .collect();
                missing_header.sort();
                return Err(JsonlError::PlayerMismatch(format!(
                    "in header.players without player flag: {missing_flag:?}; with player flag not in header.players: {missing_header:?}"
                )));
            }
            UnsupportedPolicy::Substitute => {
                for player in &header_players {
                    if !seen_ids.contains(player) {
                        warn!(%player, "Dropping nonexistent object from header.players");
                        ctx.report.record_substitution("player_list_repair");
                    } else if !flagged_players.contains(player) {
                        if let Some(obj) = objects.iter_mut().find(|o| &o.id == player) {
                            obj.flags.push("player".to_string());
                        }
                        warn!(%player, "Adding missing 'player' flag from header.players");
                        ctx.report.record_substitution("player_list_repair");
                    }
                }
                for flagged in flagged_players.difference(&header_players) {
                    warn!(%flagged, "Keeping 'player' flag on object missing from header.players");
                    ctx.report.record_substitution("player_list_repair");
                }
            }
        }
    }

    // Pass 1a: Create objects (owners and hierarchy follow once all objects exist).
    let mut resolved_objects: Vec<(Obj, JsonlObject, bool)> = Vec::with_capacity(objects.len());
    for obj in objects {
        if matches!(obj.id, JsonlObjRef::Anon(None)) {
            return Err(JsonlError::InvalidObjRef(
                "object record id cannot be invalid anonymous reference {\"anon\": null}"
                    .to_string(),
            ));
        }
        if matches!(obj.id, JsonlObjRef::Anon(Some(_))) && !options.anonymous_objects {
            match options.on_unsupported {
                UnsupportedPolicy::Fail => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: features::ANON.to_string(),
                        detail: "anonymous_objects feature is disabled".to_string(),
                    });
                }
                UnsupportedPolicy::Substitute => {
                    ctx.report.record_substitution("anonymous_object_record");
                    continue;
                }
            }
        }
        let oid = ctx.resolve_obj_ref(&obj.id)?;
        let flags = parse_obj_flags(&obj.flags, options.on_unsupported, &mut ctx.report)?;
        let had_extra_parents = obj.parents.len() > 1;
        if had_extra_parents {
            match options.on_unsupported {
                UnsupportedPolicy::Fail => {
                    return Err(JsonlError::UnsupportedFeature {
                        feature: features::MULTIPLE_INHERITANCE.to_string(),
                        detail: format!(
                            "object {} has {} parents; mooR supports single inheritance only",
                            obj.id,
                            obj.parents.len()
                        ),
                    });
                }
                UnsupportedPolicy::Substitute => {
                    for _ in 1..obj.parents.len() {
                        ctx.report.record_substitution("extra_parent");
                    }
                }
            }
        }
        let attrs = ObjAttrs::new(NOTHING, NOTHING, NOTHING, flags, &obj.name);
        loader.create_object(ObjectKind::Objid(oid), &attrs)?;
        ctx.report.objects += 1;
        if oid.is_anonymous() {
            ctx.report.anonymous_objects += 1;
        }
        resolved_objects.push((oid, obj, had_extra_parents));
    }

    // Pass 1b: Set owners (before properties!), parents, locations, last_move, object metadata.
    let mut parent_map: HashMap<Obj, Obj> = HashMap::with_capacity(resolved_objects.len());
    for (oid, obj, _) in &resolved_objects {
        let owner = ctx.resolve_obj_ref(&obj.owner)?;
        loader.set_object_owner(oid, &owner)?;

        let parent = match obj.parents.first() {
            Some(p) => ctx.resolve_obj_ref(p)?,
            None => NOTHING,
        };
        parent_map.insert(*oid, parent);
        loader.set_object_parent(oid, &parent, false)?;

        let location = ctx.resolve_obj_ref(&obj.location)?;
        loader.set_object_location(oid, &location)?;

        if let Some(lm) = &obj.last_move {
            let source = ctx.resolve_obj_ref(&lm.source)?;
            loader.set_last_move_at(oid, &source, lm.time)?;
        }

        for (k, v) in &obj.metadata {
            let val = ctx.value_to_var(v)?;
            loader.set_object_metadata(oid, Symbol::mk(k), val)?;
        }
    }

    if header.max_object >= 0 {
        loader.set_max_object(header.max_object)?;
    }

    // Pass 2a: Define all properties and their metadata.
    for (oid, obj, _) in &resolved_objects {
        for prop in &obj.properties {
            let uuid = parse_optional_uuid(prop.uuid.as_deref())?;
            let owner = ctx.resolve_obj_ref(&prop.owner)?;
            let flags = parse_prop_perms(&prop.perms)?;
            let value = match &prop.value {
                Some(JsonlValue::None) => {
                    return Err(JsonlError::TopLevelNoneProperty {
                        object: obj.id.to_string(),
                        property: prop.name.clone(),
                    });
                }
                Some(v) => Some(ctx.value_to_var(v)?),
                None => None,
            };
            let prop_sym = Symbol::mk(&prop.name);
            loader.define_property_with_uuid(oid, oid, uuid, prop_sym, &owner, flags, value)?;
            for (k, v) in &prop.metadata {
                let val = ctx.value_to_var(v)?;
                loader.set_property_metadata(oid, prop_sym, Symbol::mk(k), val)?;
            }
            ctx.report.properties += 1;
        }
    }

    // Pass 2b: Apply inherited property overrides and their metadata.
    for (oid, obj, had_extra_parents) in &resolved_objects {
        for ov in &obj.overrides {
            let definer = ctx.resolve_obj_ref(&ov.definer)?;
            if !is_ancestor(&parent_map, *oid, definer) {
                if options.on_unsupported == UnsupportedPolicy::Substitute
                    && (*had_extra_parents
                        || header
                            .features
                            .iter()
                            .any(|f| f == features::MULTIPLE_INHERITANCE))
                {
                    ctx.report.record_substitution("unreachable_override");
                    continue;
                }
                return Err(JsonlError::InvalidValue(format!(
                    "override '{}.{}' references unreachable definer {}",
                    obj.id, ov.name, ov.definer
                )));
            }
            let owner = match &ov.owner {
                Some(o) => Some(ctx.resolve_obj_ref(o)?),
                None => None,
            };
            let flags = match &ov.perms {
                Some(p) => Some(parse_prop_perms(p)?),
                None => None,
            };
            let value = match &ov.value {
                Some(JsonlValue::None) => {
                    return Err(JsonlError::TopLevelNoneProperty {
                        object: obj.id.to_string(),
                        property: ov.name.clone(),
                    });
                }
                Some(v) => Some(ctx.value_to_var(v)?),
                None => None,
            };
            let prop_sym = Symbol::mk(&ov.name);
            if owner.is_some() || flags.is_some() || value.is_some() {
                loader.set_property(oid, prop_sym, owner, flags, value)?;
            }
            for (k, v) in &ov.metadata {
                let val = ctx.value_to_var(v)?;
                loader.set_property_metadata(oid, prop_sym, Symbol::mk(k), val)?;
            }
            ctx.report.overrides += 1;
        }
    }

    // Pass 2c: Compile and add verbs and their metadata (preserving verb order and UUIDs).
    for (oid, obj, _) in &resolved_objects {
        for verb in &obj.verbs {
            let uuid = parse_optional_uuid(verb.uuid.as_deref())?;
            let owner = ctx.resolve_obj_ref(&verb.owner)?;
            let flags = parse_verb_perms(&verb.perms)?;
            let args = parse_verb_args(&verb.args, &verb.prep)?;
            let names: Vec<Symbol> = verb.names.iter().map(|n| Symbol::mk(n)).collect();
            let verb_label = verb.names.first().cloned().unwrap_or_default();

            let program = match (&verb.native, &verb.code) {
                (Some(native), None) => {
                    if options.allow_native_verbs {
                        ProgramType::Native(NativeProgram {
                            library: Symbol::mk(&native.library),
                            function: Symbol::mk(&native.function),
                        })
                    } else {
                        match options.on_unsupported {
                            UnsupportedPolicy::Fail => {
                                return Err(JsonlError::UnsupportedFeature {
                                    feature: features::NATIVE_VERBS.to_string(),
                                    detail: format!(
                                        "native verb '{}:{}' is disallowed in this import context",
                                        obj.id, verb_label
                                    ),
                                });
                            }
                            UnsupportedPolicy::Substitute => {
                                ctx.report.record_substitution("native_verb");
                                ProgramType::MooR(EMPTY_PROGRAM.clone())
                            }
                        }
                    }
                }
                (Some(_), Some(_)) => {
                    return Err(JsonlError::InvalidValue(format!(
                        "verb '{}:{}' cannot specify both 'code' and 'native'",
                        obj.id, verb_label
                    )));
                }
                (None, Some(lines)) => {
                    let source = lines.join("\n");
                    match compile(&source, ctx.verb_compile_options.clone()) {
                        Ok(prog) => ProgramType::MooR(prog),
                        Err(error) => {
                            if options.continue_on_compile_errors {
                                warn!(
                                    object = %obj.id,
                                    verb = %verb_label,
                                    %error,
                                    "Continuing JSONL import with empty program after verb compile error"
                                );
                                ctx.report.compile_errors += 1;
                                ProgramType::MooR(EMPTY_PROGRAM.clone())
                            } else {
                                return Err(JsonlError::VerbCompileError {
                                    object: obj.id.to_string(),
                                    verb: verb_label,
                                    error: Box::new(error),
                                });
                            }
                        }
                    }
                }
                (None, None) => ProgramType::MooR(EMPTY_PROGRAM.clone()),
            };

            let assigned_uuid =
                loader.add_verb_with_uuid(oid, uuid, &names, &owner, flags, args, program)?;
            for (k, v) in &verb.metadata {
                let val = ctx.value_to_var(v)?;
                loader.set_verb_metadata(oid, assigned_uuid, Symbol::mk(k), val)?;
            }
            ctx.report.verbs += 1;
        }
    }

    if !ctx.report.substitutions.is_empty() {
        info!(
            substitutions = ?ctx.report.substitutions,
            "JSONL import completed with substitutions"
        );
    }

    Ok(ctx.report)
}

/// Import a `moo-jsonl` v3 file (plain or gzip-compressed) into `loader`.
pub fn import_jsonl_path(
    loader: &mut dyn LoaderInterface,
    path: &Path,
    options: &JsonlImportOptions,
) -> Result<JsonlImportReport, JsonlError> {
    let reader = open_jsonl_reader(path)?;
    import_jsonl_reader(loader, reader, options)
}

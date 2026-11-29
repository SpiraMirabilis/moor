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

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, Visitor},
    ser::SerializeMap,
};
use std::{collections::BTreeMap, fmt};

pub const JSONL_FORMAT_NAME: &str = "moo-jsonl";
pub const JSONL_FORMAT_VERSION: u32 = 3;

/// Feature names declared in the `header.features` array.
pub mod features {
    pub const BOOL: &str = "bool";
    pub const FLOAT: &str = "float";
    pub const MAP: &str = "map";
    pub const BYTES: &str = "bytes";
    pub const SYMBOL: &str = "symbol";
    pub const FLYWEIGHT: &str = "flyweight";
    pub const LAMBDA: &str = "lambda";
    pub const UUOBJID: &str = "uuobjid";
    pub const ANON: &str = "anon";
    pub const ANONYMOUS_FLAG: &str = "anonymous_flag";
    pub const CUSTOM_ERRORS: &str = "custom_errors";
    pub const ERROR_PAYLOADS: &str = "error_payloads";
    pub const NATIVE_VERBS: &str = "native_verbs";
    pub const CLOBBER: &str = "clobber";
    pub const NAMED_PREPOSITION: &str = "named_preposition";
    pub const MULTIPLE_INHERITANCE: &str = "multiple_inheritance";
    pub const WAIF: &str = "waif";
    pub const COLOR: &str = "color";
}

/// Metadata map on objects, verbs, properties, and overrides.
pub type JsonlMetadata = BTreeMap<String, JsonlValue>;

/// A single line record in a `moo-jsonl` v3 stream.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonlRecord {
    Header(JsonlHeader),
    Object(Box<JsonlObject>),
    Runtime(JsonlRuntime),
    End(JsonlEnd),
    Unknown { tag: String, raw: serde_json::Value },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlSource {
    pub server: String,
    pub version: String,
    pub dialect: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlHeader {
    pub format: String,
    pub version: u32,
    pub source: JsonlSource,
    #[serde(default)]
    pub features: Vec<String>,
    pub max_object: i32,
    #[serde(default)]
    pub players: Vec<JsonlObjRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum JsonlObjRef {
    Obj(i32),
    UuObj(String),
    /// Anonymous object reference: `Some(id)` for a live dump-local anonymous object (`{"anon": N}`),
    /// or `None` for an invalid/recycled anonymous object (`{"anon": null}`).
    Anon(Option<u64>),
}

impl fmt::Display for JsonlObjRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonlObjRef::Obj(id) => write!(f, "#{id}"),
            JsonlObjRef::UuObj(u) => write!(f, "#{u}"),
            JsonlObjRef::Anon(Some(n)) => write!(f, "anon:{n}"),
            JsonlObjRef::Anon(None) => write!(f, "anon:null"),
        }
    }
}

/// Validate that a `uuobj` string is `XXXXXX-XXXXXXXXXX` with a 22-bit first group (`<= 0x3F_FFFF`).
pub fn validate_uuobj_str(s: &str) -> Result<(u32, u64), String> {
    let Some((first, second)) = s.split_once('-') else {
        return Err(format!("uuobj '{s}' must have format XXXXXX-XXXXXXXXXX"));
    };
    if first.len() != 6 || second.len() != 10 {
        return Err(format!(
            "uuobj '{s}' must have 6 hex digits, '-', and 10 hex digits"
        ));
    }
    if !first.bytes().all(|b| b.is_ascii_hexdigit())
        || !second.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(format!("uuobj '{s}' contains non-hex characters"));
    }
    let first_group = u32::from_str_radix(first, 16)
        .map_err(|e| format!("invalid uuobj first group '{first}': {e}"))?;
    if first_group > 0x3F_FFFF {
        return Err(format!(
            "uuobj '{s}' first group 0x{first_group:06X} exceeds 22-bit limit 0x3FFFFF"
        ));
    }
    let epoch_ms = u64::from_str_radix(second, 16)
        .map_err(|e| format!("invalid uuobj timestamp '{second}': {e}"))?;
    if epoch_ms > 0xFF_FFFF_FFFF {
        return Err(format!(
            "uuobj '{s}' second group 0x{epoch_ms:010X} exceeds 40-bit limit"
        ));
    }
    Ok((first_group, epoch_ms))
}

impl Serialize for JsonlObjRef {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            JsonlObjRef::Obj(id) => map.serialize_entry("obj", id)?,
            JsonlObjRef::UuObj(u) => map.serialize_entry("uuobj", u)?,
            JsonlObjRef::Anon(n) => map.serialize_entry("anon", n)?,
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for JsonlObjRef {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ObjRefVisitor;

        impl<'de> Visitor<'de> for ObjRefVisitor {
            type Value = JsonlObjRef;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter
                    .write_str("a single-key object {\"obj\": N}, {\"uuobj\": S}, or {\"anon\": N}")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let Some(key) = map.next_key::<String>()? else {
                    return Err(de::Error::custom("empty object reference"));
                };
                let result = match key.as_str() {
                    "obj" => {
                        let raw: i64 = map.next_value()?;
                        let id = i32::try_from(raw).map_err(|_| {
                            de::Error::custom(format!("object ID {raw} out of i32 range"))
                        })?;
                        JsonlObjRef::Obj(id)
                    }
                    "uuobj" => {
                        let s: String = map.next_value()?;
                        validate_uuobj_str(&s).map_err(de::Error::custom)?;
                        JsonlObjRef::UuObj(s)
                    }
                    "anon" => {
                        let n: Option<u64> = map.next_value()?;
                        JsonlObjRef::Anon(n)
                    }
                    other => {
                        return Err(de::Error::custom(format!(
                            "unknown object reference tag '{other}'"
                        )));
                    }
                };
                if let Some(extra) = map.next_key::<String>()? {
                    return Err(de::Error::custom(format!(
                        "unexpected extra key '{extra}' in object reference"
                    )));
                }
                Ok(result)
            }
        }

        deserializer.deserialize_map(ObjRefVisitor)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlLastMove {
    pub source: JsonlObjRef,
    pub time: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JsonlCodeForm {
    Source,
    Listing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonlNativeVerb {
    pub library: String,
    pub function: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlVerb {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
    pub names: Vec<String>,
    pub owner: JsonlObjRef,
    pub perms: String,
    pub args: [String; 2],
    pub prep: String,
    #[serde(default)]
    pub code: Option<Vec<String>>,
    #[serde(default)]
    pub code_form: Option<JsonlCodeForm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<JsonlNativeVerb>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: JsonlMetadata,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlProperty {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
    pub name: String,
    pub owner: JsonlObjRef,
    pub perms: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<JsonlValue>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: JsonlMetadata,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlOverride {
    pub definer: JsonlObjRef,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<JsonlObjRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perms: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<JsonlValue>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: JsonlMetadata,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlObject {
    pub id: JsonlObjRef,
    pub name: String,
    #[serde(default)]
    pub flags: Vec<String>,
    pub owner: JsonlObjRef,
    pub location: JsonlObjRef,
    #[serde(default)]
    pub parents: Vec<JsonlObjRef>,
    /// Optional ordering hint for `object.contents`; readers may use or ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contents: Option<Vec<JsonlObjRef>>,
    /// Optional ordering hint for `children(object)`; readers may use or ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<JsonlObjRef>>,
    #[serde(default)]
    pub last_move: Option<JsonlLastMove>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: JsonlMetadata,
    #[serde(default)]
    pub verbs: Vec<JsonlVerb>,
    #[serde(default)]
    pub properties: Vec<JsonlProperty>,
    #[serde(default)]
    pub overrides: Vec<JsonlOverride>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlRuntime {
    pub server: String,
    pub version: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonlEnd {
    pub objects: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JsonlErrorValue {
    pub name: String,
    pub msg: Option<String>,
    pub value: Option<Box<JsonlValue>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlFlyweight {
    pub delegate: JsonlObjRef,
    #[serde(default)]
    pub slots: Vec<(String, JsonlValue)>,
    #[serde(default)]
    pub contents: Vec<JsonlValue>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonlLambda {
    pub source: String,
    #[serde(default)]
    pub captured: Vec<Vec<(String, JsonlValue)>>,
    #[serde(default)]
    pub self_var: Option<String>,
}

/// ToastStunt WAIF value: either a first-occurrence definition (with dump-local `id` and
/// name-keyed non-clear local properties) or a shared back-reference (`{"ref": id}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonlWaif {
    Ref {
        #[serde(rename = "ref")]
        ref_id: u64,
    },
    Def {
        id: u64,
        class: JsonlObjRef,
        owner: JsonlObjRef,
        #[serde(default)]
        props: BTreeMap<String, JsonlValue>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum JsonlValue {
    Int(i64),
    Str(String),
    Bool(bool),
    List(Vec<JsonlValue>),
    Obj(JsonlObjRef),
    Float(f64),
    Err(JsonlErrorValue),
    Map(Vec<(JsonlValue, JsonlValue)>),
    Bytes(String),
    Sym(String),
    Flyweight(Box<JsonlFlyweight>),
    Lambda(Box<JsonlLambda>),
    Waif(Box<JsonlWaif>),
    Color(String),
    None,
    UnknownTag { tag: String, raw: serde_json::Value },
}

#[derive(Serialize, Deserialize)]
struct JsonlErrorObjectHelper {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    msg: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value: Option<Box<JsonlValue>>,
}

impl Serialize for JsonlErrorValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if self.msg.is_none() && self.value.is_none() {
            serializer.serialize_str(&self.name)
        } else {
            let helper = JsonlErrorObjectHelper {
                name: self.name.clone(),
                msg: self.msg.clone(),
                value: self.value.clone(),
            };
            helper.serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for JsonlErrorValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ErrValueVisitor;

        impl<'de> Visitor<'de> for ErrValueVisitor {
            type Value = JsonlErrorValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter
                    .write_str("an error name string or {\"name\": S, \"msg\": S?, \"value\": V?}")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if v.is_empty() {
                    return Err(de::Error::custom("empty error name"));
                }
                Ok(JsonlErrorValue {
                    name: v.to_string(),
                    msg: None,
                    value: None,
                })
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let helper = JsonlErrorObjectHelper::deserialize(
                    de::value::MapAccessDeserializer::new(map),
                )?;
                if helper.name.is_empty() {
                    return Err(de::Error::custom("empty error name"));
                }
                Ok(JsonlErrorValue {
                    name: helper.name,
                    msg: helper.msg,
                    value: helper.value,
                })
            }
        }

        deserializer.deserialize_any(ErrValueVisitor)
    }
}

impl Serialize for JsonlValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            JsonlValue::Int(i) => serializer.serialize_i64(*i),
            JsonlValue::Str(s) => serializer.serialize_str(s),
            JsonlValue::Bool(b) => serializer.serialize_bool(*b),
            JsonlValue::List(items) => items.serialize(serializer),
            JsonlValue::Obj(obj) => obj.serialize(serializer),
            JsonlValue::Float(f) => {
                if !f.is_finite() {
                    return Err(serde::ser::Error::custom("non-finite float"));
                }
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("float", f)?;
                map.end()
            }
            JsonlValue::Err(err) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("err", err)?;
                map.end()
            }
            JsonlValue::Map(entries) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("map", entries)?;
                map.end()
            }
            JsonlValue::Bytes(b64) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("bytes", b64)?;
                map.end()
            }
            JsonlValue::Sym(sym) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("sym", sym)?;
                map.end()
            }
            JsonlValue::Flyweight(fw) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("flyweight", fw)?;
                map.end()
            }
            JsonlValue::Lambda(lambda) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("lambda", lambda)?;
                map.end()
            }
            JsonlValue::Waif(w) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("waif", w)?;
                map.end()
            }
            JsonlValue::Color(c) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("color", c)?;
                map.end()
            }
            JsonlValue::None => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("none", &true)?;
                map.end()
            }
            JsonlValue::UnknownTag { tag, raw } => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry(tag, raw)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for JsonlValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ValueVisitor;

        impl<'de> Visitor<'de> for ValueVisitor {
            type Value = JsonlValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSONL MOO value")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(JsonlValue::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(JsonlValue::Int(v))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                let i = i64::try_from(v)
                    .map_err(|_| de::Error::custom(format!("integer {v} exceeds i64::MAX")))?;
                Ok(JsonlValue::Int(i))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Err(de::Error::custom(format!(
                    "bare float {v} is not allowed; floats must be tagged as {{\"float\": {v}}}"
                )))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(JsonlValue::Str(v.to_string()))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(JsonlValue::Str(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(JsonlValue::List(items))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let Some(tag) = map.next_key::<String>()? else {
                    return Err(de::Error::custom("empty tagged value object"));
                };
                let value = match tag.as_str() {
                    "obj" => {
                        let raw: i64 = map.next_value()?;
                        let id = i32::try_from(raw).map_err(|_| {
                            de::Error::custom(format!("object ID {raw} out of i32 range"))
                        })?;
                        JsonlValue::Obj(JsonlObjRef::Obj(id))
                    }
                    "uuobj" => {
                        let s: String = map.next_value()?;
                        validate_uuobj_str(&s).map_err(de::Error::custom)?;
                        JsonlValue::Obj(JsonlObjRef::UuObj(s))
                    }
                    "anon" => {
                        let n: Option<u64> = map.next_value()?;
                        JsonlValue::Obj(JsonlObjRef::Anon(n))
                    }
                    "float" => {
                        let num: serde_json::Number = map.next_value()?;
                        let f = num
                            .as_f64()
                            .ok_or_else(|| de::Error::custom("float value is not finite"))?;
                        if !f.is_finite() {
                            return Err(de::Error::custom("non-finite float"));
                        }
                        JsonlValue::Float(f)
                    }
                    "err" => JsonlValue::Err(map.next_value()?),
                    "map" => JsonlValue::Map(map.next_value()?),
                    "bytes" => JsonlValue::Bytes(map.next_value()?),
                    "sym" => JsonlValue::Sym(map.next_value()?),
                    "flyweight" => JsonlValue::Flyweight(Box::new(map.next_value()?)),
                    "lambda" => JsonlValue::Lambda(Box::new(map.next_value()?)),
                    "waif" => JsonlValue::Waif(Box::new(map.next_value()?)),
                    "color" => JsonlValue::Color(map.next_value()?),
                    "none" => {
                        let flag: bool = map.next_value()?;
                        if !flag {
                            return Err(de::Error::custom("{\"none\": ...} must be true"));
                        }
                        JsonlValue::None
                    }
                    other => {
                        let raw: serde_json::Value = map.next_value()?;
                        JsonlValue::UnknownTag {
                            tag: other.to_string(),
                            raw,
                        }
                    }
                };
                if let Some(extra) = map.next_key::<String>()? {
                    return Err(de::Error::custom(format!(
                        "unexpected extra key '{extra}' in tagged value '{tag}'"
                    )));
                }
                Ok(value)
            }
        }

        deserializer.deserialize_any(ValueVisitor)
    }
}

#[derive(Serialize)]
struct TaggedHeader<'a> {
    t: &'static str,
    #[serde(flatten)]
    inner: &'a JsonlHeader,
}

#[derive(Serialize)]
struct TaggedObject<'a> {
    t: &'static str,
    #[serde(flatten)]
    inner: &'a JsonlObject,
}

#[derive(Serialize)]
struct TaggedRuntime<'a> {
    t: &'static str,
    #[serde(flatten)]
    inner: &'a JsonlRuntime,
}

#[derive(Serialize)]
struct TaggedEnd<'a> {
    t: &'static str,
    #[serde(flatten)]
    inner: &'a JsonlEnd,
}

impl Serialize for JsonlRecord {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            JsonlRecord::Header(h) => TaggedHeader {
                t: "header",
                inner: h,
            }
            .serialize(serializer),
            JsonlRecord::Object(o) => TaggedObject {
                t: "object",
                inner: o,
            }
            .serialize(serializer),
            JsonlRecord::Runtime(r) => TaggedRuntime {
                t: "runtime",
                inner: r,
            }
            .serialize(serializer),
            JsonlRecord::End(e) => TaggedEnd { t: "end", inner: e }.serialize(serializer),
            JsonlRecord::Unknown { raw, .. } => raw.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for JsonlRecord {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        let tag = raw
            .get("t")
            .and_then(|v| v.as_str())
            .ok_or_else(|| de::Error::custom("record missing string field 't'"))?
            .to_string();
        match tag.as_str() {
            "header" => serde_json::from_value(raw)
                .map(JsonlRecord::Header)
                .map_err(de::Error::custom),
            "object" => serde_json::from_value(raw)
                .map(|o| JsonlRecord::Object(Box::new(o)))
                .map_err(de::Error::custom),
            "runtime" => serde_json::from_value(raw)
                .map(JsonlRecord::Runtime)
                .map_err(de::Error::custom),
            "end" => serde_json::from_value(raw)
                .map(JsonlRecord::End)
                .map_err(de::Error::custom),
            _ => Ok(JsonlRecord::Unknown { tag, raw }),
        }
    }
}

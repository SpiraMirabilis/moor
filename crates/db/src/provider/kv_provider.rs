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

//! Engine-neutral key-value persistence provider with per-type encoding strategies.
//!
//! This module implements [`Provider`] over any [`StorageEngine`]. Each domain and codomain type
//! uses its own serialization strategy via [`EncodeFor`]:
//!
//! - **Zerocopy types** (`Obj`, `PropertyKey`, `VerbKey`, `BitEnum<ObjFlag>`,
//!   `AnonymousObjectMetadata`): direct byte representation via `zerocopy`.
//! - **ByteView wrappers** (`ObjSet`, `PropPerms`): zero-copy passthrough.
//! - **FlatBuffer types** (`ProgramType`, `Var`, `VerbDefs`, `PropDefs`): schema-based
//!   serialization via `planus`.
//! - **UTF-8 types** (`StringHolder`): direct UTF-8 byte encoding.
//!
//! ## Transaction persistence
//!
//! The database commit pipeline collects operations from every relation into one transaction batch.
//! A single background writer commits those batches to the active [`StorageEngine`] atomically
//! and in publication order.

use crate::{
    AnonymousObjectMetadata, EntityMetadataKey, PropertyKey, StringHolder, VerbKey, db_counters,
    provider::{
        Provider,
        batch_writer::{BatchEncoder, BatchValue},
    },
    storage::{KeyRange, StorageEngine, TableId, WriteOp},
    tx::{EncodeFor, Error, RelationCodomain, RelationDomain, Timestamp},
};
use byteview::ByteView;
use moor_common::{
    model::{ObjFlag, ObjSet, PropDefs, PropPerms, VerbDefs, WorldStateTimerOp},
    util::BitEnum,
};
use moor_schema::convert::{encode_db_var, var_from_db_flatbuffer_ref};
use moor_schema::convert_program::{decode_program_type_ref, encode_program_type_to_fb};
use moor_var::{Obj, Symbol, Var, program::ProgramType};
use planus::{ReadAsRoot, WriteAsOffset};
use std::{marker::PhantomData, sync::Arc};

/// Engine-neutral backing provider used for startup reads and encoding transaction writes.
#[derive(Clone)]
pub(crate) struct KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    relation_name: &'static str,
    engine: Arc<dyn StorageEngine>,
    table: TableId,
    marker: PhantomData<fn() -> (Domain, Codomain)>,
}

const TIMESTAMP_BYTES: usize = std::mem::size_of::<u64>();

fn frame_value(payload: &[u8], timestamp: Timestamp) -> ByteView {
    ByteView::fused(payload, &timestamp.0.to_le_bytes())
}

pub(crate) fn decode_kv_value<Codomain>(
    user_value: ByteView,
) -> Result<(Timestamp, Codomain), Error>
where
    KvCodec: EncodeFor<Codomain, Stored = ByteView>,
{
    let (timestamp, payload) = split_kv_value(user_value)?;
    let codomain = KvCodec.decode(payload)?;
    Ok((timestamp, codomain))
}

pub(crate) fn split_kv_value(stored: ByteView) -> Result<(Timestamp, ByteView), Error> {
    let Some(payload_len) = stored.len().checked_sub(TIMESTAMP_BYTES) else {
        return Err(Error::EncodingFailure);
    };
    let timestamp = Timestamp(u64::from_le_bytes(
        stored[payload_len..]
            .try_into()
            .map_err(|_| Error::EncodingFailure)?,
    ));
    let payload = stored.slice(..payload_len);
    Ok((timestamp, payload))
}

pub(crate) trait EncodeKvValue<T>: EncodeFor<T, Stored = ByteView> {
    fn encode_kv_value(
        &self,
        value: &T,
        timestamp: Timestamp,
        encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error>;
}

fn encode_flatbuffer<T>(root: impl WriteAsOffset<T>) -> ByteView {
    let mut builder = planus::Builder::new();
    let bytes = builder.finish(root, None);
    ByteView::from(bytes)
}

fn frame_flatbuffer<T>(root: impl WriteAsOffset<T>, timestamp: Timestamp) -> ByteView {
    let mut builder = planus::Builder::new();
    let bytes = builder.finish(root, None);
    frame_value(bytes, timestamp)
}

struct KvBatchValue<Codomain>
where
    Codomain: RelationCodomain,
{
    codomain: Codomain,
}

impl<Codomain> BatchValue for KvBatchValue<Codomain>
where
    Codomain: RelationCodomain,
    KvCodec: EncodeKvValue<Codomain>,
{
    fn encode(
        self: Box<Self>,
        timestamp: Timestamp,
        encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        KvCodec.encode_kv_value(&self.codomain, timestamp, encoder)
    }
}

impl<Domain, Codomain> KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    pub fn new(
        relation_name: &'static str,
        engine: Arc<dyn StorageEngine>,
        table: TableId,
    ) -> Self {
        Self {
            relation_name,
            engine,
            table,
            marker: PhantomData,
        }
    }

    pub fn table(&self) -> TableId {
        self.table
    }
}

impl<Domain, Codomain> super::RelationStorage<Domain, Codomain> for KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
    Self: EncodeFor<Domain, Stored = ByteView> + EncodeFor<Codomain, Stored = ByteView>,
    KvCodec: EncodeKvValue<Codomain>,
{
    fn encode_working_set(
        &self,
        working_set: crate::tx::WorkingSet<Domain, Codomain>,
    ) -> Result<Vec<super::batch_writer::BatchOp>, Error> {
        use super::batch_writer::{BatchOp, BatchOpType};
        use crate::tx::OpType;

        let mut batch_ops = Vec::with_capacity(working_set.len());
        for (domain, op) in working_set.tuples() {
            match op.operation {
                OpType::Insert(codomain) | OpType::Update(codomain) => {
                    let key = <Self as EncodeFor<Domain>>::encode(self, &domain)?;
                    let source = self.batch_op_source(&domain);
                    let batch_value: Box<dyn super::batch_writer::BatchValue> =
                        Box::new(KvBatchValue { codomain });
                    batch_ops.push(BatchOp {
                        table: self.table,
                        op_type: BatchOpType::Insert {
                            key,
                            value: batch_value,
                        },
                        source,
                    });
                }
                OpType::Delete => {
                    let key = <Self as EncodeFor<Domain>>::encode(self, &domain)?;
                    batch_ops.push(BatchOp {
                        table: self.table,
                        op_type: BatchOpType::Delete { key },
                        source: self.batch_op_source(&domain),
                    });
                }
            }
        }
        Ok(batch_ops)
    }
}

impl<Domain, Codomain> KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
{
    fn batch_op_source(&self, domain: &Domain) -> super::batch_writer::BatchOpSource {
        use super::batch_writer::BatchOpSource;

        match domain.target() {
            Some(moor_common::model::ConflictTarget::Property { object, uuid, .. }) => {
                BatchOpSource::Property {
                    relation: self.relation_name,
                    object,
                    uuid,
                }
            }
            _ => BatchOpSource::Relation(self.relation_name),
        }
    }
}

impl<Domain, Codomain> Provider<Domain, Codomain> for KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
    Self: EncodeFor<Domain, Stored = ByteView> + EncodeFor<Codomain, Stored = ByteView>,
    KvCodec: EncodeKvValue<Codomain>,
{
    fn get(&self, domain: &Domain) -> Result<Option<(Timestamp, Codomain)>, Error> {
        let _t = db_counters()
            .timers_hot
            .start(WorldStateTimerOp::ProviderTupleCheck);

        let _t = db_counters()
            .timers_hot
            .start(WorldStateTimerOp::ProviderTupleLoad);
        let key_stored = <Self as EncodeFor<Domain>>::encode(self, domain)?;
        let Some(result) = self.engine.get(self.table, key_stored.as_ref())? else {
            return Ok(None);
        };
        Ok(Some(decode_kv_value(result)?))
    }

    fn put(&self, timestamp: Timestamp, domain: &Domain, codomain: &Codomain) -> Result<(), Error> {
        let key = <Self as EncodeFor<Domain>>::encode(self, domain)?;
        let value = KvCodec.encode_kv_value(codomain, timestamp, &mut BatchEncoder::new())?;
        self.engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table: self.table,
                key,
                value,
            }))
            .map(|_| ())
    }

    fn del(&self, _timestamp: Timestamp, domain: &Domain) -> Result<(), Error> {
        let key = <Self as EncodeFor<Domain>>::encode(self, domain)?;
        self.engine
            .commit(&mut std::iter::once(WriteOp::Delete {
                table: self.table,
                key,
            }))
            .map(|_| ())
    }

    fn scan<F>(&self, predicate: &F) -> Result<Vec<(Timestamp, Domain, Codomain)>, Error>
    where
        F: Fn(&Domain, &Codomain) -> bool,
    {
        let mut result = Vec::new();

        for entry in self.engine.range(self.table, KeyRange::All)? {
            let (key, value) = entry?;
            let domain = <Self as EncodeFor<Domain>>::decode(self, key)?;

            let (timestamp, codomain) = decode_kv_value(value)?;
            if predicate(&domain, &codomain) {
                result.push((timestamp, domain, codomain));
            }
        }

        Ok(result)
    }

    fn stop(&self) -> Result<(), Error> {
        Ok(())
    }

    fn max_timestamp(&self) -> Result<Timestamp, Error> {
        let mut max_timestamp = Timestamp(0);
        for entry in self.engine.range(self.table, KeyRange::All)? {
            let (_key, value) = entry?;
            let (timestamp, _) = split_kv_value(value)?;
            max_timestamp = max_timestamp.max(timestamp);
        }
        Ok(max_timestamp)
    }
}

// ============================================================================
// KV Codec - Shared encoding logic for KvProvider and KvSnapshotLoader
// ============================================================================

/// Zero-sized type that provides encoding/decoding for all KV-stored types.
#[derive(Clone, Copy)]
pub(crate) struct KvCodec;

/// Encoding for zerocopy types (`IntoBytes` + `FromBytes`) without heap alignment copies.
macro_rules! impl_zerocopy_encode {
    ($type:ty) => {
        impl EncodeFor<$type> for KvCodec {
            type Stored = ByteView;

            fn encode(&self, value: &$type) -> Result<Self::Stored, Error> {
                use zerocopy::IntoBytes;
                Ok(ByteView::from(IntoBytes::as_bytes(value)))
            }

            fn decode(&self, stored: Self::Stored) -> Result<$type, Error> {
                use zerocopy::FromBytes;
                <$type>::read_from_bytes(stored.as_ref()).map_err(|_| Error::EncodingFailure)
            }
        }
    };
}

/// Encoding for types that wrap ByteView - zero-copy passthrough.
macro_rules! impl_byteview_wrapper_encode {
    ($type:ty) => {
        impl EncodeFor<$type> for KvCodec {
            type Stored = ByteView;

            fn encode(&self, value: &$type) -> Result<Self::Stored, Error> {
                Ok(AsRef::<ByteView>::as_ref(value).clone())
            }

            fn decode(&self, stored: Self::Stored) -> Result<$type, Error> {
                Ok(<$type>::from(stored))
            }
        }
    };
}

impl_zerocopy_encode!(Obj);
impl_zerocopy_encode!(PropertyKey);
impl_zerocopy_encode!(VerbKey);
impl_zerocopy_encode!(AnonymousObjectMetadata);
impl_zerocopy_encode!(BitEnum<ObjFlag>);

impl_byteview_wrapper_encode!(ObjSet);
impl_byteview_wrapper_encode!(PropPerms);

// Keep the object prefix in the same byte order as other relations for snapshot export.
// Symbol IDs are process-local; the suffix stores their case-folded UTF-8 spelling.
impl EncodeFor<EntityMetadataKey> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, value: &EntityMetadataKey) -> Result<Self::Stored, Error> {
        use zerocopy::IntoBytes;

        const OBJ_BYTES: usize = std::mem::size_of::<Obj>();
        const HEADER_BYTES: usize = OBJ_BYTES + 17;

        let tag = if value.is_object() {
            0
        } else if value.is_property() {
            1
        } else if value.is_verb() {
            2
        } else {
            return Err(Error::EncodingFailure);
        };
        let mut header = [0u8; HEADER_BYTES];
        header[..OBJ_BYTES].copy_from_slice(value.obj().as_bytes());
        header[OBJ_BYTES] = tag;
        header[OBJ_BYTES + 1..HEADER_BYTES]
            .copy_from_slice(value.uuid().unwrap_or_default().as_bytes());

        let name = value.key().to_folded_case();
        Ok(ByteView::fused(&header, name.as_bytes()))
    }

    fn decode(&self, stored: Self::Stored) -> Result<EntityMetadataKey, Error> {
        use zerocopy::FromBytes;

        const OBJ_BYTES: usize = std::mem::size_of::<Obj>();
        const HEADER_BYTES: usize = OBJ_BYTES + 17;
        if stored.len() < HEADER_BYTES {
            return Err(Error::EncodingFailure);
        }
        let obj = Obj::read_from_bytes(&stored[..OBJ_BYTES]).map_err(|_| Error::EncodingFailure)?;
        let uuid = uuid::Uuid::from_slice(&stored[OBJ_BYTES + 1..HEADER_BYTES])
            .map_err(|_| Error::EncodingFailure)?;
        let name =
            std::str::from_utf8(&stored[HEADER_BYTES..]).map_err(|_| Error::EncodingFailure)?;
        match stored[OBJ_BYTES] {
            0 if uuid.is_nil() => Ok(EntityMetadataKey::object(obj, Symbol::mk(name))),
            1 => Ok(EntityMetadataKey::property(obj, uuid, Symbol::mk(name))),
            2 => Ok(EntityMetadataKey::verb(obj, uuid, Symbol::mk(name))),
            _ => Err(Error::EncodingFailure),
        }
    }
}

impl EncodeFor<Var> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, value: &Var) -> Result<Self::Stored, Error> {
        let mut builder = planus::Builder::new();
        let encoded = encode_db_var(&mut builder, value).map_err(|_| Error::EncodingFailure)?;
        Ok(ByteView::from(encoded))
    }

    fn decode(&self, stored: Self::Stored) -> Result<Var, Error> {
        let fb_ref =
            moor_schema::var::VarRef::read_as_root(&stored).map_err(|_| Error::EncodingFailure)?;
        var_from_db_flatbuffer_ref(fb_ref).map_err(|_| Error::EncodingFailure)
    }
}

impl EncodeFor<VerbDefs> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, value: &VerbDefs) -> Result<Self::Stored, Error> {
        let fb_verbdefs = moor_schema::convert::verbdefs_to_flatbuffer(value)
            .map_err(|_| Error::EncodingFailure)?;
        Ok(encode_flatbuffer(fb_verbdefs))
    }

    fn decode(&self, stored: Self::Stored) -> Result<VerbDefs, Error> {
        let fb_ref = moor_schema::common::VerbDefsRef::read_as_root(&stored)
            .map_err(|_| Error::EncodingFailure)?;
        fb_ref
            .verbs()
            .map_err(|_| Error::EncodingFailure)?
            .iter()
            .map(|verb| {
                let verb = verb.map_err(|_| Error::EncodingFailure)?;
                moor_schema::convert::verbdef_from_ref(verb).map_err(|_| Error::EncodingFailure)
            })
            .collect()
    }
}

impl EncodeFor<PropDefs> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, value: &PropDefs) -> Result<Self::Stored, Error> {
        let fb_propdefs = moor_schema::convert::propdefs_to_flatbuffer(value)
            .map_err(|_| Error::EncodingFailure)?;
        Ok(encode_flatbuffer(fb_propdefs))
    }

    fn decode(&self, stored: Self::Stored) -> Result<PropDefs, Error> {
        let fb_ref = moor_schema::common::PropDefsRef::read_as_root(&stored)
            .map_err(|_| Error::EncodingFailure)?;
        fb_ref
            .props()
            .map_err(|_| Error::EncodingFailure)?
            .iter()
            .map(|prop| {
                let prop = prop.map_err(|_| Error::EncodingFailure)?;
                moor_schema::convert::propdef_from_ref(prop).map_err(|_| Error::EncodingFailure)
            })
            .collect()
    }
}

impl EncodeFor<StringHolder> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, value: &StringHolder) -> Result<Self::Stored, Error> {
        Ok(ByteView::from(value.0.as_bytes()))
    }

    fn decode(&self, stored: Self::Stored) -> Result<StringHolder, Error> {
        let s = String::from_utf8(stored.to_vec()).map_err(|_| Error::EncodingFailure)?;
        Ok(StringHolder(s))
    }
}

impl EncodeFor<ProgramType> for KvCodec {
    type Stored = ByteView;

    fn encode(&self, program: &ProgramType) -> Result<Self::Stored, Error> {
        let stored = encode_program_type_to_fb(program)
            .map_err(|e| Error::StorageFailure(format!("Failed to encode program: {e}")))?;
        Ok(encode_flatbuffer(stored))
    }

    fn decode(&self, stored: Self::Stored) -> Result<ProgramType, Error> {
        use moor_schema::program as fb;
        use moor_var::program::stored_program::StoredProgram;
        use planus::ReadAsRoot;

        let stored_program = StoredProgram::from(stored);
        let fb_program = fb::StoredProgramRef::read_as_root(stored_program.as_bytes())
            .map_err(|e| Error::StorageFailure(format!("Failed to read program: {e}")))?;
        decode_program_type_ref(fb_program)
            .map_err(|e| Error::StorageFailure(format!("Failed to decode program: {e}")))
    }
}

macro_rules! impl_kv_value_from_bytes {
    ($type:ty) => {
        impl EncodeKvValue<$type> for KvCodec {
            fn encode_kv_value(
                &self,
                value: &$type,
                timestamp: Timestamp,
                _encoder: &mut BatchEncoder,
            ) -> Result<ByteView, Error> {
                use zerocopy::IntoBytes;
                Ok(frame_value(IntoBytes::as_bytes(value), timestamp))
            }
        }
    };
}

macro_rules! impl_kv_value_from_byteview {
    ($type:ty) => {
        impl EncodeKvValue<$type> for KvCodec {
            fn encode_kv_value(
                &self,
                value: &$type,
                timestamp: Timestamp,
                _encoder: &mut BatchEncoder,
            ) -> Result<ByteView, Error> {
                Ok(frame_value(AsRef::<ByteView>::as_ref(value), timestamp))
            }
        }
    };
}

impl_kv_value_from_bytes!(Obj);
impl_kv_value_from_bytes!(BitEnum<ObjFlag>);
impl_kv_value_from_bytes!(AnonymousObjectMetadata);
impl_kv_value_from_byteview!(ObjSet);
impl_kv_value_from_byteview!(PropPerms);

impl EncodeKvValue<StringHolder> for KvCodec {
    fn encode_kv_value(
        &self,
        value: &StringHolder,
        timestamp: Timestamp,
        _encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        Ok(frame_value(value.0.as_bytes(), timestamp))
    }
}

impl EncodeKvValue<Var> for KvCodec {
    fn encode_kv_value(
        &self,
        value: &Var,
        timestamp: Timestamp,
        encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        let encoded =
            encode_db_var(encoder.var_builder(), value).map_err(|_| Error::EncodingFailure)?;
        Ok(frame_value(encoded, timestamp))
    }
}

impl EncodeKvValue<VerbDefs> for KvCodec {
    fn encode_kv_value(
        &self,
        value: &VerbDefs,
        timestamp: Timestamp,
        _encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        let fb_verbdefs = moor_schema::convert::verbdefs_to_flatbuffer(value)
            .map_err(|_| Error::EncodingFailure)?;
        Ok(frame_flatbuffer(fb_verbdefs, timestamp))
    }
}

impl EncodeKvValue<PropDefs> for KvCodec {
    fn encode_kv_value(
        &self,
        value: &PropDefs,
        timestamp: Timestamp,
        _encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        let fb_propdefs = moor_schema::convert::propdefs_to_flatbuffer(value)
            .map_err(|_| Error::EncodingFailure)?;
        Ok(frame_flatbuffer(fb_propdefs, timestamp))
    }
}

impl EncodeKvValue<ProgramType> for KvCodec {
    fn encode_kv_value(
        &self,
        program: &ProgramType,
        timestamp: Timestamp,
        _encoder: &mut BatchEncoder,
    ) -> Result<ByteView, Error> {
        let stored = encode_program_type_to_fb(program)
            .map_err(|error| Error::StorageFailure(format!("Failed to encode program: {error}")))?;
        Ok(frame_flatbuffer(stored, timestamp))
    }
}

// ============================================================================
// Blanket impl: KvProvider delegates to KvCodec for all types
// ============================================================================

impl<Domain, Codomain, T> EncodeFor<T> for KvProvider<Domain, Codomain>
where
    Domain: RelationDomain,
    Codomain: RelationCodomain,
    KvCodec: EncodeFor<T, Stored = ByteView>,
{
    type Stored = ByteView;

    fn encode(&self, value: &T) -> Result<Self::Stored, Error> {
        KvCodec.encode(value)
    }

    fn decode(&self, stored: Self::Stored) -> Result<T, Error> {
        KvCodec.decode(stored)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TableConfig, provider::Provider, storage::open_engine};
    use moor_var::v_str;
    use std::path::Path;

    fn metadata_keys(variant: bool) -> Vec<EntityMetadataKey> {
        let names = if variant {
            ["RCS_ID", "STRASSE", "ς"]
        } else {
            ["rcs_id", "Straße", "σ"]
        };
        let obj = Obj::mk_id(7);
        let uuid = uuid::Uuid::from_u128(42);
        names
            .into_iter()
            .flat_map(|name| {
                let name = Symbol::mk(name);
                [
                    EntityMetadataKey::object(obj, name),
                    EntityMetadataKey::property(obj, uuid, name),
                    EntityMetadataKey::verb(obj, uuid, name),
                ]
            })
            .collect()
    }

    #[test]
    fn metadata_key_encoding_matches_symbol_equality() {
        for (key, variant) in metadata_keys(false).into_iter().zip(metadata_keys(true)) {
            assert_eq!(key, variant);
            let encoded = KvCodec.encode(&key).unwrap();
            assert_eq!(encoded, KvCodec.encode(&variant).unwrap());
            let decoded: EntityMetadataKey = KvCodec.decode(encoded).unwrap();
            assert_eq!(decoded, key);
        }
    }

    #[test]
    fn metadata_key_encoding_preserves_object_prefix_and_entity_identity() {
        use zerocopy::IntoBytes;

        for obj in [Obj::mk_id(-1), Obj::mk_id(42), Obj::mk_uuobjid_generated()] {
            let uuid = uuid::Uuid::new_v4();
            let name = Symbol::mk("rcs_id");
            let keys = [
                EntityMetadataKey::object(obj, name),
                EntityMetadataKey::property(obj, uuid, name),
                EntityMetadataKey::verb(obj, uuid, name),
            ];
            let mut encoded_keys = std::collections::HashSet::new();
            for key in keys {
                let encoded = KvCodec.encode(&key).unwrap();
                assert!(encoded.starts_with(obj.as_bytes()));
                assert!(encoded.ends_with(b"rcs_id"));
                assert!(encoded_keys.insert(encoded.clone()));
                let decoded: EntityMetadataKey = KvCodec.decode(encoded).unwrap();
                assert_eq!(decoded, key);
            }
        }
    }

    #[test]
    fn metadata_key_decoder_rejects_malformed_keys() {
        let key = EntityMetadataKey::object(Obj::mk_id(7), Symbol::mk("rcs_id"));
        let encoded = KvCodec.encode(&key).unwrap();
        let decode = |bytes: Vec<u8>| {
            <KvCodec as EncodeFor<EntityMetadataKey>>::decode(&KvCodec, bytes.into())
        };
        for len in 0..std::mem::size_of::<Obj>() + 17 {
            assert!(decode(encoded[..len].to_vec()).is_err());
        }
        let mut invalid_tag = encoded.to_vec();
        invalid_tag[std::mem::size_of::<Obj>()] = 3;
        assert!(decode(invalid_tag).is_err());
        let mut object_with_uuid = encoded.to_vec();
        object_with_uuid[std::mem::size_of::<Obj>() + 1] = 1;
        assert!(decode(object_with_uuid).is_err());
        let mut invalid_utf8 = encoded.to_vec();
        *invalid_utf8.last_mut().unwrap() = 0xff;
        assert!(decode(invalid_utf8).is_err());
    }

    /// Each phase runs in a fresh process with a different symbol interning order.
    #[test]
    fn metadata_keys_survive_process_restart() {
        const PHASE_ENV: &str = "MOOR_METADATA_KEY_TEST_PHASE";
        const PATH_ENV: &str = "MOOR_METADATA_KEY_TEST_PATH";
        let Ok(phase) = std::env::var(PHASE_ENV) else {
            let directory = tempfile::tempdir().unwrap();
            for phase in 0..4 {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "provider::kv_provider::tests::metadata_keys_survive_process_restart",
                        "--nocapture",
                    ])
                    .env(PHASE_ENV, phase.to_string())
                    .env(PATH_ENV, directory.path().join("meta.db"))
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "metadata restart phase {phase} failed:\n{}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            }
            return;
        };
        let phase: usize = phase.parse().unwrap();
        for index in 0..phase * 100 {
            Symbol::mk(&format!("unrelated-{phase}-{index}"));
        }
        let path_os = std::env::var_os(PATH_ENV).unwrap();
        let engine = open_engine(Path::new(&path_os), &crate::DatabaseConfig::for_test()).unwrap();
        let table = engine
            .open_table("metadata", &TableConfig::default())
            .unwrap();
        let provider = KvProvider::<EntityMetadataKey, Var>::new("metadata", engine, table);
        let keys = metadata_keys(phase == 1 || phase == 3);
        let initial = v_str("release:one");
        let updated = v_str("release:two");
        if phase == 0 {
            for key in &keys {
                provider.put(Timestamp(1), key, &initial).unwrap();
            }
            return;
        }
        let rows = provider.scan(&|_, _| true).unwrap();
        if phase == 3 {
            assert!(rows.is_empty());
            for key in &keys {
                assert_eq!(provider.get(key).unwrap(), None);
            }
            return;
        }
        assert_eq!(rows.len(), keys.len());
        let expected_ts = Timestamp(phase as u64);
        let expected_val = if phase == 1 { &initial } else { &updated };
        for key in &keys {
            assert_eq!(
                provider.get(key).unwrap(),
                Some((expected_ts, expected_val.clone()))
            );
        }
        if phase == 1 {
            for key in &keys {
                provider.put(Timestamp(2), key, &updated).unwrap();
            }
        } else if phase == 2 {
            for key in &keys {
                provider.del(Timestamp(3), key).unwrap();
            }
        }
    }
}

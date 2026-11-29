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

use moor_common::model::{CompileError, WorldStateError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum JsonlError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON parse error at line {line}: {source}")]
    JsonParse {
        line: usize,
        #[source]
        source: serde_json::Error,
    },

    #[error("JSON serialization error: {0}")]
    JsonSerialize(#[from] serde_json::Error),

    #[error("invalid JSONL format '{0}' (expected 'moo-jsonl')")]
    InvalidFormat(String),

    #[error("unsupported JSONL version {0} (expected 3)")]
    InvalidVersion(u32),

    #[error("missing header record at start of JSONL stream")]
    MissingHeader,

    #[error("unexpected record at line {line}: {detail}")]
    UnexpectedRecord { line: usize, detail: String },

    #[error("truncated JSONL stream: missing end record (read {objects} objects)")]
    MissingEnd { objects: usize },

    #[error(
        "truncated or corrupt JSONL stream: end record declared {expected} objects, read {actual}"
    )]
    ObjectCountMismatch { expected: usize, actual: usize },

    #[error("duplicate object record for {0}")]
    DuplicateObject(String),

    #[error("header.players does not match object player flags: {0}")]
    PlayerMismatch(String),

    #[error("invalid object reference: {0}")]
    InvalidObjRef(String),

    #[error("invalid value: {0}")]
    InvalidValue(String),

    #[error("invalid UUID '{0}': {1}")]
    InvalidUuid(String, String),

    #[error("invalid permissions '{0}': {1}")]
    InvalidPerms(String, String),

    #[error("invalid verb arguments: {0}")]
    InvalidArgs(String),

    #[error("invalid preposition '{0}'")]
    InvalidPrep(String),

    #[error("non-finite float cannot be exported to JSONL")]
    NonFiniteFloat,

    #[error(
        "explicit {{\"none\": true}} is not valid as a top-level property value on {object}.{property}"
    )]
    TopLevelNoneProperty { object: String, property: String },

    #[error("unsupported feature '{feature}': {detail}")]
    UnsupportedFeature { feature: String, detail: String },

    #[error("verb compile error on {object}:{verb}: {error}")]
    VerbCompileError {
        object: String,
        verb: String,
        error: Box<CompileError>,
    },

    #[error("lambda compile error: {0}")]
    LambdaCompileError(String),

    #[error("decompile error on {object}:{verb}: {detail}")]
    DecompileError {
        object: String,
        verb: String,
        detail: String,
    },

    #[error("database error: {0}")]
    WorldState(Box<WorldStateError>),

    #[error("textdump conversion error: {0}")]
    TextdumpConversion(String),
}

impl From<WorldStateError> for JsonlError {
    fn from(value: WorldStateError) -> Self {
        Self::WorldState(Box::new(value))
    }
}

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

//! Server-neutral JSONL v3 (`moo-jsonl`) database interchange crate.

pub mod error;
pub mod export;
pub mod import;
pub mod io;
pub mod model;
pub mod textdump;

pub use error::JsonlError;
pub use export::{
    JsonlExportOptions, JsonlExportStats, export_snapshot_to_path, export_snapshot_to_writer,
};
pub use import::{
    JsonlImportOptions, JsonlImportReport, UnsupportedPolicy, import_jsonl_path,
    import_jsonl_reader,
};
pub use io::{JsonlReader, JsonlWriter, open_jsonl_reader, open_jsonl_writer, path_is_gzip};
pub use model::{
    JSONL_FORMAT_NAME, JSONL_FORMAT_VERSION, JsonlCodeForm, JsonlEnd, JsonlErrorValue,
    JsonlFlyweight, JsonlHeader, JsonlLambda, JsonlLastMove, JsonlMetadata, JsonlNativeVerb,
    JsonlObjRef, JsonlObject, JsonlOverride, JsonlProperty, JsonlRecord, JsonlRuntime, JsonlSource,
    JsonlValue, JsonlVerb, JsonlWaif, features, validate_uuobj_str,
};
pub use textdump::{
    TextdumpToJsonlOptions, convert_textdump_model_to_writer, convert_textdump_reader_to_jsonl,
    convert_textdump_to_jsonl_path,
};

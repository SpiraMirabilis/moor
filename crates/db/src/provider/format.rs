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

//! Engine-neutral database-format marker handling.
//!
//! Database format 3.0 stores metadata keys with case-folded UTF-8 names and property values as
//! bounded record chains. mooR accepts only an exact format match. Import a valid objdef or JSONL
//! export into a fresh database when changing formats; process-local metadata IDs cannot be
//! recovered reliably after the process that interned them has exited.

use crate::{
    TableConfig,
    storage::{StorageEngine, TableId, WriteOp},
};
use byteview::ByteView;
use semver::Version;
use std::path::Path;
use tracing::info;

/// Current database format version. This version is independent of the mooR release version.
const CURRENT_DB_VERSION: &str = "3.0.0";

/// Database version marker key in the `sequences` table.
const VERSION_KEY: &[u8] = b"__db_version__";

/// Verify or initialize the database-format marker on an already-opened [`StorageEngine`],
/// returning the opened `sequences` [`TableId`].
pub(crate) fn check_format(engine: &dyn StorageEngine, db_path: &Path) -> Result<TableId, String> {
    let has_sequences = engine.table_exists("sequences");
    let has_existing_relations = engine.table_count() > usize::from(has_sequences);
    if has_existing_relations && !has_sequences {
        return Err(
            "Existing database has no format version; export it with a compatible mooR version and import it into a fresh database"
                .to_string(),
        );
    }

    let sequences_table = engine
        .open_table("sequences", &TableConfig::default())
        .map_err(|e| format!("Failed to open sequences table: {e}"))?;

    let current_version_str = engine
        .get(sequences_table, VERSION_KEY)
        .map_err(|error| format!("Failed to read database format marker: {error}"))?
        .map(|bytes| {
            String::from_utf8(bytes.to_vec())
                .map_err(|error| format!("Database format marker is not UTF-8: {error}"))
        })
        .transpose()?;

    // Only an empty database can acquire the current marker without conversion.
    let Some(current_version_str) = current_version_str else {
        if has_existing_relations {
            return Err(
                "Existing database has no format version; export it with a compatible mooR version and import it into a fresh database"
                    .to_string(),
            );
        }
        info!("Database at {db_path:?} has no version marker; marking as {CURRENT_DB_VERSION}");
        engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table: sequences_table,
                key: ByteView::from(VERSION_KEY),
                value: ByteView::from(CURRENT_DB_VERSION.as_bytes()),
            }))
            .map_err(|e| format!("Failed to write version marker: {e}"))?;
        return Ok(sequences_table);
    };

    let current_version = Version::parse(&current_version_str).map_err(|error| {
        format!("Database format marker {current_version_str:?} is not a semantic version: {error}")
    })?;
    let expected_version =
        Version::parse(CURRENT_DB_VERSION).expect("CURRENT_DB_VERSION must be a semantic version");

    info!("Database version marker: {current_version}, current: {expected_version}");
    if current_version == expected_version {
        info!("Database at {db_path:?} already uses format {CURRENT_DB_VERSION}");
        return Ok(sequences_table);
    }

    Err(format!(
        "Database format {current_version} cannot be opened as {expected_version}; export it with a compatible mooR version and import it into a fresh database"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DatabaseConfig, storage::open_engine};
    use tempfile::TempDir;

    fn read_version(path: &Path) -> String {
        let engine = open_engine(path, &DatabaseConfig::for_test()).unwrap();
        let sequences = engine
            .open_table("sequences", &TableConfig::default())
            .unwrap();
        String::from_utf8(
            engine
                .get(sequences, VERSION_KEY)
                .unwrap()
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }

    fn write_version(path: &Path, version: &[u8]) {
        let engine = open_engine(path, &DatabaseConfig::for_test()).unwrap();
        let sequences = engine
            .open_table("sequences", &TableConfig::default())
            .unwrap();
        engine
            .commit(&mut std::iter::once(WriteOp::Put {
                table: sequences,
                key: ByteView::from(VERSION_KEY),
                value: ByteView::from(version),
            }))
            .unwrap();
        engine.sync().unwrap();
    }

    #[test]
    fn fresh_database_gets_current_format_marker() {
        let tmpdir = TempDir::new().unwrap();
        let path = tmpdir.path().join("world.db");
        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            check_format(engine.as_ref(), &path).unwrap();
            engine.sync().unwrap();
        }
        assert_eq!(read_version(&path), "3.0.0");

        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            check_format(engine.as_ref(), &path).unwrap();
        }
        assert_eq!(read_version(&path), "3.0.0");
    }

    #[test]
    fn missing_database_path_gets_current_format_marker() {
        let tmpdir = TempDir::new().unwrap();
        let path = tmpdir.path().join("new.db");
        assert!(!path.exists());

        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            check_format(engine.as_ref(), &path).unwrap();
            engine.sync().unwrap();
        }
        assert_eq!(read_version(&path), "3.0.0");
    }

    #[test]
    fn incompatible_format_requires_export_and_import() {
        let tmpdir = TempDir::new().unwrap();
        let path = tmpdir.path().join("world.db");
        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            check_format(engine.as_ref(), &path).unwrap();
            engine.sync().unwrap();
        }
        write_version(&path, b"2.0.0");

        let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
        let error = check_format(engine.as_ref(), &path).unwrap_err();
        drop(engine);
        assert!(error.contains("export it with a compatible mooR version"));
        assert_eq!(read_version(&path), "2.0.0");
    }

    #[test]
    fn malformed_format_marker_is_rejected() {
        let tmpdir = TempDir::new().unwrap();
        let path = tmpdir.path().join("world.db");
        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            check_format(engine.as_ref(), &path).unwrap();
            engine.sync().unwrap();
        }
        write_version(&path, b"release-2.0.0");

        let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
        let error = check_format(engine.as_ref(), &path).unwrap_err();
        assert!(error.contains("is not a semantic version"));
    }

    #[test]
    fn unversioned_existing_database_is_not_relabeled() {
        let tmpdir = TempDir::new().unwrap();
        let path = tmpdir.path().join("world.db");
        {
            let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
            engine
                .open_table("object_location", &TableConfig::default())
                .unwrap();
            engine.sync().unwrap();
        }

        let engine = open_engine(&path, &DatabaseConfig::for_test()).unwrap();
        let error = check_format(engine.as_ref(), &path).unwrap_err();
        assert!(error.contains("Existing database has no format version"));
    }
}

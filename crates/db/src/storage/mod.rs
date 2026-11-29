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

//! Byte-level key-value storage engine abstraction.
//!
//! Every storage backend implements [`StorageEngine`] and [`EngineSnapshot`] as an
//! ordered byte key-value store with named tables. Key and value codecs stay above
//! this seam so relation encoding, property-value append chains, and snapshot export
//! merge logic are shared across all engines.

#[cfg(test)]
pub(crate) mod contract_tests;
#[cfg(feature = "engine-fjall")]
pub(crate) mod fjall;
#[cfg(feature = "engine-redb")]
pub(crate) mod redb;
#[cfg(feature = "engine-sqlite")]
pub(crate) mod sqlite;

use crate::{DatabaseConfig, DatabaseOpenError, Error, StorageMaintenanceStats, TableConfig};
use byteview::ByteView;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

const SQLITE_HEADER_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const REDB_HEADER_MAGIC: &[u8; 9] = &[b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// Selectable on-disk storage engine for the world-state database.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EngineKind {
    #[default]
    Fjall,
    Sqlite,
    Redb,
}

impl std::fmt::Display for EngineKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fjall => f.write_str("fjall"),
            Self::Sqlite => f.write_str("sqlite"),
            Self::Redb => f.write_str("redb"),
        }
    }
}

/// Compact handle identifying an opened table within a [`StorageEngine`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct TableId(pub(crate) u16);

/// Lexicographical byte-key range for [`StorageEngine::range`] and [`EngineSnapshot::range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum KeyRange {
    /// Every key in the table in lexicographical byte order.
    All,
    /// Keys `k` such that `start <= k <= end`.
    Inclusive(ByteView, ByteView),
    /// Every key starting with `prefix`.
    Prefix(ByteView),
}

/// Point mutation applied atomically by [`StorageEngine::commit`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum WriteOp {
    Put {
        table: TableId,
        key: ByteView,
        value: ByteView,
    },
    Delete {
        table: TableId,
        key: ByteView,
    },
}

/// Summary returned by [`StorageEngine::commit`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CommitStats {
    pub op_count: usize,
}

/// Outcome of compacting one table via [`StorageEngine::compact`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(dead_code)]
pub(crate) enum CompactionOutcome {
    Completed {
        bytes_before: u64,
        bytes_after: u64,
    },
    Failed {
        bytes_before: u64,
        bytes_after: u64,
        error: String,
    },
    Unsupported,
}

/// Ordered key-value iterator returned by range scans.
///
/// Must be `Send` because [`moor_common::model::loader::SnapshotExportSession`] is `Send`
/// and holds simultaneous range cursors across relations.
pub(crate) trait KvIter:
    Iterator<Item = Result<(ByteView, ByteView), Error>> + Send
{
}

impl<T> KvIter for T where T: Iterator<Item = Result<(ByteView, ByteView), Error>> + Send {}

/// Point-in-time read-only snapshot across all tables of a [`StorageEngine`].
pub(crate) trait EngineSnapshot: Send + Sync {
    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error>;
    fn range<'a>(&'a self, table: TableId, bounds: KeyRange)
    -> Result<Box<dyn KvIter + 'a>, Error>;
}

/// Ordered byte key-value store with named tables and atomic multi-table commits.
pub(crate) trait StorageEngine: Send + Sync + 'static {
    fn open_table(&self, name: &'static str, options: &TableConfig) -> Result<TableId, Error>;
    fn table_exists(&self, name: &str) -> bool;
    fn table_count(&self) -> usize;

    fn get(&self, table: TableId, key: &[u8]) -> Result<Option<ByteView>, Error>;
    fn range<'a>(&'a self, table: TableId, bounds: KeyRange)
    -> Result<Box<dyn KvIter + 'a>, Error>;

    /// Apply every operation atomically across tables.
    fn commit(&self, ops: &mut dyn Iterator<Item = WriteOp>) -> Result<CommitStats, Error>;

    /// Force committed data to stable storage (checkpoint, shutdown).
    #[allow(dead_code)]
    fn sync(&self) -> Result<(), Error>;

    /// Create a consistent point-in-time snapshot across all tables.
    fn snapshot(&self) -> Result<Box<dyn EngineSnapshot>, Error>;

    /// Current on-disk size in bytes across this engine's files.
    fn disk_bytes(&self) -> u64;

    /// On-disk path(s) owned by this engine, including sidecar files.
    fn storage_paths(&self) -> Vec<PathBuf>;

    /// Point-in-time background maintenance statistics, if the engine reports them.
    fn maintenance_stats(&self) -> Option<StorageMaintenanceStats>;

    /// Lightweight in-memory maintenance activity `(outstanding_flushes, active_compactions)`
    /// for slow-write diagnostics without incurring disk-space queries.
    fn maintenance_activity(&self) -> Option<(usize, usize)> {
        None
    }

    /// Major-compact one table, when supported by the engine.
    fn compact(&self, table: TableId) -> Result<CompactionOutcome, Error>;
}

/// Detect the engine of an existing database at `path`, or return `Ok(None)` for a fresh path.
pub(crate) fn detect_engine(path: &Path) -> Result<Option<EngineKind>, DatabaseOpenError> {
    if !path.exists() {
        return Ok(None);
    }

    let metadata = std::fs::metadata(path).map_err(|error| DatabaseOpenError::Open {
        path: path.to_path_buf(),
        detail: format!("failed to inspect database path: {error}"),
    })?;

    if metadata.is_dir() {
        let mut entries = std::fs::read_dir(path).map_err(|error| DatabaseOpenError::Open {
            path: path.to_path_buf(),
            detail: format!("failed to read database directory: {error}"),
        })?;
        return match entries.next() {
            None => Ok(None),
            Some(Ok(_)) => Ok(Some(EngineKind::Fjall)),
            Some(Err(error)) => Err(DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to inspect database directory entry: {error}"),
            }),
        };
    }

    if metadata.is_file() {
        if metadata.len() == 0 {
            return Ok(None);
        }
        let mut header = [0u8; 16];
        let mut file = File::open(path).map_err(|error| DatabaseOpenError::Open {
            path: path.to_path_buf(),
            detail: format!("failed to open database file: {error}"),
        })?;
        let read = file
            .read(&mut header)
            .map_err(|error| DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!("failed to read database header: {error}"),
            })?;
        if read == SQLITE_HEADER_MAGIC.len() && &header == SQLITE_HEADER_MAGIC {
            return Ok(Some(EngineKind::Sqlite));
        }
        if read >= REDB_HEADER_MAGIC.len()
            && &header[..REDB_HEADER_MAGIC.len()] == REDB_HEADER_MAGIC
        {
            return Ok(Some(EngineKind::Redb));
        }
        return Err(DatabaseOpenError::Open {
            path: path.to_path_buf(),
            detail: "existing file is not a recognized mooR database".to_string(),
        });
    }

    Err(DatabaseOpenError::Open {
        path: path.to_path_buf(),
        detail: "database path is neither a regular file nor a directory".to_string(),
    })
}

/// Open the storage engine at `path`, auto-detecting existing databases and rejecting mismatches.
pub(crate) fn open_engine(
    path: &Path,
    config: &DatabaseConfig,
) -> Result<Arc<dyn StorageEngine>, DatabaseOpenError> {
    let detected = detect_engine(path)?;
    let kind = match (detected, config.engine) {
        (Some(detected), Some(configured)) if detected != configured => {
            return Err(DatabaseOpenError::Open {
                path: path.to_path_buf(),
                detail: format!(
                    "database uses the {detected} storage engine, but configuration requested {configured}"
                ),
            });
        }
        (Some(detected), _) => detected,
        (None, Some(configured)) => configured,
        (None, None) => EngineKind::default(),
    };

    match kind {
        EngineKind::Fjall => {
            #[cfg(feature = "engine-fjall")]
            {
                let engine = fjall::FjallEngine::open(path)?;
                Ok(Arc::new(engine))
            }
            #[cfg(not(feature = "engine-fjall"))]
            {
                Err(DatabaseOpenError::Open {
                    path: path.to_path_buf(),
                    detail:
                        "fjall storage engine is disabled (compile with feature `engine-fjall`)"
                            .to_string(),
                })
            }
        }
        EngineKind::Sqlite => {
            #[cfg(feature = "engine-sqlite")]
            {
                let engine =
                    sqlite::SqliteEngine::open(path, config.sqlite.clone().unwrap_or_default())?;
                Ok(Arc::new(engine))
            }
            #[cfg(not(feature = "engine-sqlite"))]
            {
                Err(DatabaseOpenError::Open {
                    path: path.to_path_buf(),
                    detail:
                        "sqlite storage engine is disabled (compile with feature `engine-sqlite`)"
                            .to_string(),
                })
            }
        }
        EngineKind::Redb => {
            #[cfg(feature = "engine-redb")]
            {
                let engine = redb::RedbEngine::open(path, config.redb.clone().unwrap_or_default())?;
                Ok(Arc::new(engine))
            }
            #[cfg(not(feature = "engine-redb"))]
            {
                Err(DatabaseOpenError::Open {
                    path: path.to_path_buf(),
                    detail: "redb storage engine is disabled (compile with feature `engine-redb`)"
                        .to_string(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DatabaseConfig;

    #[test]
    fn detect_engine_distinguishes_fresh_fjall_sqlite_and_unknown() {
        let dir = tempfile::tempdir().unwrap();
        // Empty directory is fresh
        assert_eq!(detect_engine(dir.path()).unwrap(), None);

        // Non-existent path is fresh
        let missing = dir.path().join("missing.db");
        assert_eq!(detect_engine(&missing).unwrap(), None);

        // Non-empty directory detects as Fjall
        let fjall_dir = dir.path().join("fjall_db");
        std::fs::create_dir(&fjall_dir).unwrap();
        std::fs::write(fjall_dir.join("version"), b"3").unwrap();
        assert_eq!(detect_engine(&fjall_dir).unwrap(), Some(EngineKind::Fjall));

        // Mismatch: existing Fjall dir with Sqlite config
        let sqlite_cfg = DatabaseConfig {
            engine: Some(EngineKind::Sqlite),
            ..Default::default()
        };
        let err = match open_engine(&fjall_dir, &sqlite_cfg) {
            Ok(_) => panic!("expected engine mismatch error"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("fjall"));
        assert!(err.to_string().contains("sqlite"));

        // File with SQLite magic header detects as Sqlite
        let sqlite_file = dir.path().join("world.db");
        std::fs::write(&sqlite_file, b"SQLite format 3\0extra").unwrap();
        assert_eq!(
            detect_engine(&sqlite_file).unwrap(),
            Some(EngineKind::Sqlite)
        );

        // Mismatch: existing SQLite file with Fjall config
        let fjall_cfg = DatabaseConfig {
            engine: Some(EngineKind::Fjall),
            ..Default::default()
        };
        let err = match open_engine(&sqlite_file, &fjall_cfg) {
            Ok(_) => panic!("expected engine mismatch error"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("sqlite"));
        assert!(err.to_string().contains("fjall"));

        // File with redb magic header detects as Redb
        let redb_file = dir.path().join("world.redb");
        let mut redb_bytes = REDB_HEADER_MAGIC.to_vec();
        redb_bytes.extend_from_slice(b"extra-header-bytes");
        std::fs::write(&redb_file, redb_bytes).unwrap();
        assert_eq!(detect_engine(&redb_file).unwrap(), Some(EngineKind::Redb));

        // Unrecognized regular file fails cleanly
        let bogus_file = dir.path().join("bogus.bin");
        std::fs::write(&bogus_file, b"not a database at all").unwrap();
        assert!(detect_engine(&bogus_file).is_err());
    }

    #[test]
    fn database_config_serde_defaults_and_rejects_unknown_fields() {
        let minimal: DatabaseConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(minimal.engine, None);

        let with_engine: DatabaseConfig = serde_json::from_str(
            r#"{"engine": "fjall", "object_verbs": {"max_memtable_size": 1024}}"#,
        )
        .unwrap();
        assert_eq!(with_engine.engine, Some(EngineKind::Fjall));
        assert_eq!(
            with_engine.object_verbs.unwrap().max_memtable_size,
            Some(1024)
        );

        assert!(serde_json::from_str::<DatabaseConfig>(r#"{"unknown_field": 1}"#).is_err());
    }
}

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

use crate::storage::EngineKind;
use serde::{Deserialize, Serialize};

/// Configuration options specific to the SQLite storage engine.
#[derive(Clone, Default, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqliteConfig {
    /// SQLite page size in bytes (applied when creating a new database).
    pub page_size: Option<u32>,
    /// SQLite `PRAGMA cache_size` value (negative = KiB, positive = pages; default: `-65536`).
    pub cache_size: Option<i64>,
    /// SQLite `PRAGMA mmap_size` in bytes (`0` disables mmap; default: `268435456`).
    pub mmap_size: Option<u64>,
}

/// Configuration options specific to the `redb` storage engine.
#[derive(Clone, Default, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedbConfig {
    /// In-memory page cache size in bytes (default: 64 MiB).
    pub cache_size_bytes: Option<usize>,
    /// Whether each commit syncs immediately (`Durability::Immediate`, default: `true`).
    /// When `false`, commits use `Durability::None` and `sync()` flushes durably on
    /// checkpoint/shutdown.
    pub durable_commits: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// Storage engine backend. When omitted (`None`), opening an existing path auto-detects the
    /// engine and creating a new database uses the default engine (`fjall`).
    #[serde(default)]
    pub engine: Option<EngineKind>,
    /// Optional SQLite engine tuning parameters. Ignored when using other engines.
    #[serde(default)]
    pub sqlite: Option<SqliteConfig>,
    /// Optional `redb` engine tuning parameters. Ignored when using other engines.
    #[serde(default)]
    pub redb: Option<RedbConfig>,
    /// Start pageable relations (`object_propvalues`, `object_verbs`) lazily without a full seed
    /// scan. Automatically enabled when `db_cache_mb` or `db_cache_seconds` is non-zero.
    #[serde(default)]
    pub lazy_load: Option<bool>,
    /// Memory budget in MiB for paged relations (`object_propvalues` and `object_verbs`).
    /// `None` or `Some(0)` means unbounded unless `db_cache_seconds` is set.
    #[serde(default)]
    pub db_cache_mb: Option<usize>,
    /// Idle eviction time in seconds for paged relations when `db_cache_mb` is unset/zero.
    /// `None` or `Some(0)` disables idle eviction.
    #[serde(default)]
    pub db_cache_seconds: Option<u64>,
    /// Per-table configurations
    pub object_location: Option<TableConfig>,
    /// Unused legacy field kept for YAML configuration compatibility.
    pub object_contents: Option<TableConfig>,
    pub object_flags: Option<TableConfig>,
    pub object_parent: Option<TableConfig>,
    /// Unused legacy field kept for YAML configuration compatibility.
    pub object_children: Option<TableConfig>,
    pub object_owner: Option<TableConfig>,
    pub object_name: Option<TableConfig>,
    pub object_verbdefs: Option<TableConfig>,
    pub object_verbs: Option<TableConfig>,
    pub object_propdefs: Option<TableConfig>,
    pub object_propvalues: Option<TableConfig>,
    pub object_propflags: Option<TableConfig>,
    pub entity_metadata: Option<TableConfig>,
    pub object_last_move: Option<TableConfig>,
    pub anonymous_object_metadata: Option<TableConfig>,
}

const LARGE_MEMTABLE_SIZE: u64 = 512 * 1024 * 1024; // 512 MiB

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            engine: None,
            sqlite: None,
            redb: None,
            lazy_load: None,
            db_cache_mb: None,
            db_cache_seconds: None,
            object_location: None,
            object_contents: None,
            object_flags: None,
            object_parent: None,
            object_children: None,
            object_owner: None,
            object_name: None,
            object_verbdefs: None,
            // Verbs and propvalues are hot tables under write pressure - larger memtables
            // reduce L0 segment accumulation and fjall backpressure stalls
            object_verbs: Some(TableConfig {
                max_memtable_size: Some(LARGE_MEMTABLE_SIZE),
            }),
            object_propdefs: None,
            object_propvalues: Some(TableConfig {
                max_memtable_size: Some(LARGE_MEMTABLE_SIZE),
            }),
            object_propflags: None,
            entity_metadata: None,
            object_last_move: None,
            anonymous_object_metadata: None,
        }
    }
}

/// Per-table configuration.
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// Fjall memtable size limit in bytes. Ignored by engines without memtables.
    pub max_memtable_size: Option<u64>,
}

impl DatabaseConfig {
    /// Whether pageable relations (`object_propvalues` and `object_verbs`) should start lazily.
    #[must_use]
    pub fn is_lazy_load(&self) -> bool {
        self.lazy_load.unwrap_or(false)
            || self.db_cache_mb.is_some_and(|mb| mb > 0)
            || self.db_cache_seconds.is_some_and(|secs| secs > 0)
    }

    /// Construct a `DatabaseConfig` for tests, honoring `MOOR_TEST_DB_ENGINE`
    /// (`fjall`, `sqlite`, or `redb`) when set in the environment.
    #[must_use]
    pub fn for_test() -> Self {
        let mut config = Self::default();
        if let Ok(value) = std::env::var("MOOR_TEST_DB_ENGINE") {
            match value.to_ascii_lowercase().as_str() {
                "fjall" => config.engine = Some(EngineKind::Fjall),
                "sqlite" => config.engine = Some(EngineKind::Sqlite),
                "redb" => config.engine = Some(EngineKind::Redb),
                other => panic!(
                    "Unsupported MOOR_TEST_DB_ENGINE value {other:?}; expected \"fjall\", \"sqlite\", or \"redb\""
                ),
            }
        }
        config
    }
}

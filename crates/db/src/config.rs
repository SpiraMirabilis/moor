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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// Storage engine backend. When omitted (`None`), opening an existing path auto-detects the
    /// engine and creating a new database uses the default engine (`fjall`).
    #[serde(default)]
    pub engine: Option<EngineKind>,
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

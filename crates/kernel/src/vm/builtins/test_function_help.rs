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

#[cfg(test)]
mod tests {
    use crate::vm::builtins::docs::BUILTIN_DOCS;

    #[test]
    fn test_builtin_docs_generated() {
        assert!(!BUILTIN_DOCS.is_empty(), "BUILTIN_DOCS should not be empty");
    }

    #[test]
    fn test_abs_has_docs() {
        let docs = BUILTIN_DOCS.get("abs");
        assert!(docs.is_some(), "abs builtin should have documentation");

        let lines = docs.unwrap();
        assert!(
            !lines.is_empty(),
            "abs documentation should have at least one line"
        );

        // Check that the first line contains the MOO signature
        assert!(lines[0].contains("abs"), "First line should mention abs");
    }

    #[test]
    fn test_min_has_docs() {
        let docs = BUILTIN_DOCS.get("min");
        assert!(docs.is_some(), "min builtin should have documentation");

        let lines = docs.unwrap();
        assert!(
            !lines.is_empty(),
            "min documentation should have at least one line"
        );
    }

    #[test]
    fn test_schedule_builtins_have_docs() {
        for name in [
            "schedule_at",
            "schedule_every",
            "schedule_stop",
            "schedule_valid",
            "schedule_info",
            "schedules",
            "schedules_for",
        ] {
            let docs = BUILTIN_DOCS.get(name);
            assert!(docs.is_some(), "{name} builtin should have documentation");
            assert!(
                docs.unwrap()[0].contains(name),
                "{name}: first doc line should carry the signature"
            );
        }
    }

    #[test]
    fn test_mysql_builtins_have_docs() {
        for name in [
            "mysql_connect",
            "mysql_close",
            "mysql_status",
            "mysql_query",
            "mysql_execute",
            "mysql_connections",
            "mysql_next_row",
            "mysql_ping",
            "mysql_field_names",
            "mysql_set_options",
            "mysql_escape_string",
        ] {
            let docs = BUILTIN_DOCS.get(name);
            assert!(docs.is_some(), "{name} builtin should have documentation");
            assert!(
                docs.unwrap()[0].contains(name),
                "{name}: first doc line should carry the signature"
            );
        }
    }

    #[test]
    fn test_sqlite_builtins_have_docs() {
        for name in [
            "sqlite_open",
            "sqlite_close",
            "sqlite_handles",
            "sqlite_info",
            "sqlite_status",
            "sqlite_query",
            "sqlite_execute",
            "sqlite_prepare",
            "sqlite_next_row",
            "sqlite_column_names",
            "sqlite_finalize",
            "sqlite_delete",
            "sqlite_last_insert_row_id",
            "sqlite_limit",
            "sqlite_interrupt",
        ] {
            let docs = BUILTIN_DOCS.get(name);
            assert!(docs.is_some(), "{name} builtin should have documentation");
            assert!(
                docs.unwrap()[0].contains(name),
                "{name}: first doc line should carry the signature"
            );
        }
    }

    #[test]
    fn test_nonexistent_builtin() {
        let docs = BUILTIN_DOCS.get("this_builtin_does_not_exist");
        assert!(docs.is_none(), "Non-existent builtin should return None");
    }

    #[test]
    fn test_multiple_builtins_extracted() {
        // Should have extracted docs from multiple files
        assert!(
            BUILTIN_DOCS.len() > 10,
            "Should have docs for many builtins"
        );

        // Check a few from different categories
        assert!(BUILTIN_DOCS.get("abs").is_some()); // bf_num.rs
        assert!(BUILTIN_DOCS.get("length").is_some()); // bf_values.rs
        assert!(BUILTIN_DOCS.get("notify").is_some()); // bf_server.rs
    }
}

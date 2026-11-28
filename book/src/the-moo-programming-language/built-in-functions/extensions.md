### Extensions

The following functions are unique to mooR and not found in original LambdaMOO:

**XML/HTML Content Management:**

- `xml_parse` - Parse a string containing XML into a tree of flyweight objects
- `to_xml` - Convert a tree of flyweight objects into a string containing XML

**Import/Export of Objects:**

- [`load_object`](../../the-system/object-loading.md#loading-objects) - Load an object from objdef
  format with optional conflict detection and resolution options.
- `dump_object` - Takes an object and returns a list of strings representing the object definition
  in objdef format.
- `reload_object` - Replace an existing object with a new objdef definition (wizard-only).
- `parse_objdef_constants` - Parse constants from objdef text into a map.

**Flyweights & Symbols (New Types):**

- `toflyweight` - Build a flyweight from a delegate, slots map, and optional contents list
- `flyslots` - Returns the slots on a given flyweight as a map
- `flycontents` - Returns the contents list from a flyweight
- `flycontentsset` - Returns a copy of the flyweight with replaced contents
- `flyslotset` - Returns a copy of the flyweight with a slot added or updated
- `flyslotremove` - Returns a copy of the flyweight with the given slot removed, if present
- `tosym` - Turns the given value into a Symbol

**Cryptography:**

- `age_generate_keypair` - Generates a new X25519 keypair for use with age encryption
- `age_encrypt` - Encrypts a message using age encryption for one or more recipients, outputs as
  base64
- `age_decrypt` - Decrypts a base64-encoded age-encrypted message using one or more private keys
- `age_passphrase_encrypt` - Encrypts a message using age encryption with a passphrase
- `age_passphrase_decrypt` - Decrypts an age-encrypted message using a passphrase

**Administration:**

- `vm_counters` - Performance counters for profiling VM internals
- `bf_counters` - Performance counters for profiling builtin function performance
- `db_counters` - Performance counters for profiling DB performance
- [`function_help`](server.md#function_help) - Returns runtime documentation for builtin functions
  extracted from compiled code

**Task Management:**

- `active_tasks` - Return information about running non-suspended/non-queued tasks
- [`task_telemetry`](server.md#task_telemetry) - Return scheduler and operating-system telemetry for
  active tasks
- `wait_task` - Causes the current task to wait for a given task id to complete
- `commit` - Immediately commits data, suspends, then resumes (semantically same as `suspend(0)`)
- `rollback` - Immediately rollbacks all mutations to the DB and aborts the current task

**Structured Data Matching and Pathfinding:**

- [`grid_astar`](algorithms.md#grid_astar) - Run A* pathfinding over a tile grid
- [`term_unify`](algorithms.md#term_unify) - Unify one pattern and value
- [`term_substitute`](algorithms.md#term_substitute) - Substitute term variables using a bindings
  map
- [`term_query`](algorithms.md#term_query) - Query supplied facts and positive rules

### Functions Borrowed from ToastStunt

The following functions were originally extensions in ToastStunt that have been incorporated into
mooR:

- `argon2` - Hashing function for secure password storage
- `argon2_verify` - Verifies a password against an Argon2 hash
- `ftime` - Enhanced time formatting (slight differences from ToastStunt implementation)
- `encode_base64` - Encodes a string using Base64 encoding
- `decode_base64` - Decodes a Base64-encoded string
- `slice` - Extracts a portion of a list
- `generate_json` - Converts a MOO value to a JSON string
- `parse_json` - Parses a JSON string into a MOO value
- `ancestors` - Gets a list of all ancestors of an object
- `descendants` - Gets a list of all descendants of an object
- `isa` - Checks if an object is a descendant of a specified ancestor
- `responds_to` - Checks if an object has a specific verb
- `pcre_match` - Enhanced pattern matching using PCRE regular expressions
- `pcre_replace` - Text replacement using PCRE regular expressions

**MySQL / MariaDB Client (borrowed from ToastStunt):**

Enable at runtime with `runtime.enable_mysql: true` (or `--enable-mysql` on `moor` / `moor-daemon`);
disabled by default so `mysql_connect()` raises `E_PERM`. All functions except
`mysql_escape_string()` are wizard-only. `mysql_connect()`, `mysql_query()`, `mysql_execute()`, and
`mysql_ping()` commit the current MOO transaction before talking to the server (like `suspend()`),
so a verb is not atomic across those calls. Auto-allocated handle IDs count down from `#-2` in a
separate namespace from player connection objects (which start at `#-4`).

- `mysql_connect(host, port, user, password, database [, id])` - Opens a connection and returns its
  handle object or an error string
- `mysql_query(conn, query [, params])` - Runs one or more SQL statements, buffering all result sets
  for `mysql_next_row()`
- `mysql_next_row(conn)` - Returns the next buffered row (map or list), advances to the next
  statement's outcome, or returns `0`
- `mysql_execute(conn, query [, params])` - Runs one or more SQL statements and returns all rows of
  the last result set, affected row count, or error string without disturbing a `mysql_query()`
  cursor
- `mysql_field_names(conn)` - Returns the current result set's column names, or `E_NONE`
- `mysql_set_options(conn, options)` - Configures per-connection options (`row-type`,
  `convert-types`, `auto-json`, `json-mode`, `legacy`)
- `mysql_status(conn)` - Returns connection options, timestamps, `server_version`, `busy`, and
  `last_insert_id`
- `mysql_ping(conn)` - Checks whether the connection is alive (`1`, `2` if busy/reading, or `0`)
- `mysql_close(conn [, force])` - Closes a connection (`E_PERM` if busy unless `force` is truthy)
- `mysql_connections()` - Lists open connection handle IDs
- `mysql_escape_string([conn,] text)` - Escapes a string for SQL use (callable by any programmer)

`$server_options` properties: `max_mysql_connections` (default `10`), `mysql_connect_timeout`
(default `10`s), `mysql_read_timeout` / `mysql_write_timeout` (default `0`s),
`default_mysql_options` (map applied to new connections, e.g. `["legacy" -> "yes"]`),
`max_mysql_result_bytes` (default `max_list_value_bytes` ≈ 64 MiB; `0` for unlimited), and
`json_max_parse_depth` (default `1000`).

**SQLite Client (borrowed from ToastStunt):**

Enable at runtime with `runtime.enable_sqlite: true` (or `--enable-sqlite` on `moor` /
`moor-daemon`); disabled by default so `sqlite_open()` and `sqlite_delete()` raise `E_PERM`.
Database files live inside `runtime.sqlite_dir` (`--sqlite-dir`, default `<data_dir>/sqlite`);
`":memory:"` and `""` open in-memory / temporary databases. All 15 functions are wizard-only. All
state-mutating and I/O functions (`sqlite_open`, `sqlite_close`, `sqlite_query`, `sqlite_execute`,
`sqlite_prepare`, `sqlite_next_row`, `sqlite_finalize`, `sqlite_delete`, `sqlite_limit`, and
`sqlite_interrupt`) commit the current MOO transaction before running, so a verb is not atomic
across those calls and optimistic-concurrency retries never double-execute them. `ATTACH`, `DETACH`,
and `VACUUM INTO` are denied by the SQLite authorizer (plain `VACUUM` is allowed), server-owned
database files and their `-wal`/`-shm`/`-journal` sidecars are refused with `E_PERM`, and `REGEXP`
is registered on each connection using Oniguruma Perl syntax.

- `sqlite_open(path [, options [, mode]])` - Opens a database and returns an integer handle;
  `options` is a bitmask of `SQLITE_PARSE_TYPES` (`2`), `SQLITE_PARSE_OBJECTS` (`4`), and
  `SQLITE_SANITIZE_STRINGS` (`8`) (default `6`); `mode` is `"rwc"` (default), `"rw"`, or `"ro"`
- `sqlite_close(handle)` - Closes a handle (`E_PERM` while operations or cursors hold locks)
- `sqlite_handles()` - Lists open handle integers
- `sqlite_info(handle)` / `sqlite_status(handle)` - Returns a map of `path`, `mode`, option flags,
  `locks`, `cursors`, `changes`, `total_changes`, and `last_insert_rowid`
- `sqlite_query(handle, sql [, headers])` - Runs one or more SQL statements through SQLite's text
  interface (returning `{column, value}` pairs when `headers` is truthy), an error string, or
  `E_INVARG` for an invalid handle
- `sqlite_execute(handle, sql, params)` - Executes one SQL statement with positional (`list`) or
  named (`map`, `:name`/`@name`/`$name` or unprefixed) parameters and returns rows by SQLite type
- `sqlite_prepare(handle, sql [, params])` - Prepares one statement as a row-by-row cursor
- `sqlite_next_row(cursor)` - Returns the next row list, `0` after the last row, or an error string
  (finalizing the cursor after the last row or on error)
- `sqlite_column_names(cursor)` - Returns the result column names of a prepared cursor
- `sqlite_finalize(cursor)` - Finalizes a cursor early
- `sqlite_delete(path)` - Deletes a closed database file and its `-wal`, `-shm`, and `-journal`
  sidecars
- `sqlite_last_insert_row_id(handle)` - Returns the rowid of the last `INSERT` on `handle`
- `sqlite_limit(handle, category, value)` - Queries (`value < 0`) or sets a SQLite run-time limit
  (`LIMIT_LENGTH`..`LIMIT_WORKER_THREADS` or `0..11`) and returns the previous value
- `sqlite_interrupt(handle)` - Interrupts a running statement on `handle` (killing a waiting task
  also interrupts its running statement via SQLite's progress handler)

Non-UTF-8 column bytes return `TYPE_BINARY` losslessly across all read paths, and non-finite `REAL`
values (`±Inf`) return as strings (`"Inf"`, `"-Inf"`). `$server_options` properties:
`sqlite_max_handles` (default `20`), `sqlite_max_cursors` (default `64`), `max_list_value_bytes`,
and `max_string_concat`.

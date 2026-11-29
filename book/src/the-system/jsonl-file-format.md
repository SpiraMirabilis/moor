# JSONL Interchange Format Reference (`moo-jsonl` v3)

`moo-jsonl` v3 is a server-neutral, line-oriented JSON Lines (UTF-8, `\n`-delimited) database
interchange format for moving MOO worlds between servers (mooR, ToastStunt, LambdaMOO-family) and
between storage engines.

The formal JSON Schema for this format is located at `crates/jsonl/schema/moo-jsonl-v3.schema.json`.

## Design Principles

1. **No server-specific numbers.** Object flags, verb/property permissions, argument specifiers,
   prepositions, and error codes are represented by name rather than bitmasks or table indexes.
2. **Declared features.** The header lists every optional feature used by the dump so a reader can
   reject or downgrade deterministically before loading objects.
3. **No positional data.** Property slot positions are omitted; properties are keyed by name and
   definer. Optional `contents` and `children` arrays may be emitted as ordering hints. Objects may
   appear in any order (exporters emit deterministic ID order).
4. **Streamable.** Each non-empty line is a single JSON object.
5. **Forward compatibility.** Unknown object keys are ignored; unknown record types and value tags
   are governed by an explicit reader policy.
6. **Quarantined server state.** Server-specific runtime state (such as suspended/forked task
   queues) is placed in an optional `runtime` record tagged with the writing server's name.

## File Structure

A `moo-jsonl` v3 file consists of UTF-8 JSON objects, one per line:

1. Exactly one `header` record on the first line.
2. Zero or more `object` records (one per existing object) and at most one optional `runtime`
   record, in any order between `header` and `end`. The `object` records as a whole must stand alone
   without depending on `runtime` (every WAIF referenced from any `object` record must have its full
   definition in some `object` record, and may also appear in `runtime` under the same dump-local
   `id`). Writers emit regular `object` records before `runtime`, with any task-only anonymous
   `object` records optionally following `runtime`.
3. Exactly one `end` record on the final line.

### Header Record

```json
{
  "t": "header",
  "format": "moo-jsonl",
  "version": 3,
  "source": { "server": "moor", "version": "1.0.0", "dialect": "moor" },
  "features": ["bool", "float", "map", "bytes", "symbol", "flyweight", "uuobjid"],
  "max_object": 1234,
  "players": [{ "obj": 2 }]
}
```

- `format`: must be `"moo-jsonl"`.
- `version`: must be `3`.
- `source`: identifies the writing server (`server`), its version (`version`), and the MOO verb code
  dialect (`dialect`, e.g. `"moor"`, `"toaststunt"`, `"lambdamoo"`).
- `features`: sorted list of feature identifiers used in the file (see
  [Feature Names](#feature-names)).
- `max_object`: highest allocated numbered object ID (`i32`, `-1` when no numbered objects exist).
- `players`: ordered list of player `ObjRef`s. On servers where `players()` order is observable
  (such as ToastStunt), `header.players` determines that order. Exporters should reconcile any
  internal divergence so `header.players` is duplicate-free and matches the exact set of objects
  carrying `"player"` in `object.flags`. Under `on_unsupported = fail`, any duplicate or mismatch is
  an import error; under `on_unsupported = substitute`, readers repair the mismatch (deduplicating,
  dropping nonexistent refs, adding missing `"player"` flags, and keeping/appending remaining
  `"player"` objects in ID order) and count `"player_list_repair"`.

### Object Record

```json
{
  "t": "object",
  "id": { "obj": 5 },
  "name": "Example",
  "flags": ["player", "programmer", "wizard", "read", "write", "fertile"],
  "owner": { "obj": 2 },
  "location": { "obj": -1 },
  "parents": [{ "obj": 1 }],
  "last_move": { "source": { "obj": -1 }, "time": 1700000000 },
  "metadata": { "key": "value" },
  "verbs": [
    {
      "uuid": "550e8400-e29b-41d4-a716-446655440000",
      "names": ["look", "l"],
      "owner": { "obj": 2 },
      "perms": "rxd",
      "args": ["this", "none"],
      "prep": "none",
      "code": ["return this.name;"],
      "code_form": "listing",
      "native": null,
      "metadata": {}
    }
  ],
  "properties": [
    {
      "uuid": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
      "name": "description",
      "owner": { "obj": 2 },
      "perms": "rc",
      "value": "An example object.",
      "metadata": {}
    }
  ],
  "overrides": [
    {
      "definer": { "obj": 1 },
      "name": "aliases",
      "owner": { "obj": 2 },
      "perms": "rc",
      "value": ["Example"],
      "metadata": {}
    }
  ]
}
```

#### Object Fields

- `id`: a live `ObjRef` (`{"obj": N}`, `{"uuobj": S}`, or `{"anon": N}` with `N >= 0`;
  `{"anon": null}` is invalid as an object record `id`).
- `name`: UTF-8 string.
- `flags`: array of zero or more flag names from `"player"`, `"programmer"`, `"wizard"`, `"read"`,
  `"write"`, `"fertile"`, `"anonymous"` (ToastStunt's `FLAG_ANONYMOUS`, controlling whether an
  object may have anonymous children; declared via header feature `"anonymous_flag"`).
- `owner`, `location`: `ObjRef`.
- `parents`: array of parent `ObjRef`s (empty array for parentless objects; multiple entries for
  multi-inheritance servers).
- `contents`, `children` (optional): arrays of `ObjRef`s acting as ordering hints for `x.contents`
  and `children(x)`. `location` and `parents` remain authoritative, with membership following the
  importing server's rules (for example, ToastStunt excludes anonymous objects from `children(x)`):
  entries in a hint that do not belong to that derived set (or duplicates) are ignored with a
  warning, and valid members omitted from the hint are appended in ascending object ID order.
  Readers on servers that do not preserve list order (such as mooR) omit them on export and ignore
  them on import.
- `last_move`: `{"source": ObjRef, "time": i64}` or `null` (or omitted).
- `metadata`: optional JSON object `{S: Value}` mapping case-preserving, case-insensitive `Symbol`
  keys (no case-colliding keys) to JSONL values.

#### Verb Fields

- Verb order in `verbs` is semantically significant and must be preserved.
- `uuid`: optional UUID string. mooR exports and preserves it across mooR-to-JSONL-to-mooR imports;
  non-mooR servers ignore it, and mooR generates a fresh UUID when omitted.
- `names`: array of verb name strings.
- `owner`: `ObjRef`.
- `perms`: string containing any combination of `"r"`, `"w"`, `"x"`, `"d"`.
- `args`: two-element array `[dobj, iobj]`, each one of `"this"`, `"any"`, `"none"`.
- `prep`: `"any"`, `"none"`, or a canonical preposition string (the 15 standard LambdaMOO
  prepositions plus mooR's `"named/called/known as"`).
- `code`: array of source lines (one string per line), or `null` for either a native verb (when
  `native` is non-null) or an unprogrammed verb (when `native` is `null`/omitted, distinct from
  `"code": []`, an empty programmed verb; mooR imports unprogrammed verbs as an empty program).
- `code_form`: `"source"` (as originally written), `"listing"` (decompiled/unparsed from compiled
  bytecode, as mooR always writes), or `null` when `code` is `null`.
- `native`: `{"library": S, "function": S}` for mooR native verbs, or `null`/omitted. A verb has
  either `code` or `native`, not both.
- `metadata`: optional JSON object `{S: Value}`.

#### Property & Override Fields

- `properties` holds definitions owned by this object. `overrides` holds inherited properties where
  this object sets a local `value`, `owner`, `perms`, or `metadata` that differs from the inherited
  baseline:
  - For an object `O` inheriting property `P` defined on ancestor `D` whose own property slot on `D`
    has `(owner_D, perms_D)` (i.e. `D`'s entry in `properties`), the inherited baseline is
    `baseline_perms = perms_D` and `baseline_owner = O.owner` if `perms_D` contains `'c'`, else
    `owner_D`.
  - Writers emit an override iff local `value` is non-clear, `owner != baseline_owner`,
    `perms != baseline_perms`, or local `metadata` is non-empty. Readers initialize inherited slots
    to that same baseline before applying `overrides`.
- `uuid`: optional UUID string on `properties` (preserved by mooR when present).
- `name`: property name string.
- `definer` (on `overrides`): `ObjRef` of the defining object.
- `owner`: `ObjRef` (required on `properties`, optional on `overrides`).
- `perms`: string containing any combination of `"r"`, `"w"`, `"c"`, and mooR's `"o"`
  (`PropFlag::Clobber`). Required on `properties`, optional on `overrides`.
- `value`: optional JSONL value on both `properties` and `overrides`. When omitted, the property is
  clear (inherits on overrides; clear on the definer for `properties`). Explicit `{"none": true}` is
  rejected as a top-level property value.
- `metadata`: optional JSON object `{S: Value}` on both `properties` and `overrides`. An override
  record may carry only `metadata` (with `owner`, `perms`, and `value` omitted).

### Runtime Record (Optional)

```json
{ "t": "runtime", "server": "toaststunt", "version": "2.7.0", "data": {} }
```

May appear at most once between `header` and `end`. All `object` records as a whole must stand alone
without depending on `runtime`: every WAIF referenced from any `object` record (including post-
`runtime` task-only anonymous objects) must have its full definition in some `object` record, and
may also appear in `runtime` under the same dump-local `id`. Writers emit regular `object` records
before `runtime` and may emit task-only anonymous `object` records after `runtime`. Opaque to any
reader whose server name differs; omitted when exporting for another server. Servers that emit both
`runtime` and `object` records share the same dump-local `anon` and `waif` ID namespaces across
both.

### End Record

```json
{ "t": "end", "objects": 42 }
```

`objects` must equal the number of `object` records seen in the stream. Missing `end` records or
count mismatches are errors (truncation detection).

## Values

JSON natives are used where JSON has an unambiguous native representation:

- 64-bit signed integers (`i64`) as JSON integers (readers must preserve full 64-bit precision).
- UTF-8 strings as JSON strings.
- Lists as JSON arrays.
- Booleans as JSON `true` / `false`.

All other MOO values are single-key JSON objects:

| Tag                                                                                                     | Meaning                                                                                                     |
| ------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `{"obj": N}`                                                                                            | Numbered object (`i32`, including `#-1`, `#-2`, `#-3`)                                                      |
| `{"uuobj": S}`                                                                                          | UUID object (`XXXXXX-XXXXXXXXXX`, 22-bit first group `<= 0x3FFFFF`, 40-bit epoch_ms)                        |
| `{"anon": N}` or `{"anon": null}`                                                                       | Anonymous object with dump-local non-negative integer ID `N`, or invalid/recycled anonymous object (`null`) |
| `{"float": N}`                                                                                          | Finite IEEE 754 `f64` (always tagged so `1.0` stays a float; readers accept any JSON number)                |
| `{"err": "E_PERM"}` or `{"err": {"name": S, "msg": S?, "value": V?}}`                                   | Built-in or custom error (custom error names preserve original case)                                        |
| `{"map": [[k, v], ...]}`                                                                                | MOO map (valid map keys exclude only `list`, `map`, and `none`; `bytes`, `bool`, `anon`, etc. are valid)    |
| `{"bytes": "<base64>"}`                                                                                 | Binary value encoded with RFC 4648 standard base64 (`+`, `/`, `=` padding)                                  |
| `{"sym": S}`                                                                                            | mooR symbol                                                                                                 |
| `{"flyweight": {"delegate": ObjRef, "slots": [[S, V], ...], "contents": [V, ...]}}`                     | mooR flyweight                                                                                              |
| `{"lambda": {"source": S, "captured": [[[S, V], ...], ...], "self_var": S?}}`                           | mooR lambda closure                                                                                         |
| `{"waif": {"id": N, "class": ObjRef, "owner": ObjRef, "props": {S: V, ...}}}` or `{"waif": {"ref": N}}` | ToastStunt WAIF definition (name-keyed non-clear local props, dump-local `id`) or shared reference          |
| `{"color": S}`                                                                                          | ToastStunt-fork colour                                                                                      |
| `{"none": true}`                                                                                        | No value (`Variant::None`; disallowed as a top-level property value)                                        |

Notes:

- Non-finite floats (`NaN`, `±Inf`) are an export error. Note that while `serde_json` preserves
  `-0.0`, generic JSON parsers may normalize `-0.0` to `0.0`.
- `{"obj": N}` is bounds-checked to `i32::MIN..=i32::MAX`.
- `{"uuobj": S}` is validated for exact `6-10` uppercase/lowercase hex format and
  `first_group <= 0x3F_FFFF`.
- Map keys are compared with MOO map key semantics (strings are case-insensitive). If a map contains
  duplicate or case-colliding keys (e.g. `"A"` and `"a"`), readers reject the map under
  `on_unsupported = fail`, or keep the last entry and record a `"map_key_collision"` substitution
  under `on_unsupported = substitute`.
- `{"waif": ...}` uses a dump-local non-negative integer `id` shared across `object` and `runtime`
  records; the first occurrence carries `{id, class, owner, props}` and subsequent references to the
  same WAIF carry `{"ref": id}`. Every WAIF referenced by any `object` record must have its full
  definition in some `object` record (and may also appear in `runtime` under the same `id`, which
  the writing server's reader unifies as the same WAIF). Keys in `props` omit the leading `:` (e.g.
  `"foo"` maps to class property `":foo"`). On WAIF-supporting servers, if the WAIF's class has no
  matching property on import, readers fail under `fail` or drop and count `"waif_unknown_prop"`
  under `substitute`. mooR's importer parses both forms and rejects (`fail`) or substitutes `#-1`
  (`substitute`).
- `{"lambda": ...}` stores `captured` as structured JSONL frames `[[[name, value], ...], ...]` so
  values inside closures (anonymous objects, binaries, custom errors with values) round-trip and
  remap identically to ordinary property values.

## Feature Names

| Feature                | Meaning                                                            |
| ---------------------- | ------------------------------------------------------------------ |
| `bool`                 | JSON boolean values                                                |
| `float`                | `{"float": ...}` values                                            |
| `map`                  | `{"map": ...}` values                                              |
| `bytes`                | `{"bytes": ...}` values                                            |
| `symbol`               | `{"sym": ...}` values                                              |
| `flyweight`            | `{"flyweight": ...}` values                                        |
| `lambda`               | `{"lambda": ...}` values                                           |
| `uuobjid`              | `{"uuobj": ...}` object IDs                                        |
| `anon`                 | `{"anon": ...}` anonymous objects (including `{"anon": null}`)     |
| `anonymous_flag`       | Objects carrying `"anonymous"` in `object.flags`                   |
| `custom_errors`        | Non-builtin error names                                            |
| `error_payloads`       | `{"err": {"name", "msg", "value"}}` with non-null `msg` or `value` |
| `native_verbs`         | Verbs with `native` bindings                                       |
| `clobber`              | Property `o` (`PropFlag::Clobber`) permission                      |
| `named_preposition`    | mooR `"named/called/known as"` verb preposition                    |
| `multiple_inheritance` | Objects with more than one parent                                  |
| `waif`                 | `{"waif": ...}` values                                             |
| `color`                | `{"color": ...}` values                                            |

## Reader Policies (`on_unsupported`)

Readers accept `on_unsupported = fail | substitute` (default: `fail`). Under `substitute`, mooR
applies the following conversions and reports a summary by kind and count:

| Feature / Input                                    | mooR `substitute` behaviour                                                                         |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `waif`                                             | `#-1` (`NOTHING`) everywhere (top-level properties, lists, maps)                                    |
| `color`                                            | String of the colour name or hex                                                                    |
| `"anonymous"` object flag (`anonymous_flag`)       | Flag is dropped and counted (`object_flag:anonymous`)                                               |
| `header.players` / `"player"` mismatch             | Repaired by unioning/deduplicating existing players and counted (`player_list_repair`)              |
| Duplicate / case-colliding map keys                | Last entry in stream order wins; collision is counted (`map_key_collision`)                         |
| `multiple_inheritance`                             | Extra parents beyond the first are dropped; overrides whose definer becomes unreachable are dropped |
| `anon` (when `anonymous_objects = false`)          | References become `#-1` (`NOTHING`) and anonymous object records are skipped                        |
| `bool` (when `bool_type = false`)                  | Converted to integer `1` / `0`                                                                      |
| `custom_errors` (when `custom_errors = false`)     | Converted to `E_NONE` with the custom error name in `msg`                                           |
| `native_verbs` (when `allow_native_verbs = false`) | Imported as an empty MOO verb                                                                       |
| `clobber` / `named_preposition`                    | Supported natively in mooR; non-mooR targets drop `o` or downgrade per target policy                |

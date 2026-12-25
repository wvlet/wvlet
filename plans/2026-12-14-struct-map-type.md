# Struct and map values with a static type

Work items: `2026-11-30-wvlet-duckdb-corpus-structs-and-maps-printing-order-and-acce`, `2026-11-30-wvlet-duckdb-corpus-a-list-struct-or-map-cast-to-text-prints`, and `2026-11-29-wvlet-engine-missing-struct-field-reads-null` (goal: Wvlet query correctness). The coordinator chose a static type, the same mechanism as lists ([list element type](2026-12-13-list-element-type.md), #3195), on 2026-12-14.

## Problem

- Structs and maps are both a Scala `Map` of type `PType.AnyT`, and DuckDB treats them differently:

| Query | DuckDB | Engine |
|---|---|---|
| `{'x': 1}::VARCHAR` | `{'x': 1}` | `VectorMap(x -> 1)` |
| `MAP {1: 'a'}::VARCHAR`, `histogram(x)::VARCHAR` | `{1=a}`, keys in order | `HashMap(5 -> 1, 1 -> 1, ...)` |
| `col.hello` of `{'HELLO': 3}` | 3 (struct fields ignore case) | NULL |
| `(MAP {'A': 1}).a` | NULL (map keys are exact) | NULL |
| `s.nokey` of `{a: 1}` | binder error | NULL |
| `a.*` of a struct column | its fields as columns | NULL |
| `typeof({'a': 1})` | `STRUCT(a INTEGER)` | `any` |

- The binder can't use the compiler's types here: `c.expr.dataType` is unknown for `s.payload` and `histogram(...)`.

## Design

- **The types:** `PType.StructT(fields: List[(String, PType)])` and `PType.MapT(key: PType, value: PType)`, parameterized cases like `ListT`. `isNested` covers them. `AnyT` stays the type of values whose kind is unknown.
- **Storage:** none changes. Values stay Scala `Map`s in an `ObjVec`, so struct and map values keep their current runtime shape, and the external rows of `EngineResult` don't change.
- **Where the type comes from:**
  - Struct constructors (`{...}`, `struct_pack`, `row`), map constructors (`MAP {...}`, `map(ks, vs)`, `map_from_entries`), and `histogram` give `StructT`/`MapT`, with field and value types from their arguments (`PType.commonValue` for map keys and values).
  - Casts to STRUCT and MAP shapes (`NestedCasts.Shape`) give the target type.
  - `fromDataType(RecordType(...))` gives `StructT` and `fromDataType(MapType(k, v))` gives `MapT`, and `toDataType` maps back.
  - Parquet struct and map columns get the type of their schema (`ParquetTypes`), and the scan converts their values to the engine's class for each field type: a date to its days, a timestamp to its microseconds, FLOAT to DOUBLE, UBIGINT to DECIMAL. A field whose type the engine lacks is `AnyT`. Top-level list columns stay `AnyT`, as #3195 left them (S5's list typing).
  - Field access on a `StructT` resolves the field at bind time and has the field's type. Element access on a `MapT` has the value type. A list element of `ListT(StructT(...))` keeps its type.
- **Behavior by kind:**
  - Printing: `toStr(v, StructT)` prints `{'x': 1, 'y': 'a\'b'}` and `toStr(v, MapT)` prints `{1=a, 2=NULL}`, with each value printed by its type (dates as dates) and strings quoted by the rules of #3183.
  - Field access on a `StructT` matches names ignoring case, and an unknown field is an error at bind time (`Could not find key`). On a `MapT`, `m['k']` and `m.k` match the key exactly, and a missing key is NULL.
  - `typeof` prints `STRUCT(a INTEGER)` and `MAP(VARCHAR, INTEGER)`.
  - `s.*` of a `StructT` expands to its fields.
  - `histogram` returns its map sorted by key, as DuckDB does.
- **Failing closed:** a value of `AnyT` that is a `Map` at run time has an unknown kind. A text cast of it raises an error instead of printing Scala's text or guessing a kind. Field access on it keeps today's exact lookup, which is right for both kinds when the case matches.
- **Where the new types must be taught** (same places as `ListT` in #3195): `isNested` checks, the distributed fragment codec (`FragmentTags` gets parameterized tags), spill (`SpillBlocks` treats them as `AnyT`), the L-Store catalog (stores them as `any`, so its format doesn't change), the data file writers, and the test oracles (`DifferentialRunner.engineClass`, the corpus runner).

## Not in scope

- UNION, and STRUCT/MAP values of JSON (S5 owns JSON).
- Arithmetic on fields whose type is still `AnyT`, such as fields of text sources: those sources get typed in a later step if needed.

## Hot paths and measurement

- No kernel changes: vectors, batches, and operators don't look at nested types, and values stay `ObjVec`.
- Type checks run at plan time. Printing by type runs only on output.
- The scan path changes for Parquet struct and map columns only: their values are converted per row by type, as `normalize` already walks them. One TPC-H SF10 A/B on a Spark under `flock ~/wvlet-bench.lock` checks that, since TPC-H has no nested columns and should not move.

## Steps (one PR each)

1. Add `StructT` and `MapT` with `isNested`, the DataType mapping, codec, spill, catalog, and writer cases. Constructors, casts, and Parquet columns give them. Printing and `typeof` use them, and a text cast of an untyped `Map` fails closed. Tests compare with DuckDB. Removes the "a list, struct or map cast to text" entries that then match.
2. Field access by kind: case-insensitive struct fields, an error for unknown struct fields (closes the missing-struct-field item), exact map keys, `s.*` expansion, and the field's type for the result. Removes the "structs and maps" entries that then match.
3. Compare struct and map classes in the corpus runner, and refresh the "column types of nested elements" entries that then compare.

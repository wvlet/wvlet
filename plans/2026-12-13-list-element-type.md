# List values with a static element type

Work item: `2026-12-13-wvlet-list-element-type` (goal: Wvlet query correctness). The user decided on 2026-12-13 that list values get a static element type.

## Problem

- The engine's `PType` has no list type. Lists, maps and structs are all `PType.AnyT` holding Scala collections, so a list's element type is lost after binding.
- **Wrong rows:** `[date '1970-01-02']` prints `[1]`, because a date is an Int of days. Timestamps print as microseconds, and `typeof([1])` is `any`.
- **Wrong results instead of errors:** `list_extract` and `list_distinct` over a non-list, and `list_concat` over mismatched element types, give results where DuckDB raises an error.
- **A side channel:** `Binder.listElementType` (Binder.scala:389-459) works out an element type at plan time for UNNEST and list casts. For a folded constant it reads the runtime class of each element, so `[date ...]` becomes `Int32` there too.

## Design

- **The type:** add `PType.ListT(element: PType)`, a parameterized case like `Decimal`. `AnyT` stays the type of maps, structs, values of type any, and lists whose element type is unknown (Parquet groups, `list` over `AnyT` arguments).
- **Storage:** none changes. `ObjVec` already carries its `ptype`, and `VecBuilder` routes unknown types to `ObjBuilder`.
- **Where the type comes from:**
  - Step 1 types the list constructors (`[..]`, `ARRAY[..]`, `list_value`), list casts, and `concat`/`repeat` of lists of one type. Lists from `array_agg`/`list`, `string_split`, `regexp_split_to_array`, `regexp_extract_all`, `range`/`generate_series`, and the list functions (`list_distinct`, `list_sort`, `list_slice`, `list_concat`, `list_filter`, `list_transform`) stay `AnyT` until step 2.
  - The element type of a constructor is `PType.commonValue` of the element types, which follows the same rules as CASE and VALUES.
  - `listElementType` reads a `ListT`'s element type and keeps its runtime-class guess only for `AnyT` lists. Element access (`l[i]`) returns the element type instead of `AnyT`.
  - Every producer of a `ListT(e)` holds elements of `e`'s class: constructors and casts convert them, and lists of numbers widen (`int[]` beside `bigint[]` is `bigint[]`) by casting each element.
- **DataType mapping:** `fromDataType(ArrayType(e))` gives `ListT(fromDataType(e))`, so Parquet lists of known element type are typed too, and `toDataType` gives `ArrayType`. `typeof` prints DuckDB's `INTEGER[]`, as for other types.
- **Printing:** `toStr(v, ListT(e))`, `toExternal` and the JSON/CSV writers format each element with `e`, so dates and timestamps print as dates and timestamps. `toStr(v)` without a type keeps the DuckDB-style text of #3183.
- **Failing closed:**
  - A list function over an argument whose type is known not to be a list raises `INVALID_ARGUMENT`, as DuckDB's binder does.
  - `list_concat` over two `ListT`s with no common element type raises an error. An `AnyT` argument keeps today's runtime path, since it may be a list at run time.
  - A list cast from `ListT(e)` casts each element from `e`, which removes the "unknown element type" error for typed lists. It stays for `AnyT`.
- **Where `ListT` must be taught** (from a survey of engine main):
  - 23 `== AnyT` / `!= AnyT` checks and 8 `case PType.AnyT` matches. Each becomes "AnyT or ListT" where it means "a nested value". A helper `PType.isNested` keeps these one-liners.
  - The distributed fragment codec: `FragmentTags` gets a parameterized tag like `TDecimal`. The L-Store catalog keeps storing lists as `any`, so its format doesn't change; a column read back from it is `AnyT`.
  - Spill: `SpillBlocks` treats `ListT` as it treats `AnyT` today.
  - Test oracles: `DifferentialRunner.engineClass` maps `ListT` to DuckDB's `T[]`. The corpus runner keeps accepting a typed list where DuckDB's column is nested until step 3 compares element classes.

## Not in scope

- Maps and structs stay `AnyT`. They would get their own `MapT`/`StructT` the same way, in a later item, after this lands.
- Text casts to `LIST` (`'[1, 2]'::int[]`) stay unchanged. They are a separate corpus cause (77 entries).

## Hot paths and measurement

- No kernel changes: vectors, batches and operators don't look at element types, and list values stay `ObjVec`.
- Type checks run at plan time, not per row. Element-aware printing runs only on output.
- No Spark A/B is planned. If a review finds a per-row change, one SF10 run goes on spark1 under `flock ~/wvlet-bench.lock`.

## Steps (one PR each)

1. Add `ListT`, `isNested`, and the codec, catalog and spill cases. Constructors and casts give `ListT`, and printing uses the element type. Tests compare with DuckDB: dates and timestamps in lists, UNNEST of typed lists, list casts, set operations.
2. Type the other list producers, then fail closed: list functions over non-lists and `list_concat` with mismatched element types, and remove their corpus entries. This also unblocks `2026-11-29-wvlet-correctness-dates-in-list-constants`.
3. Compare list element classes in the corpus runner, and refresh the "column types of nested elements" known entries that then compare.

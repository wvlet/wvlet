# Type SQL `timestamp '...'` literals as TIMESTAMP

## Goals

- On the wvlet engine, `cast(l_shipdate as timestamp) in (timestamp '1996-01-02 00:00:00', ...)` and `d < timestamp '...'` get scan filters through `unwrap_date_casts` (#2919, #2946), as the same queries with Wvlet `'...':timestamp` literals already do.
- SQL `timestamp '...'` literals mean what they mean in DuckDB and Trino: a plain TIMESTAMP.
- Decide item 2 of #2946's limitations (NOT IN as a scan filter): no-go, reasons below.

## Background

- `SqlParser` builds `timestamp '...'` and `time '...'` literals with `withTimeZone = true` since #1226, which added the syntax. Nothing in the PR depends on the zone; the Wvlet form (`'...':timestamp`) and `cast(... as timestamp)` are already plain.
- DuckDB (checked): `typeof(TIMESTAMP '2020-01-01 00:00:00')` is `TIMESTAMP`, `TIMESTAMPTZ '...'` is `TIMESTAMP WITH TIME ZONE`, and `TIMESTAMP '2020-01-01 00:00:00+09'` drops the zone (`2020-01-01 00:00:00`). Trino's `TIMESTAMP '...'` without a zone suffix is `timestamp(3)` too.
- The engine binds the literal from its DataType, so it becomes TIMESTAMPTZ and a date/timestamp column compared with it is cast to TIMESTAMPTZ. `unwrap_date_casts` only matches a cast to TIMESTAMP, so the scan gets no filter.
- Generated SQL doesn't change: the literal prints as `timestamp '...'` from its type name, which has no zone. What changes is the type the typer and engine see.
- The generated conformance suite records this as a known difference (`KnownDifferences` entry "a timestamp literal is a timestamp", work item `2026-11-29-wvlet-correctness-sql-timestamp-literal-type`): the engine prints `timestamptz: (2024-02-29 12:00:00+00)` where DuckDB prints `timestamp: (2024-02-29 12:00:00)`, and the query generator writes `cast('...' as timestamp)` instead of the literal to avoid it.
- Federation doesn't push any `GenericLiteral` (`FragmentPortability.literal` accepts only null, boolean, number and string literals), so pushdown doesn't change.

## Design

Lane: Standard — changes the type of a SQL literal in the compiler, which the typer, engine and federation see; the launch asked for the normal design gate.

- `SqlParser` builds `timestamp '...'` with `withTimeZone = false`, a plain bug fix with no optimizer toggle: it is the literal's meaning, not a plan rewrite, and the old type gave answers that differ from DuckDB (an offset suffix shifted the value).
- `time '...'` gets the same fix (DuckDB and Trino type it as TIME). The engine still rejects TIME, so only the compiler sees it.
- `timestamptz '...'` keeps its zone (it goes through `DataType.parse`); only the bare keyword changes.
- Engine effects, all toward DuckDB:
  - The in-list and comparison above unwrap to `l_shipdate in (dates)` and reach the scan under the existing `unwrap_date_casts` toggle.
  - A selected literal prints as a plain timestamp (no `+00`).
  - `timestamp '...' at time zone 'X'` now reads the literal as wall-clock time in X and returns TIMESTAMPTZ, as DuckDB does, instead of converting an instant to local time.
- Remove the known-difference entry and the generator's `cast` workaround, closing that work item.
- Federation pushdown of timestamp literals stays out of scope: it needs a `FragmentPortability` change with its own `FragmentSqlTest` cases.
- Tests: parser type of both literals, engine scan filters for `in` and `<` with SQL timestamp literals (toggle on/off, rows equal), and DuckDB comparisons for the offset suffix and `at time zone`. Run the engine suite (including the generated conformance suite and `EngineTimestampRowGroupPruningTest`), langJVM tests and the spec runners.

### Item 2: NOT IN scan filter — no-go

- uni's `ParquetFilter` has no negation or `!=`; a NOT IN would have to be the gaps between sorted values, `x < v1 or (x > v1 and x < v2) or ... or x > vn` (integers, dates, timestamps only; none with a `null` in the list).
- Row-group pruning: a group is skipped only when its min = max and that value is in the list, i.e. a column constant within the group. That is a partition-like column, where a scan over a partitioned layout already skips by partition values.
- Row filtering: NOT IN usually keeps most rows, so filtering rows in the source saves little decoding, and uni evaluates the OR chain per row (an IN-list OR chain was already slower than the engine's filter, #2442).
- No TPC-H or TPC-DS query has a NOT IN over literals (TPC-H q16's is a subquery), so nothing measurable improves. Dropped; recorded in the PR description.

## Alternatives and Why Not?

- **Teach `unwrap_date_casts` to unwrap casts to TIMESTAMPTZ.** Keeps a literal type DuckDB doesn't have, and the cast to TIMESTAMPTZ depends on the session time zone, so the unwrap would need a zone-aware day boundary.
- **Fix only in the engine Binder (bind the literal as TIMESTAMP).** The typer would still see a zoned type and disagree with the engine.

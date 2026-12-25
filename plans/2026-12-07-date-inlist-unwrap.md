# Unwrap date casts in in-lists

## Goals

- On the wvlet engine, `d in (<timestamp values>)` for a date column `d` filters the scan on `d`, as `d op <timestamp>` and `between` already do since #2919.
- Queries such as `d_date in (date '2024-01-01' + interval '1' day, ...)` regain scan filters and row-group pruning they lose today because the list values are TIMESTAMP.

## Background

- #2919 made `date ± duration` a TIMESTAMP (DuckDB semantics), so a date column compared with such values binds as `cast(d as timestamp)`.
- `unwrap_date_casts` (`BoundExprSimplifier.unwrapDateCompare`) removes that cast for comparisons; in-lists go through `unwrapInList`, which only unwraps lossless integral casts under `unwrap_casts`.
- A cast column is opaque to scan filters, so the in-list runs as a row-by-row cast and probe.

## Design

- Lane: Standard — new optimizer behaviour on a filter path; the launch asked for the normal design gate.
- `cast(d as timestamp) [not] in (ts values)` binds as `d [not] in (date values)`:
  - A midnight timestamp maps to its day.
  - A timestamp off midnight can never equal a date, so it is dropped from the list; for `not in` it is always "not equal", so dropping it keeps the result too.
  - A `null` in the list (`hasNull`) is kept as is, so NULL semantics of `in`/`not in` do not change.
  - If every value would be dropped, the list stays cast: the engine's empty `InList` (from an empty subquery) is FALSE for a NULL `d` too, while the original is NULL.
- Gated by the existing `unwrap_date_casts` toggle (same rewrite family, one switch to turn off date unwrapping); it reuses that toggle's `EngineOptimizerToggleTest` entry.
- Tests: scan filters with the toggle on/off and equal rows, midnight/off-midnight/null mixes with `in` and `not in`, and rows compared with DuckDB.

## Alternatives and Why Not?

- New toggle `unwrap_date_in_lists`: one more name in `OptimizerOptionsTest` and the toggle test for a rewrite that shares the semantics and the code of `unwrap_date_casts`.
- Keep off-midnight values cast (no unwrap when any value is off midnight): loses the filter for no correctness gain.

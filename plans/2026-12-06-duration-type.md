# Rename Wvlet's `interval` type to `duration`

## Goals

- SQL's `interval` is a length of time, not a range; Wvlet calls it `duration`.
- Free the name `interval` for the generic `interval[A]` trait ([start, end) ranges) that #2906 adds next.
- Generated SQL keeps emitting `INTERVAL` for every dialect; `.sql` inputs keep SQL syntax.

## Background

- Wvlet writes a length of time as a typed string literal, `'7 days':interval`, which parses as `GenericLiteral(GenericType("interval"))` and prints as `interval '7 days'` in SQL.
- The same `DataType.parse(String)` reads engine type names (DuckDB/Trino/Snowflake/Hive catalogs, JDBC result metadata), so `INTERVAL` columns show up as type `interval` today.
- `DataType.IntervalDayTimeType` and the `interval` entry of `knownTypeNames` are the only model-level traces; `IntervalDayTimeType` has no users.
- The generated DuckDB/Trino stdlib catalogs (`wvlet-stdlib/module/standard/{duckdb,trino}/functions.wv`) declare `interval` parameter and return types.
- Flow config already has unit-suffixed duration literals (`30s`, `1h`) for timeouts; they are unrelated to SQL values and stay as they are.

## Design

- Lane: Standard, pre-approved — the user approved every decision on 2026-12-06 (rename everywhere, no compatibility path, SQL output unchanged).
- New primitive `DataType.DurationType` named `duration`; its `sqlExpr` is `interval`, so casts and typed literals still emit `INTERVAL`.
- Wvlet literal: `'7 days':duration` (the existing `'value':type` literal syntax, renamed). The engine binds it to its interval value, so the documented form runs on the default engine too.
- Engine and SQL type names: `INTERVAL` (any case, also `interval day to second`-style names from Trino) read from catalogs, JDBC metadata, or `.sql` sources maps to `DurationType`, so schemas print `duration`.
- Wvlet sources: `interval` is no longer a known type name; no warning, no alias. `IntervalDayTimeType` is removed.
- `WvletGenerator` (SQL → Wvlet) prints SQL interval literals as `'…':duration`.
- Regenerate the stdlib catalogs and docs page; update `website/docs`, `for-ai-agents.md`, and the bundled skill wherever `interval` is a Wvlet type or Wvlet example code uses SQL `interval '…'`.
- Tests: type parsing (Wvlet vs SQL names), SQL generation of `'1 day':duration` per dialect, and engine evaluation of a duration literal.

## Alternatives and Why Not?

- `duration '7 days'` prefix literal: a new keyword-style form; the `'value':type` form already exists and needs no grammar change.
- Unit-suffixed `7d` in expressions: clashes with identifiers and leaves months/years out; can come later.

## Revision (2026-12-06): unify with the units `duration`

- Review found `trait duration` in `wvlet-stdlib/module/standard/units.wv` (elapsed time as double seconds; `.millis`, `.seconds`, `to_duration`, `.to_minutes`, `.pretty`).
- User decision: unify `duration` on SQL INTERVAL, split into PRs: (1) engine interval values (session `engine-interval-values`, worktree `.claude/worktrees/hidden-mapping-planck`), (2) this PR moves the units trait onto INTERVAL, (3) #2906.
- Units are documented for the wvlet engine, DuckDB, and Trino only; the engine-neutral defs keep double seconds, and no `in snowflake` / `in hive` variants are added (they need a Snowflake account run).
- A duration no longer compares to a plain number: `elapsed > 1` becomes `elapsed > 1.seconds`.

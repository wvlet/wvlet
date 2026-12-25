# Duration follow-ups: engine `date + duration` type, units on Snowflake/Hive

## Goals

- Make `date ± duration` on the wvlet engine return what DuckDB returns (TIMESTAMP), so results and column types match across engines and `EngineDurationTest` can cover dates.
- Make stdlib units (`.seconds`, `to_duration`, `.to_minutes`, `.pretty`) either work on Snowflake and Hive or be documented as unsupported there.

## Background

- The engine's `Binder.addInterval` keeps DATE for a constant interval with no sub-day part: whole days, and also months and years (`date '1994-01-01' + interval '1' year`). A per-row interval already gives TIMESTAMP. DuckDB always gives TIMESTAMP, and Trino gives DATE. The engine's conformance oracle is DuckDB.
- `spec/sql/tpc-h` filters date columns with that form (q1 `l_shipdate <= date '1998-12-01' - interval '90' day`; q10/q12/q14/q15 month and year). Today the bound folds to a DATE literal, so scan filters and pruning apply to the date column. With a TIMESTAMP bound, `Binder.compare` casts the column to TIMESTAMP, and `unwrap_casts` only unwraps integer/decimal casts (`BoundExprSimplifier.isLossless`), so those filters would stop pushing down. The `.wv` TPC suites behind the golden plans use precomputed date literals, so golden plans won't show this.
- Snowflake today gets Trino SQL for units: the units functions have no `in snowflake` variant, so Snowflake falls back to another engine's variant (`spec/snowflake-sql/stdlib_units.sql` has Trino's `to_milliseconds` and `interval '0.001' second * …`). Snowflake has no `to_milliseconds`, so `.to_minutes` and friends likely fail there. Hive takes the same fallback.
- Snowflake added INTERVAL DAY TO SECOND columns in Nov 2025, still Preview. Its docs limit casts from multi-field intervals to numbers, which `to_seconds` and `pretty` need. Adding an `in snowflake` variant needs a `SnowflakeStdLibSpec` run on a real account (design/stdlib.md).
- Hive has `interval_day_time` in expressions (`interval (expr) second`) but no way to read one back as a number, and the repo has no Hive runner.

## Design

- Lane: Standard. It changes a result type users see on the engine and touches engine planning.
- One PR for the engine fix and the Snowflake/Hive outcome. If Snowflake variants are wanted, they ship in a second PR after an account run (question on the card).
- Engine: `date ± constant duration` returns TIMESTAMP for every constant interval (days, months, years), like DuckDB. The type change gets no toggle: it fixes a wrong result type, and a toggle would keep the wrong type reachable.
- Keep date filters pushing down with a new toggle, `unwrap_date_casts` (listed in `OptimizerOptionsTest`). It unwraps `cast(date_col as timestamp) op timestamp_literal` into `date_col op date_literal`. A literal that isn't midnight rounds like the existing decimal rounding: floor for `>`/`<=`, ceil for `>=`/`<`, and `=` stays cast. A separate toggle keeps `unwrap_casts` off-runs comparable to today.
- Tests: `EngineDurationTest` adds `date ± duration` cases against DuckDB (days, months, years, hours). A plan test checks that `date_col < date '…' + interval '1' year` still filters the scan on the DATE column, with the toggle on and off.
- Snowflake/Hive (recommended unless you can run the Snowflake specs): keep units documented as wvlet engine/DuckDB/Trino only. Add a Snowflake/Hive note to `website/docs/syntax/stdlib.md` and to the `units.wv` header, and fix the header's claim that other engines use plain seconds.

## Alternatives and Why Not?

- Keep DATE for date-only intervals (Trino's rule): the engine would keep disagreeing with DuckDB and with its own per-row path.
- Reuse `unwrap_casts` for the date unwrap: turning it off for an A/B would also turn off the numeric unwraps.
- Snowflake variants on the Preview INTERVAL type now: needs an account run, and `to_*`/`pretty` may have no supported cast back to a number.
- Engine-neutral seconds defs for `to_duration` so Snowflake gets numbers: a duration would mean different things per engine, which #2907 removed.
- Hive variants with `interval (expr) second`: untestable here, and `to_*`/`pretty` have no way back to a number.

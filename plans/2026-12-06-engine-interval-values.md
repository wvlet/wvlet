# Engine INTERVAL values

## Goals

- Let an interval (Wvlet's future `duration`) flow through engine columns as a value, so #2907 can move the stdlib units trait (`.seconds`, `.days`, `to_duration`) from double seconds onto SQL INTERVAL and get the same answers on the engine and DuckDB.
- Match DuckDB (duckdb_jdbc 2.0.1) for every operation in scope, checked through EngineConformance.

## Background

- Today the engine knows `Interval(months, micros)` only as a constant (or a per-row `interval(n) unit` call) folded into date/timestamp arithmetic; its type is `PType.AnyT`, it prints as `N seconds`, and nothing compares, orders, groups, or casts it.
- DuckDB stores an interval as three fields, months, days, micros, and keeps them as written: `interval '36 hours'` prints `36:00:00`, `'1 day'` prints `1 day`, `'1 day' + '30 hours'` prints `1 day 30:00:00`.
- DuckDB compares, orders, and groups intervals after normalizing (micros carry into days at 24 h, days into months at 30): `'1 month' = '30 days' = '720 hours'`, and grouping them yields one group shown as the first value seen.
- Facts probed with duckdb_jdbc that shape the design:
  - `to_seconds(1.5)` → `00:00:01.5`; `to_milliseconds`, `to_microseconds` likewise; `n * interval` and `interval / n` spill fractional months into days (30) and days into micros (`'1 month' * 1.5` → `1 month 15 days`, `'1 day' / 7` → `03:25:42.857143`).
  - `min`/`max`/`avg` work; **`sum(INTERVAL)` is a binder error in DuckDB**.
  - `epoch(interval)` is a double; a month counts as 30 days but a whole year as 365.25 days (`epoch('1 year')` = 31557600).
  - `timestamp - timestamp` is an interval with days split out (`59 days 23:00:00`); `date - date` stays a BIGINT.
  - `date ± interval` returns TIMESTAMP in DuckDB; the engine returns DATE for a constant interval of whole days (a per-row interval already gives TIMESTAMP).

## Design

- **Lane: Standard** — new value semantics in the engine (a new physical type), visible in query results.
- One new physical type, `PType.IntervalT`, held in `ObjVec` as an `Interval(months, days, micros)` value. Intervals are rare in hot loops, so no packed vector yet.
- Main has no plain interval DataType (only `IntervalDayTimeType`; `DurationType` comes with #2907): `fromDataType` maps any type named `interval` to `IntervalT`, and `toDataType` returns that same `interval` type; #2907 retargets it to `DurationType`.
- `Interval` gains a `days` field and keeps structural equality (fields as written), so constants `'1 month'` and `'30 days'` stay distinct in plans and print as written.
- Value comparison uses DuckDB's normalized form through explicit `Interval` cases in `ValueOps.compare` and in the engine's group/hash/distinct key paths, so `=`, `<`, `order by`, `min`/`max`, `distinct`, `group by`, and join keys follow DuckDB.
- Operations added, each matched against DuckDB:
  - producers: interval literals and `'…'::interval` casts (DuckDB's text forms incl. `HH:MM:SS.f`, `1h`, `1.5 days`), `to_seconds`/`to_milliseconds`/`to_microseconds` and friends, `timestamp - timestamp`;
  - arithmetic: interval ± interval, unary minus, interval × number, interval ÷ number (DuckDB's carry rules, division by zero errors);
  - date/timestamp ± an interval column (already works for constants);
  - `epoch(interval)` to double seconds, `avg`, `min`, `max`; parallel `avg` splits into an interval-sum partial plus a count (the partial is internal; a user `sum(interval)` stays an error);
  - casts to varchar and the result text in DuckDB's format (`00:00:01.5`, `1 day`, `2 months 3 days 04:00:00`, `-1 day 02:00:00`).
- `sum(interval)` follows DuckDB and stays an error; #2907 can sum `epoch(x)` and convert back with `to_seconds`.
- New engine function names (`to_seconds`, `to_milliseconds`, `to_microseconds`, `epoch`, …) go into the regenerated `EngineFunctionNames`, with the coverage checks rerun.
- Conformance compares intervals as tagged DuckDB text on both sides (JDBC value rendered to DuckDB's format vs the engine's formatter).
- Not an optimization, so no `Optimization` toggle; shared unit tests (parsing, text, normalization, carry rules) also run on engineJS, and a JVM conformance test covers the queries against DuckDB.
- Out of scope: Parquet read/write of INTERVAL columns (a clear error), the units stdlib rewrite and the DataType rename (#2907), Snowflake/Hive.

## Alternatives and Why Not?

- Keep two fields `(months, micros)` with days folded into micros: cheaper, but `'1 day'` would print `24:00:00` and conformance would fail on every day interval.
- Store intervals as a fixed-width triple vector: faster, but no workload needs it yet; `ObjVec` keeps the change small and can be swapped later behind the PType.
- Fix `date + interval` → TIMESTAMP here: deferred to a follow-up, since it is not cheap: folding `date '…' - interval '90' day` to a TIMESTAMP constant makes TPC-H date filters compare as timestamps, which changes golden plans and row-group pruning and needs a paired rewrite to stay fast.

## Open questions

- `.nanos` / `to_nanos` in the units trait: INTERVAL holds microseconds (as in DuckDB), so `1.nanos` would become 0 after #2907. Accept microsecond precision for durations, or keep sub-microsecond units on double in #2907?

- Nanos (user, 2026-12-06): accept microsecond precision for durations; #2907 documents that `.nanos` rounds.

# FLOAT as a rounded DOUBLE, typed by the compiler

Item: `2026-11-30-wvlet-correctness-a-cast-to-float-isn-t-rounded-to-32-bits-o`. Rule 1: DuckDB, PostgreSQL, and Trino round REAL / FLOAT to 32 bits. The coordinator's decision (2026-12-13): use doubles rounded with `.toFloat` wherever a value enters a FLOAT column, make FLOAT the typer's common type for FLOAT with a decimal or an integer, and escalate only if a physical FLOAT type turns out to be needed. The DuckDB evidence is in `plans/2026-12-12-engine-float32.md`, on the snappy-float worktree.

## Why no engine type is needed

The earlier note assumed that the binder sees only `PType`, where FLOAT is `Float64`. The binder actually binds the compiler's typed expressions, and the typer keeps `FloatType` through VALUES, subqueries, MIN, and COALESCE. The probe `FloatTypeProbeTest` shows `f * 3`, `min(f)`, and `coalesce(f, 0.1)` typed `float`, and `t(f:float)` for a VALUES alias. So `e.dataType == FloatType` is the tag, and storage stays `DoubleVec`.

## Changes

- **Typer**: FLOAT with DECIMAL is FLOAT in both orders. `f + 0.1` is `decimal(2,1)` today, while DuckDB gives FLOAT. FLOAT with DOUBLE stays DOUBLE.
- **Binder**: an expression whose `dataType` is FLOAT is rounded to 32 bits by `RoundFloat(child)`, which applies `x.toFloat.toDouble` per row. This covers arithmetic, casts, MIN, MAX, COALESCE, CASE, round, and abs. Column references and nodes already rounded aren't wrapped. Constants fold.
- **Comparisons**: in `f = 0.1` (FLOAT with a decimal or an integer), the other side is rounded too, as DuckDB casts the literal to FLOAT. FLOAT with DOUBLE compares the exact values.
- **Text**: `cast(f as varchar)` prints the shortest digits of the float (`Float.toString` rules, DuckDB's format), not those of the double.
- **typeof** gives `FLOAT`.
- SUM and AVG of FLOAT stay DOUBLE over the exact 32-bit values, which matches DuckDB (0.30000000447034836).

## Fallback

When the typer can't type an expression (`UnknownType`), it stays DOUBLE, as today. Parquet FLOAT columns already read exact 32-bit values. Whether the typer types them FLOAT is checked during the work, and if not, they keep today's behavior.

## Toggle and benchmark

This adds no plan choice and doesn't touch the DOUBLE kernels: `RoundFloat` appears only over FLOAT-typed expressions, and TPC-H and TPC-DS have none. So there is no toggle. The golden plans must not change, and they are the check.

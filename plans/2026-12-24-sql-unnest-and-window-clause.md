# SQL: unnest in a select list, and WINDOW w AS (...)

## Goals
- `select id, unnest(l) from t` and `select sum(x) over w from t window w as (...)` run on the Wvlet engine with DuckDB's rows.

## Background
- The engine already plans `unnest` as a select item, for flow queries. Only the SQL parser rejects it.
- The SQL parser has a `WINDOW` token but no grammar rule for the clause.

## Design
- Lane: Express. The direction is pre-approved by the goal's second auto-goal run, and no always-gate area is touched.
- `unnest(` starts an expression, as `left(` and `right(` do.
- The parser replaces each `over w` with the window's definition, so the engine and every SQL target see an ordinary window.
- DuckDB's rules for a window that extends another one apply, and what DuckDB rejects is rejected.

## Alternatives and Why Not?
- Keep named windows in the plan and print a WINDOW clause: every pass would need to know them, and Snowflake has no such clause.

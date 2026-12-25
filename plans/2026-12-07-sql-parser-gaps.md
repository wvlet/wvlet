# SQL parser gaps and attachComments cost

## Goals

- Accept the common Trino statements that Wvlet's SqlParser rejects since #2629, without going back to silently dropping text.
- Remove the parse-time cost of comment attachment, which dominates SqlParser.parse in ParserBench.

## Background

- #2629 (2026-11-28) made leftover tokens a syntax error. Before it, the parser stopped at the first unknown token and dropped the rest, so these statements "parsed" with a part missing:
  - CTAS `... WITH NO DATA` created the table with data.
  - `INSERT INTO t (q1) UNION ALL (q2)` inserted only `q1`.
  - `DROP SCHEMA s RESTRICT`, `SHOW TABLES FROM s LIKE 'p'` lost the modifier and the filter.
- These new syntax errors are not a regression in what runs correctly. They are gaps that #2629 made visible.
- Separate older gaps: `INSERT INTO t ((q1) UNION ALL (q2))` reads the outer `(` as a column list; `LIMIT ALL`; the frame shorthand `ROWS n PRECEDING`; a `\u001a` byte inside a string literal ends the scan, because the scanner uses that char as its end-of-input marker.
- `attachComments` (SqlParser and WvletParser) collects every node, then sorts them all by a boxed `(start, -end)` tuple, on every parse, even when the source has no comments. `collectAllNodes` also copies child lists at each level, so deep trees cost more than linear.

## Design

Lane: Standard, direction approved by the user ("start a thread to fix parser issue and attach comment issue"); merge not authorized.

- Comment attachment
  - Return early when the scanner saw no comment tokens.
  - Otherwise collect nodes with one builder and sort with a primitive comparator. Order and attachment stay identical (formatter and comment tests are the gate).
- Parse each form into an existing plan node, keeping its meaning:
  - CTAS `WITH DATA` is the default; `WITH NO DATA` wraps the query in `LIMIT 0`, so the table is created empty on every engine.
  - `DROP SCHEMA ... RESTRICT` is the default; `CASCADE` sets the existing `cascade` flag (#1995).
  - INSERT bodies: a parenthesized query after the target continues with set operations, ORDER BY, and LIMIT, and `((q) ...)` is a query, not a column list.
  - `SHOW TABLES|SCHEMAS FROM|IN x LIKE 'p'`: SQL generation filters by the pattern; the in-process engine already does.
  - `LIMIT ALL` means no limit.
  - `ROWS|RANGE n PRECEDING` without BETWEEN ends at CURRENT ROW, as for `UNBOUNDED PRECEDING`.
  - `RANGE` frames keep their type; they were parsed as `ROWS` frames, which changes results when ORDER BY keys tie.
  - The scanner treats `\u001a` as end of input only at the real end.
- Parenthesized set operations inside expressions, e.g. `x IN ((q1) UNION (q2))`, keep both operands.
- Tests: one hand-written case per form in `SqlTrinoStatementsTest`, plus the existing formatter and comment suites.
- Measure with ParserBench (TPC-H/TPC-DS) before and after; numbers go in the PR body.

## Follow-ups (out of scope)

- CTAS/column `COMMENT '...'`, `GROUP BY (a, b)`, `GROUP BY DISTINCT`, `JSON_VALUE(x FORMAT JSON)`, `LISTAGG ... ON OVERFLOW`, `SHOW GRANTS ON TABLE`, `decimal(p)` with one parameter, `extract(DOW ...)`.

## Alternatives and Why Not?

- Revert #2629's strictness for DDL tails: would again run a different statement than written (e.g. `WITH NO DATA` copying data).
- Ignore `WITH NO DATA`: same problem; LIMIT 0 keeps the meaning on every engine.

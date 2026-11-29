# Don't fold operators across window functions

## Goals

- Generated SQL returns the rows of the flow order when a select list or a sort key has window functions.
- Queries that fold correctly keep their one SELECT.

## Background

- SQL computes windows after WHERE, GROUP BY, and HAVING, and before DISTINCT, ORDER BY, OFFSET, and LIMIT. `SQLBlock.accepts` treated a windowed select as a per-row projection.
- The folding decision mirrors a Lean model, so the model, its proofs, and its fixture change first.

## Design

- Lane: Express. A correctness fix with a clear diagnosis and no always-gate area. The launch prompt forbids merging, so it stops at an open PR.
- A windowed select is its own operator kind: an opaque function of all the rows. It refuses a later WHERE and an earlier LIMIT or OFFSET.
- A WHERE on columns that every window partitions by keeps or drops whole partitions, so it still folds.
- A windowed sort key refuses a later WHERE and an earlier `dedup` or `select distinct`.
- `order by x | select row_number() over ()` nests the sort on DuckDB only, the one target that keeps a subquery's order.

## Alternatives and Why Not?

- Put the sort's keys into `over ()`: it changes the frame of aggregates.
- Always nest a windowed select under a WHERE: adds subqueries where folding is correct.

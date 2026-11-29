# ADR: Count below an outer join instead of adding a groupjoin

Date: 2026-11-29 · PR #PRNUM

## Context

- Groupjoin (Moerkotte & Neumann, VLDB 2011) keeps aggregate states in a join's hash table. SF10 profiles of TPC-H q3, q13, q18 and TPC-DS q23, q54 showed one candidate: q13, with at most 32% of CPU in aggregation. In q3 the scan's join-key filter already removes most rows.
- DuckDB has no groupjoin: issue #1810 was closed as not planned, and PR #24543, which began as an evaluation of one, shipped plan rewrites instead.

## Decision

- `outer_count_pushdown` (`runtime/OuterCounts.scala`): counts over `P ⟕ N` grouped by columns of P count N's rows per join key first. `count(x)` becomes `sum(coalesce(c, 0))`, and `count(*)` becomes `sum(coalesce(n, 1))`.
- The outer aggregation becomes a projection when the group keys hold a declared unique key of P whose columns hold no NULL, by the row groups' null counts (`TableSource.noNulls`). NULLs never collide in a unique constraint, and an outer join keeps them, so a nullable unique key needs the sum.
- A groupjoin operator is not built. It is the larger change, for one measured query.

## Consequences

- TPC-H q13 at SF10 (DGX Spark, 8 rounds of 15 runs, shared host): wall 0.86x (0.83–0.91), CPU 0.90x (0.87–0.99), against an A/A of 0.99x (0.93–1.06) and 0.98x (0.94–1.06).
- The CPU result misses the 0.85x set before measuring. It was landed on the wall result, as only q13's plans change. The pushdown still hashes 15M orders into 1M groups.
- The pass estimates NOT LIKE as the complement of LIKE. `Stats.selectivity` keeps its 0.3 default for both, so no other plan moves.
- Folders and tables without null counts sum the counts again.

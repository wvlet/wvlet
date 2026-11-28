# ADR: Row-count samples draw with a fixed seed

Date: 2026-11-28 · PR #2615

## Context

The wvlet engine planned `sample n` as a limit, so it returned the first n rows without saying so. Estimates made from such a sample are biased. DuckDB draws new rows in each run.

## Decision

- `sample n` draws n rows uniformly from its whole input with reservoir sampling (Li's Algorithm L), in input order, for every sampling method.
- The seed is fixed, so a rerun over the same input order returns the same rows: notebook cells stay stable, and tests can compare runs and toggles. Each sample of a query has its own seed, numbered by its place in the query text; a relation read several times keeps its rows.
- The positions depend only on n, the seed, and the row count. Scans that know their parts' row counts draw them first and read only those parts (`sample_scan_parts`), returning the same rows.
- The fix has no `Optimization` toggle, an exception to the rule in the [engine page](../design/engine.md#optimizer-toggles): turning it off would bring back wrong samples.

## Consequences

- A sample over a filter, join, aggregation, or Iceberg table reads its whole input, where the limit stopped early.
- Rows can change between runs when the input's order does (a parallel aggregation's groups), and across platforms, file layouts, and versions. Shared tests check counts and subsets only.
- The sampled rows are held in memory without spilling, and count toward the query's memory limit.
- Percentage samples are unchanged: their generator is shared by parallel scan parts, and they ignore the method.
- Alternatives: new rows per run (no stable reruns or toggle comparisons), and a top-n sort by a random key (buffers the whole input).

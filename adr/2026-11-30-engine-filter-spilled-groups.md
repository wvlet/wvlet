# ADR: A spilled aggregation drops the groups that the filter above it drops

Date: 2026-11-30 · PR #2709

## Context

A pipeline above a grouped aggregation reads it through a `BreakerSource` (`parallel_above_breakers`), which drains the whole output before any part runs and reserves nothing for it. A spilled aggregation returns each wave's reservation when the next wave starts ([the aggregation spill](2026-11-27-engine-aggregation-spill.md)), so the groups of every wave stay live and uncounted until the filter above can run. TPC-DS q23 at SF100 without declared keys has 79,157,153 groups with a string key, 7.3 GB by the engine's estimate, and runs out of an 8 GB heap. Its HAVING keeps 4,792,518 of them.

## Decision

- With `filter_spilled_groups`, `Parallelizer` gives the condition of the filter directly above the breaker, rewritten over the column selections between them, to the `PartitionedAggOp`. `aggregateSpilled` tests the groups of each file as it is aggregated and copies those that pass. Every way a file is aggregated goes through that step: in a wave, alone in parallel, or split first.
- The filter stays above and tests the kept groups again. Plans, EXPLAIN, and an aggregation that doesn't spill are exactly as before; the gate is the actual spill, not an estimate.
- Only conditions made of listed forms move (`SpilledGroupFilter.movable`): comparisons of same-typed columns and constants, IN lists, NULL tests, AND, OR, NOT, and doubles made from numbers by cast, `+`, `-`, and `*`. It is an allow-list, because a condition is now tested twice and before others: one that draws random values would filter twice, and one that fails could fail a query that used not to. An expression not listed doesn't move.
- Not the columns: the groups keep the aggregation's columns, though the filter's output may need fewer.

## Alternatives

- Stream the groups to the pipeline instead of holding them, serially or in parts. It bounds every breaker, but serially TPC-DS q78 took 1.80x, and parts need a byte bound in `MorselOp` (a wave's batches are about 113 MB each). Worth doing once a query without such a filter fails.
- Reserve what `BreakerSource` holds and spill it: a second write and read of the output. Reserving alone only changes the error.
- Not using a `BreakerSource` when a spill is expected: the planner's estimate is wrong in both directions, and whether it spilled is known at run time.

## Consequences

- Covers a filter directly above the breaker, nothing else: breakers under joins or aggregations, and unspilled ones, hold their output as before.
- The memory bound is one wave plus the groups that pass, which are still uncounted.

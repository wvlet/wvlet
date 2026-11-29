# Bound the output of a hash join's probe batch

## Goals

- TPC-DS q72 runs with the 12 GB test heap in the verification modes `unoptimized`, `random toggles 7`, and `random toggles 20`, with the same rows.
- No slowdown of default plans.

## Background

- Measured at SF0.1 with `-Xmx12g`, polling class histograms and stacks: a `HashJoinOp` joins one probe batch (catalog_sales) with every inventory row of each item and collects all pairs before emitting any. In `unoptimized` and `random toggles 20` the out-of-heap stack is the gather of these pairs: 10.3-10.8 GB of `long[]`. In `random toggles 7`, which defers gathering, 7.6 GB of `int[]` (the selections) are live in the filter above.
- The work item blamed the eagerly gathered output of morsel parts. No part is in flight in these plans: the probe runs on the calling thread.
- Nested-loop joins had the same problem; #2635 bounds their batches at 256K pairs.

## Design

Lane: Express — a fix with a measured cause and the direction given by the user; no always-gate area.

- A hash join emits a batch once it has collected max(256K, the probe batch's rows) pairs and resumes the probe batch on its next call. Batches below that are unchanged, so most default plans emit the same batches as before. The check sits where the pair arrays grow, so the inner loop doesn't change.
- Rows and their order don't change. LEFT and FULL joins keep the matched flags of the probe batch and emit its unmatched rows after its last pairs; semi and anti joins with a residual emit once, at the end, and keep only the flags.
- RIGHT joins mark the build rows per batch; RIGHT SEMI and RIGHT ANTI, which emit nothing while probing, join the pairs in bounded steps too. Each step checks for cancellation.
- This bounds join batches, not what a part keeps: a part whose pipeline has no aggregation still keeps its whole output (`drainPart`).
- Toggle `bound_hash_joins`, kept on in the verification modes as `bound_nested_loops` is: without it they exhaust the heap again, by design.
- Memory accounting doesn't change: the bounded batch is small next to what is tracked.
- A PR-time test joins a fan-out that would need hundreds of MB in one batch and asserts every batch's size, for each join kind, against the unbounded join's rows.

## Alternatives and Why Not?

- Count the output in the memory accounting: the query would fail with a tracked limit instead of running.
- Push the filters into the join as a residual: that's what the disabled optimizations do, and doesn't bound a join without them.

## Verification

- All verification modes over TPC-DS with a 12 GB heap, and q72's three failing modes with the toggle off as the control.
- `WVLET_ENGINE_BENCH_AB=bound_hash_joins` next to an A/A on a Spark, and the list of default queries that emit a bounded batch.

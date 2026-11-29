# Encode a spilled shared result in tasks

## Goals

- TPC-DS q67 at SF100 with `-Xmx8g`, the largest SF100 gap to DuckDB (13.4 of the 31 s behind on TPC-DS at 762bd319), gets faster.
- SF10 at the default heap and other queries don't change.

## Background

- Profile of q67 (SF100 8g, 20.7 s; spill probe on 762bd319): the 8-key ROLLUP result is spilled as a shared result (4.6 GB), encoded and written by the one thread that drains it: 4.1 s encode plus 1.2 s write, while the aggregation behind it waits. The serial encode is the largest single phase; the aggregation's own spill is already encoded in tasks.
- The aggregation's hybrid spill (item 5b) was profiled first: keeping what fits covers 11–15% of q67's input, under a second. See the item for the numbers.
- Streaming the result into the next aggregation instead of writing it would save the read-back too, but both readers pull, so it needs a push-mode aggregation and new cancellation rules: a larger follow-up.

## Design

Lane: Express. An engine fix behind a new toggle, with the direction confirmed by the user; no user-facing surface, no always-gate area.

- New toggle `parallel_shared_spill`, on by default and listed in `OptimizerOptionsTest`.
- `SpillBlockWriter` encodes blocks in tasks of the runner and the draining thread appends them in order, with at most `parallelism` in flight. A block not started when its turn comes is encoded by the draining thread, since a drain can run inside a task of the same runner.
- The held batches are dropped as they are handed to blocks; their reservation returns when the blocks are written. Rows of blocks in flight for later batches are not counted (bounded by `parallelism` × about 4 MB estimated).
- Read-back, block format, and the in-memory path don't change.
- Tests: equal rows with both paths, a drain inside a pool task of the same runner (hangs without the claim), and the spill toggle.
- Measure: q67 SF100 8g toggle A/B with A/A, all 121 queries' contents at SF100 8g on the final commit, SF10 default-heap and forced 256 MB A/B.

## Alternatives and Why Not?

- Hybrid aggregation eviction (5b): the profile shows under a second at q67; kept as a small follow-up for inputs that miss by a little.
- Smaller rows (5d): four string keys per row, 98 encoded bytes against 326 estimated; next.
- Streaming the shared result into the next grouping set: feasible but large; recorded in the item.

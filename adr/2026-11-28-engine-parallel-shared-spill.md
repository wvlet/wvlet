# ADR: A spilled shared result is encoded in tasks

Date: 2026-11-28 · PR #2618

## Context

- A spilled shared result (`spill_cte_results`) was encoded and appended by the thread draining it. [Its ADR](2026-11-28-engine-cte-result-spill.md) left parallel encoding for a profile to justify.
- Profile of TPC-DS q67 at SF100 with `-Xmx8g` on main 762bd319 (spark2; 20.7 s): 4.6 GB of the 8-key ROLLUP's shared result took 4.1 s of encoding and 1.2 s of writes on one thread, while the aggregation producing it waited. Aggregation spills already encode their blocks in tasks.

## Decision

- One toggle, `parallel_shared_spill` (on by default). `SharedRows.drain` hands each block to `SpillBlockWriter`, which encodes it in a task of the runner; the draining thread appends the blocks in order. At most `parallelism` blocks (about 4 MB estimated each) are in flight.
- **A block no task has started is encoded by the draining thread** when its turn comes (each block is a `ComputeOnce`). A drain can itself run inside a task of the same runner; waiting for a task queued behind it deadlocked the q9 spill tail in #2609. `CTESpillTest` drains inside every worker of a two-thread runner, and hangs without this.
- **The queued task of such a block is cancelled.** Otherwise it would keep the block's rows on the heap, uncounted, until a worker dequeued it.
- **Reservations.** The batches held when the result spills are dropped as they are handed over, and their reservation is returned once their blocks are written. Blocks in flight for later batches aren't reserved (at most `parallelism` × about 4 MB of rows and their encodings).
- After a failure, the writer waits for the tasks that started and claims the others, before the spill file is deleted.
- Not chosen: hybrid eviction of the aggregation's partitions (a profile bound of 11–15% of q67's input, under a second of its 13.4 s gap), and streaming the shared result into the next grouping set (a larger change; both readers pull, so the aggregation would need push-mode input).

## Consequences

- Measurements of the merged commit are in the PR: TPC-DS q67 at SF100 with `-Xmx8g` (toggle A/B with A/A), the contents of all 121 queries at SF100, and SF10 default-heap and forced-spill A/Bs.
- A drain that spills now uses the runner's threads, so it competes with tasks of other queries on a busy server. The fair coordinators and task scheduling apply as to other tasks.
- A result that fits, and Scala.js and Native without a parallel runner, are unchanged.
- The next profile: q67's 2.9 s of routing and spilling the 7-key input, 1.8 s of read-back, and about 4 s of garbage collection.

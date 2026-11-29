# ADR: Spilled builds fill their Bloom filter in tasks

Date: 2026-11-29 · PR #2688

## Context

- A spilled join build adds the key hash of every row it routes to one Bloom filter ([the probe filter ADR](2026-11-28-engine-join-spill-probe-filters.md)), on the thread that reads the build. At SF100, TPC-H q9's 150M order keys took 2.7 s of 7.9 s with a 12 GB heap, at 17 ns per row: each key sets bits of a random word of a 64 MB array.
- That filter rules out no row of q9, as every lineitem has its order. The filter was meant to be dropped there, since more keys than fit 70% of its bits drop it, but its size follows the spill threshold: from a heap of about 10 GB its limit (161.6M rows) is above the 150M.
- TPC-DS q78 needs the same filter: without it, its SF100 run takes 1.29x as long at an 8 GB heap.

## Decision

- Tasks fill the filter, one per routed batch (`spill_bloom_parallel_fill`). They OR their bits atomically into the one shared array. A filter per thread, merged at the end, would take its size (up to 256 MB) times the parallelism.
- The batches in flight keep their key columns, the seeded hashes, and what the tasks allocate. These bytes are reserved, up to 1/64 of the spill threshold (the filter's own share) and at most 64 MB, and at most twice the parallelism of batches. Past either, the reading thread waits for the oldest. Without the cap, the prototype held 568 MB for q78 at an 8 GB heap.
- The reading thread fills a batch itself when the batch alone is over the cap, or when the query has no room (`reserveIfRoom`, which fails nothing), after every task in flight has ended.
- A batch of fewer than 1024 rows is filled by the reading thread, with the atomic OR, as a task would cost more than its bits. What an ended task held is released when the next batch is added.
- Below a cap of 32 MB (a spill threshold under 2 GB) the reading thread fills as before. A cap that holds one batch makes it wait for each task: TPC-DS q97 at SF10 with a 256 MB threshold took 1.15 times as long.
- Every task has ended before the filter is read (`finish`), dropped at its row limit, or given up (a failed or cancelled build). A failed task fails the build.
- One implementation of the atomic OR per platform. Only the JVM has one (a `VarHandle`); Scala.js and Native fill on one thread, as before.

## Not chosen

- A row limit on the build's estimate: q78's builds are estimated at 72.0M and 144.0M rows (13.0M and 25.8M are read, as the estimate is of the rows before their aggregation), q9's orders at 150.0M. No limit separates them.
- Stopping the probe's tests sooner: they cost at most about 55 ms of q9's wall.
- Skipping the filter for a build that a foreign key says holds every probe key: it needs declarations that most data doesn't have.

## Consequences

- The fill costs more CPU in tasks than on one thread (about 10% of q9's total in the prototype), in exchange for its wall time.
- The bytes in flight count toward the query's reservations, so a build may evict a partition more.

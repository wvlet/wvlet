# ADR: A join build refused memory for a moment is not a spilled build

Date: 2026-11-28 · PR #2642

## Context

Join builds of one pipeline run at the same time and share the query's spill threshold. `JoinBuild.readSpillable` marked a build spilled at its first refused `tryReserve` and never undid it. In TPC-H q9 at SF100, the 150M-row orders build fills the threshold (and then spills, returning it) within a few ms of the small partsupp build (4.4M rows, 700 MB) reading its first batches. With heaps of 10 to 16 GB, partsupp was refused in about half of the runs. It then kept all of its 64 partitions in most of them, yet counted as spilled:

- its filter on `l_partkey` was a range instead of a bitmap, since `FilterKeys` gave a build past `MaxKeys` rows only the range. 413M instead of 22M lineitem rows went on to the orders join
- two spilled builds in one pipeline make `MorselOp` run the spill tail on one thread (since replaced by [stages of tasks](2026-11-29-engine-spill-tail-stages.md))

Those runs took 32-57 s instead of 8 s and spilled 17-22 GB instead of 2 GB. At 8 GB orders happened to spill before partsupp's first batch, so no run was slow.

## Decision

- A build that was refused memory but evicted nothing in the end is an in-memory build (`unspill_unevicted_build`). Its kept partitions were all reserved below the threshold, so it needs no new reservation. The state is published once, at the end of reading: a build's readers check it after the build. A build with an evicted partition stays spilled.
- A spilled build sets the bitmap an in-memory build of the same keys would (`spilled_build_row_filter`), filled while routing. Its range isn't known up front, so it grows with the keys and falls back to the range past the cap, the query limit, or the pool capacity. It reserves past the spill threshold: refusing it there would make the filter depend on the same race.

Both are off by toggle and change no plan.

## Measured

TPC-H q9 at SF100, 2 JVMs per heap and 8 timed runs per arm, contents equal to DuckDB's in every JVM. A run over 9.5 s counts as slow:

- 10 to 16 GB heaps: 32 of 64 runs slow with both off (33-52 s, 17-22 GB spilled), 1 of 32 with both on. `spilled_build_row_filter` alone: 13 of 32, but 11.0-12.0 s. `unspill_unevicted_build` alone: 1 of 32, 39.8 s.
- The slow run with both on (14 GB heap) took 11.65 s, 1.8x the 8 GB heap's: partsupp had evicted one partition, so it stayed spilled.
- Fast runs with both on are 1.16x to 1.20x the 8 GB heap's median (1.201x at 12 GB). This decision doesn't change that, and neither toggle alone or together makes q9 meet a 1.2x limit at every heap.
- 8, 20, and 32 GB heaps: no slow run in any arm. A run where partsupp evicted all 64 partitions did not occur with both on, so its cost is not known.
- Filling the bitmap for 150M keys over just under 2^27 values: 329-346 ms with it and 127-135 ms without in order, 545-671 ms and 131-141 ms shuffled.

## Consequences

- Builds with evicted partitions kept the serial tail when another build of the pipeline was spilled too; they now join in [stages of tasks](2026-11-29-engine-spill-tail-stages.md). Which build is refused still depends on timing, and which should spill is not decided here.
- A query can hold up to 32 MB per filtered key (16 MB once grown) past its threshold for the bitmap.
- The rows of a build back in memory are in partition order, so matches of one key come out in another order than in a build that was never refused, as they do from a spilled one.

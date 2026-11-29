# ADR: Join the partitions of several spilled builds in stages of tasks

Date: 2026-11-29 · PR #2665

## Context

Past the spill threshold, a join build's partitions are written to files and joined after the probe, in the pipeline's spill tail ([the grace hash join](2026-11-27-engine-grace-hash-join.md)). The tail of a pipeline with one spilled build ran as one task per partition. With two or more it ran on the calling thread: a partition's joined rows may have to be written to the probe file of a spilled join above, so the joins couldn't be cut into independent tasks. TPC-DS q78 at SF100 on an 8 GB heap spills two builds and evicts all 128 partitions.

## Decision

- The tail runs one stage per spilled build, from the lowest join up (`parallel_spill_stages`). A stage is one task per evicted partition of its build, and its rows probe the joins above it, so they write those joins' probe files.
- A stage starts only once every task of the one before it has finished. Per-partition dependencies would overlap the stages, but every task of a lower stage can write to any partition above it, so there is nothing to start early.
- Closing the pipeline early discards the stages that didn't start and frees what the pipeline holds.
- Every spilled build needs a stage, otherwise the one-thread tail runs as before. There is no mix of the two.
- The one-thread tail stays for a right/full join in the pipeline, a UNION ALL's several tails, a probe that runs as one part, and without `spill_tail_local_builds` (a tail task that builds in tasks of its own runner can deadlock).

## Measured

On one DGX Spark at SF100, two off and two on engines in one JVM, with the rule written before the runs. q78 ran in 4 JVMs per heap (64 timed runs per side), q9 in 2, and each in 1 at 32 GB. "A/A" is the larger spread between two engines of the same arm.

- q78, 8 GB: on/off 0.855 (7.13 s and 8.35 s; A/A 0.027). 12 GB: 0.891 (6.41 s and 7.19 s; A/A 0.047). On was below both off engines in 4 of 4 JVMs at each heap, and every on run used the stages. CPU 1.019 and 1.011, GC time 0.972 and 0.982. Median spill is unchanged.
- q78, 32 GB: 1.034 (A/A 0.038), nothing spilled, not distinguishable. GC time was 1.22x (185 and 226 ms) in the one JVM.
- `spill_join_probe_bloom` on/off at q78 8 GB: 0.778 (7.21 s and 9.28 s; A/A 0.034) on top of this, 0.501 without it on the other Spark. Its gain is smaller but it stays.
- TPC-H q9, 8 to 16 GB: 0.969 to 1.002, and 1.021 (A/A 0.208) at 32 GB. Only 1 of 160 timed on runs at 8 to 16 GB used the stages, so there is no claim for q9, including at 14 GB, where the rule printed a gain that no on run's stages could have made.
- Forced 256 MB threshold at SF10, off/off2/on: TPC-H 5269/5273/5265 ms, TPC-DS 13335/13278/13193 ms.
- No run failed or ran out of memory. Peak memory, RSS, and heap after GC are at the cap in both arms at 8 GB and show nothing.

Contents against DuckDB: q78 and q9 equal in every run. All 121 queries at SF100 and 8 GB in four arms: no mismatch, after a correction. The bench script asked the comparison for a tag the dumps don't have and compared nothing, with exit code 0; the saved dumps were compared afterwards on the four real tags. TPC-H: 42 of 44 dumps equal per arm. The other two, q11's, differed because the copied reference ran q11 with the unscaled HAVING fraction; against DuckDB on the scaled query they are the same multiset. TPC-DS: 192 equal and 6 (q65, q71, q73) the same multiset in another order, as tied rows may be. Forced SF10: TPC-H 84 equal and 4 order only per arm, TPC-DS 380 and 16.

## Consequences

- Not counted against the query's limit: up to 32 MB of pending rows per task that splits its partition again (20 tasks on the Spark), up to 4 MB of probe rows per router, and the finished output of up to `parallelism` tasks. The one-thread tail streamed its output. A heap too small for those can run out where the one-thread tail would not, though no run did.
- q9's slow mode is open: 6 of 160 off runs at 8 to 16 GB took 11.4 to 18.7 s against a usual 6 to 8 s, 4 of them at 12 GB (of 32). Four evicted from both builds (81 to 112 partitions), two evicted one partition more than usual. The one timed on run that used the stages took 9.4 s. A build that evicts exactly one partition gets a stage of one task.
- No query test makes a build evict exactly one partition; `MorselOpTest` covers the stages directly.

# Engine memory and spilling

This page owns what an engine operator must do about memory: count what it holds, release it, spill it past the query's threshold, and stop when its query fails. How each operator spills, and its tuning, are in the Scaladoc of the classes named here and of the toggles in `Optimization`. Planning and execution are on the [engine page](engine.md).

## Counting

- `WvletEngine.runQuery` opens a `MemoryContext` per query, which reserves from the process's `MemoryPool`. The query limit is hard (RESOURCE_EXHAUSTED); the pool's capacity is soft, for admission and the low-memory killer.
- An operator that holds rows or state in proportion to the data reserves them, from the estimates of `MemoryContext`. It captures `MemoryContext.current` in a field at construction and takes no context parameter. An operator that builds operators at run time, outside the planner, must run that under its own context, as `PartitionedAggOp` does: otherwise they count nothing, without an error.
- `MemoryContext.estimatedBytes` counts lists, maps, and binary values from a sample of each vector. A list that shares the array of its Parquet row group counts its own part (`FlatDoubles`). A holder that has reserved its lists and gives them to others, such as a join build, marks them (`Batch.held`), and what is gathered from it counts references. `ListMemoryTest` compares the estimates with the heap. Three holders count less than they hold: a group's key that is a list (8 bytes, `valueBytes`); rows of a join that outlive its build; and the lists of a filtered batch that keep the array of a row group of less than eight such batches.
- Reserve through a `child()`, and `release()` it once the rows are dropped. Anything else stays reserved until the query ends.
- A String counts once, where it was decoded or built. A gather that repeats or reorders another vector's Strings, or group keys taken from one, sets `StrVec.sharesStrings`; a filter or compaction doesn't, as it owns the Strings once its source is dropped.
- A deferred batch counts its positions, but holds its whole source vectors. A holder that buffers batches must gather those that take few rows of larger sources, as `PartitionedAggOp` does (`compact_buffered_agg_input`). Otherwise a selective join under a single-threaded aggregation in a distributed task holds every probe page it read, uncounted.
- A parallel join's copies never free their shared build: the `MorselOp`'s `done` hooks do, after the last part and tail. A new pipeline shape over a join must run them (`Parallelizer`).
- A shared CTE result drops its rows once the scans counted by `Planner.armSharedReads` have finished. A new kind of reader must be counted there or keep the result: a read after the release fails with UNEXPECTED_STATE. Stats over a released or spilled result are None.
- A parallel merge join's key ranges buffer their output for the caller in the query's context, each up to its share of a quarter of the spill threshold, and their tasks stop while the query is past the threshold (`bounded_merge_join_output`, `ParallelMergeJoinOp.KeyRange`).
- An aggregate whose state grows with the rows, such as `array_agg` or a DISTINCT one, reports the bytes in `Accumulator.heldBytes`, which `HashAggOp` reserves after each batch. A new one must extend `CollectingAccumulator` or override it.
- Groups that a `BreakerSource` keeps for the pipeline above an aggregation count with `holdUnspillable` once the aggregation returns their reservation: against the limit and the pool, but not the spill threshold, as spilling others sooner frees none of them. Others spill sooner only when these groups leave less than the threshold below the limit.
- A write of `TableWriter` that holds rows of stored files until its commit counts them in a context of its own (`counted`, `batchesOf`), with the dictionaries of their strings. It opens after the write's query has closed its context. The queries that a `delete` or a merge runs while it holds rows count in it too (`forWrite`), so that the limit, the spill threshold, and the low-memory killer see one query. A new path that holds rows goes through both. The check of a unique key streams the keys of the kept rows, and holds only those of the written ones.
- Not counted, so a query can run out of heap under its limit:
  - Batches in flight in scans and pipelines. They are bounded by the parallelism. `ScanDecodeBudget` bounds the Parquet row groups being decoded, process-wide, as a gauge that counts toward no limit or threshold.
  - While spilling: a refused join build's buffered rows until they are rerouted, up to 32 MB of pending rows per `JoinSpill` (one per tail task that splits its partition again), the probe rows each probe copy buffers (`ProbeRouter`), the blocks of a shared result in flight, and the blocks a sort merges.

## Failing and stopping

- A failed, killed, or cancelled query must leave no task running and nothing held. `runQuery` marks it failed before its operators close, so its tasks stop at their next check. An operator that submits tasks waits for them in `close()`, as `MorselOp` does: `Operator.close` closes only children, and `Handle.cancel` drops only tasks that haven't started. Waits during closing go on when interrupted; any other wait throws at once on a cancel, with the task it waited for still running. A task blocked outside the engine (a remote query a source reads) never reaches a check, so its source registers `QueryToken.onCancel` to stop that query.
- Tasks must not wait for tasks of the same runner. The query's thread or a coordinator (`TaskRunner.coordinate`) waits with `TaskRunner.runAll`, which starts no more after a failure. Code that may run inside a task uses `TaskRunner.inParallel` or `ComputeOnce`, which run an unstarted task on the caller, or works on its own thread, as a spill tail's builds do.
- Call `QueryToken.check()` once per batch or block in a new loop over a whole input, but not inside sort loops, where a check costs 10% or more. A sort stops between its tasks.
- A plan-time fallback that catches `NonFatal` rethrows when `MemoryContext.exceededLimit` is true, or it would plan around the query's memory limit.

## Spilling

A holder asks with `tryReserve`. False means that the query would pass its spill threshold and nothing was reserved: the holder spills and releases. The default threshold leaves headroom for what isn't counted, and stays below three quarters of the query's limit, as spilling takes memory itself (`SpillThreshold`). On Native only a threshold or query limit that was set makes a query spill, and on Scala.js `tryReserve` is always `reserve`. A full pool doesn't make a query spill.

| Holder | Spills | Code |
| --- | --- | --- |
| Grouped aggregation | Input rows by key hash, aggregated file by file. Not aggregate state, so that every aggregate spills without serializing one | `AggSpill` |
| Join build | Build partitions that don't fit, and the probe rows that belong to them (grace hash join) | `JoinSpill` |
| Shared CTE result, grouping-set input | Every row, read back by block | `SharedRows` |
| Sort | Sorted runs, merged | `SortSpill` |
| Window | Input rows by the PARTITION BY keys that all calls share. A top-N spills only the rows that its chunks keep (`WindowTopNInput`), each counted as it is ranked | `WindowSpill` |

What doesn't spill: `HashAggOp` (global aggregates, morsel partials, and grouping on one thread), `DistinctOp`, INTERSECT and EXCEPT (`SetOpOp`), the query's result (except the embedded engine's cursors, which spool it past their budget or stream it: [embedding](embedding.md#result-contract)), nested-loop and as-of joins, the graphs of `connected_components` and `reachable`, windows without a shared key, and any holder with an `AnyT` column.

Rules for a holder that spills:

- **Same rows.** Spilling changes no plan and no result, including the order of a sort's ties. Runtime filters of a spilled join build come from every build key, not only from the partitions kept in memory.
- **Progress.** Other holders may take the whole threshold, so aggregation waves and sort runs have a minimum size of their own. A partition of an aggregation, join, or window that is too large is split once, by another seed; deeper, it runs anyway and meets the query limit.
- **Hashes.** The hash that picks a spill file must not also pick the in-memory partition or the split: all rows of a file would land in one.
- **Merged partials.** A spilling aggregation merges equal keys within a chunk before writing it (`merge_spilled_partials`) only for aggregates that `SpilledPartials.of` accepts: their result must be the same when some of the input is already merged.
- **Files.** No task may read or write after the query's spill files close: wait for them on failure too.
- **Full heap.** Code that ends a wait (a pool taking a task, `ComputeOnce` recording a failure) must not depend on an allocation: if it fails, the waiting query never ends.
- **Settled state.** `JoinBuild.spilled` is assigned once, when reading ends. A build refused memory for a moment that wrote nothing out is an in-memory build.

A pipeline above an aggregation reads it through `BreakerSource`, which drains every group before any part runs. `SpilledGroupFilter` drops groups that the filter directly above would drop, and takes only the condition forms listed in `movable`: they are tested twice, so they must not fail or draw random values. The rest is held in memory, up to the query's limit; streaming it needs a byte bound in `MorselOp`, as streaming on one thread is much slower.

## Tests

Spill tests force spills with tiny thresholds and compare with the in-memory rows. A new spilling holder also tests cleanup after a failure, returned reservations, and a piece that splits again.

- `MemoryAccountingTest` and `SpillBlocksTest` also run on Scala.js and Native, and `EngineCancelTest` on Native. The others are JVM only. On the JVM: `./sbt "engineJVM/testOnly *SpillTest *SpilledBuildTest *SpilledGroupFilterTest *BloomFillTest *ScanDecodeBudgetTest *SpillThresholdTest *EngineCancelTest *RunAllTest"`.
- Keep the builds of `JoinSpillTest` to a few hundred keys unless a test needs more: a refused partition splits into 64 more files.
- A new `VExpr` doesn't move into a spilled aggregation until it is listed in `SpilledGroupFilter.movable` and tested in `SpilledGroupFilterTest`.

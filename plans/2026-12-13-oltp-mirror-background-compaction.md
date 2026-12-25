# OLTP mirror: compact in the background

## Goals

- A mirror compaction must not delay the next cut. In `MirrorBench` (1M rows, 100 ms cuts), the in-line compaction (~726 ms p50) raised lag p99 from 681 ms (copy-on-write) to 1043 ms, even though merge-on-read cuts are faster (p50 70 ms vs 188 ms).
- Reads stay bounded: the compactor keeps up with the cut rate, so live delete files don't pile up (a full scan slows ~40 ms per live delete file on 1M rows).

## Background

- `MirrorSubscriber.cutAt` calls `compactIfDue` after the cut lands, on the caller's thread.
- A compaction never conflicts with a later merge-on-read cut: the compacted file is dated before that cut's delete file (`Mirror.compactSince`). `Mirror.compact_view` already proves this for a compaction built from an older base and committed after later cuts, and `MirrorFilesConformanceTest` replays it. So no Lean change is needed.
- `LogWarehouse` holds one open transaction block per instance, and `rewriteFiles` stages into it if a block opens while it runs. A compaction on the cut's warehouse, on another thread, could join the cut's commit.

## Design

Lane: Express — internal scheduling of an existing commit; the protocol and stored format don't change.

- After a cut lands, the subscriber schedules `compactIfDue` on its own single background thread instead of running it in line. At most one compaction runs at a time, and requests coalesce: one more runs after the current one if a cut lands meanwhile.
- The compactor commits through its own `LogWarehouse` over the same `LogCatalog` (a new `LogWarehouse.sibling()` with the same settings), so it never shares the cut's transaction block.
- A copy-on-write cut may conflict with a concurrent compaction (both retire files); it retries, as it does for any conflict.
- `MirrorConfig.backgroundCompaction` (default on, `withBackgroundCompaction(false)` runs it in line as today).
- `MirrorSubscriber` becomes `AutoCloseable`: `close()` waits for the running compaction and stops the thread. `awaitCompaction()` lets tests and benches wait for the scheduled ones.
- The thread starts lazily on the first scheduled compaction and is a daemon, so subscribers that never compact or are never closed don't leak a live JVM thread.
- `MirrorBench` reports lag and cut times with background compaction (and `--inline-compaction` for the old path). Measured on spark1 at 100 ms, 1 s, and 5 s cuts, before and after.
- Tests cover cuts racing background compactions (rows stay exact, delete files retire) and in-line mode.

## Alternatives and Why Not?

- **Share the cut's warehouse and lock around commits.** Serializes cut and compaction again, which is the delay this removes.
- **Compact only the files the delete files' key ranges hit, retire delete files in tiers.** Cheaper compactions, but a larger change; filed as a follow-up if the bench shows the compactor can't keep up.

# Engine: build join builds over breakers first (cut GC pressure near the heap cap)

## Goals
- Item 13 of the SF100 goal: TPC-H q18 at SF100 with -Xmx8g spent 2.5 of 4.0 s in GC, with nothing spilled. Target: its GC share under 25% of wall, with no regression at the default heap.

## Background
- A per-holder probe (scratch, spark2, main a40025709) labeled every `MemoryContext` child by creation site and logged the holders at each 256 MB step of the tracked peak:
  - the customer join build (`JoinBuild`): 1.2 GB, built at t≈0.2 s, then held;
  - the final lineitem `PartitionedAggOp` (150M groups): 2.3 GB of buffered input, 1.1 GB of partition group tables, and 1.65 GB of drained output, all at once. Its routed per-partition copies (~2.3 GB) aren't tracked;
  - tracked peak 6.3 GB, live heap ~7–8 GB, ~9 Full GCs (~100 ms each) per run from humongous allocations.
- Both builds of the orders probe run at the same time (`concurrent_join_builds`, ADR 2026-11-24), so the customer build's table sits through the aggregation it doesn't depend on.
- The aggregation's own memory belongs to item 10's routing work (another session). The finding is recorded in that item; this PR doesn't edit `PartitionedAggOp`.
- Quick check: `concurrent_join_builds` off made q18 at SF100 8g 1.40x faster (2360 → 1683 ms, CPU 1.49x lower).

## Design
- Lane: Express. An engine scheduling change behind a toggle, no plan change, no always-gate area; merge authorized by the launch prompt.
- New toggle `breaker_builds_first` (on, listed in `OptimizerOptionsTest`, no plan change): when a pipeline has several builds, those whose input holds a grouped aggregation, a sort, or a window run first, together. The other builds run together after them.
- Breaker builds end with their transient memory (input, partitions, groups) released, so the plain builds' tables never overlap it. Pipelines whose builds are all plain, or all over breakers, keep today's single concurrent step.
- Gate: a breaker counts only when its scans read at least a quarter of the query's spill threshold in values (`estimatedRows` × columns read × 8 bytes); builds have no byte estimate before they run. Ungated, H q20 lost 1.2x at SF10, where its small aggregation build no longer overlapped the others. Without a spill threshold, nothing changes.

## Alternatives and Why Not?
- Turn `concurrent_join_builds` off: also serializes plain builds (q21, q83 lost their 0.65–0.86x wins).
- GC-signal spill threshold (old-gen occupancy after GC): q18's input reading stays under the threshold, so it would spill 2.3 GB of aggregation input to save GC, at I/O cost. The waste is the overlap, not the lack of spilling.
- Releasing `PartitionedAggOp` input once routed: the larger cut, but it's item 10's code. Recorded there.

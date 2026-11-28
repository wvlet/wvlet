# ADR: Join builds over large breakers run before a pipeline's other builds

Date: 2026-11-28 · PR #2608

## Context

- With `concurrent_join_builds` ([ADR](2026-11-24-engine-concurrent-join-builds.md)), a pipeline's join builds all run at the same time, so they hold their memory at the same time.
- TPC-H q18 at SF100 with -Xmx8g: the orders probe waits for a build over the 150M-group lineitem aggregation and a plain customer build. A per-holder probe of `MemoryContext` children showed the customer table (1.2 GB) built in the first 0.2 s and then held through the aggregation, whose buffered input (2.3 GB), partition group tables (1.1 GB), and drained groups (1.65 GB) were live at once. The tracked peak was 6.3 GB, and repeated Full GCs from humongous allocations took 40–45% of the query's wall time. Nothing spilled: the aggregation's input stayed under the spill threshold.
- The aggregation's own memory (input kept while its routed copies exist) is handled by the aggregation spill work, not here.
- Builds have no byte estimate before they run, but scans know their tables' estimated rows from footers or generators, and the planner runs inside the query's `MemoryContext`, which knows the spill threshold.

## Decision

- With `breaker_builds_first` (on by default, no plan change), a build step is marked when its input holds a grouped aggregation, a sort, or a window whose scans read at least a quarter of the query's spill threshold in values (`TableSource.estimatedRows` × columns read × 8 bytes).
- A pipeline with both marked and unmarked build steps runs the marked ones first (together), then the others (together). Otherwise its builds run as one step as before. Without a spill threshold (Native, Scala.js, `memory_accounting` off), nothing is marked.
- The marked builds return their breakers' transient memory before the plain builds allocate their tables, so the two don't overlap.

## Consequences

- TPC-H q18 at SF100 -Xmx8g (DGX Spark, 3 runs, one JVM per tree, two rounds): 2567 / 2776 → 1883 / 1935 ms, GC 1082 / 1119 → 371 / 394 ms (20% of wall), tracked peak 6.3 → 5.0 GB. Main also ran out of heap once in an 8 GB A/B JVM, which the toggle-on runs did not.
- SF10 at the default heap: TPC-H 0.985, TPC-DS 0.995 (5-run A/B, rows match); at -Xmx2g TPC-H 1.010.
- Ungated, the ordering cost TPC-H q20 1.20–1.25x at SF10 (its small lineitem-aggregation build no longer overlaps the part and supplier builds); the quarter-threshold gate keeps such builds concurrent unless memory is tight, where q20 at -Xmx2g is 1.19x.
- The estimate is crude: it ignores filters and counts every column as 8 bytes, so filtered breakers over large tables are ordered even when small. It only orders builds, so a misjudged case costs overlap, never correctness.

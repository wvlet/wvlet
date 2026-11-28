# Count the aggregation's routing copies in the spill threshold

## Goals

- TPC-DS q23 and q67 complete at SF100 with `-Xmx8g` (TPC-DS 99/99) and at SF10 with `-Xmx1536m`, with rows matching DuckDB.
- SF10 timing at the default heap doesn't change (nothing spills there).
- Hybrid eviction (item 5b, spill only the partitions that don't fit) only if these targets need it; otherwise a second PR.

## Background

- `PartitionedAggOp` buffers its whole input while it fits under the spill threshold (`tryReserve`), then routes the rows by key hash into partitions as tasks and aggregates each partition.
- The routing step copies the input. With packed routing it copies the packed key and the aggregates' columns, and the pieces keep the input's key columns referenced (they stay deferred). Otherwise it gathers every column. None of that copy is reserved. The buffered input also stays referenced until the aggregation returns.
- Probe on spark2 (SF10, `-Xmx1536m`, threshold 448 MB): q23's largest aggregation has 16.5M input rows and 315 MB tracked, so it doesn't spill, while the heap reaches 1.2–1.5 GB during routing and then runs out. SF100 at 8g has the same shape: 3.4 GB tracked under a 3.7 GB threshold, 6.6 GB of live `long[]` in `LongVec.gather`.
- A spill wave that holds a single partition aggregates it in parallel through the same routing step, so the read-back also copies without counting the copy.
- q67 completes at 1536m in a fresh JVM (1 GB spilled); it failed in item 9 right after q23's OOM in the same JVM.

## Design

Lane: Express. An engine memory fix behind a new toggle; no user-facing surface and no always-gate area. The coordinator set the direction (item 10), and the user authorized auto-merge for this goal's PRs.

- New toggle `count_agg_routing`, on by default and listed in `OptimizerOptionsTest`.
- Before routing in memory, reserve the routed copy's estimated bytes (packed key plus the aggregates' columns when packed, every column otherwise) with `tryReserve`. Release the reservation when the partitions finish.
- If the copy doesn't fit, the top-level aggregation hands its buffered input to the existing spill router, as if the threshold had been crossed while reading. Inside a spill wave, the copy is reserved outright (a one-thread fallback measured 1.3x slower on q75 at 256 MB).
- Drop each input batch's reference once it is routed, so the garbage collector can reclaim the rows the pieces don't keep.
- No change when the copy fits: same plan, same routing; only one `tryReserve` call per aggregation.
- Found while measuring q67 (same toggle): the spill router reserves each chunk in flight for its copy and encoded blocks (the encoded/estimated ratio it has seen), and a spilled partition's groups count their mostly-distinct key Strings as their own; before, they were counted as shared references, so the grouping-set result stayed in memory at SF100 until the heap ran out.
- Measure: SF10 default-heap A/B on the toggle; q23/q67 at SF10 1536m/2g and SF100 8g; forced-spill (256 MB) totals.

## Alternatives and Why Not?

- Keep only the routed columns in each piece (drop the deferred key columns): saves the key columns, but it means remapping the aggregates' column references in the hot path. Left as a follow-up if counting alone isn't enough.
- Hybrid eviction first (5b): it keeps more in memory once spilling starts, but q23 never starts spilling today, so 5b alone doesn't fix it.
- Pre-aggregating before spilling (5c): not needed for the OOM.

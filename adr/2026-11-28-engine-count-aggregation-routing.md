# ADR: The aggregation spill path counts its routing copies, router chunks, and spilled group-key Strings

Date: 2026-11-28 · PR #2607

## Context

- After the spill wave (items 5–8), TPC-DS q23 and q67 were the only TPC-DS failures at SF100 with `-Xmx8g`, and both also ran out of heap at SF10 with `-Xmx1536m`, while their tracked memory stayed under the spill threshold.
- q23: `PartitionedAggOp` held an input under the threshold, then routed it to its partitions in memory. The routed copy was uncounted, and with packed routing the pieces keep the input's key columns referenced. At SF10 1536m the input was 315 MB tracked while the heap reached 1.2–1.5 GB.
- q67: `AggSpillRouter` reserved each chunk in flight at its rows only. Its task also holds their gathered copy and the encoded blocks, and shared strings are encoded in full. At SF100 the spilled partitions' groups held Strings decoded from the spill files, while aggregation output marks group-key Strings as shared references (8 B per row). The grouping-set result therefore stayed in memory at 3.8 GB tracked while the heap reached 8 GB.

## Decision

- One toggle, `count_agg_routing`, for the spill path counting what it holds. It changes no plan.
- **Routing copy.** Before routing in memory, reserve the routed copy's estimate with `tryReserve`. If it doesn't fit, the aggregation's own input goes to the spill router, as if the threshold had been crossed while reading. A spill wave's partition, which its wave already admitted, and an input that can't spill reserve the copy outright. Grouping a wave's partition on one thread instead (the `tryReserve` fallback of an earlier commit of this PR) made no measurable difference; see the correction below. Input batches are dropped once routed.
- **Router chunks.** Reserve each chunk in flight at `footprint × rows`, where the footprint is the rows, their copy, and the encoded blocks: at least 3, then 2 + the largest encoded-to-estimated ratio seen. The count makes other holders, such as a shared grouping-set result, spill sooner. The number of chunks in flight stays at `parallelism`: keeping `parallelism ÷ footprint` made q67 1.11–1.15x slower (see the correction below); smaller chunks were not measured.
- **Spilled group keys.** The groups of a spilled partition count their key Strings as their own, for columns whose first 4096 non-null rows are at least half distinct String instances. Few-valued keys share one String per decoded block, and counting them per row would spill results that fit (q67 at 2g: 2.8 s with full counting, 2.0 s sampled, 1.5 s before).

## Consequences

- When nothing spills (SF10 at the default heap), the only added work is one pass over the batches to estimate the copy.
- Queries whose real footprint was under-counted now spill earlier: q67 at SF10 2g spills 1026 MB instead of 443 MB and is about 27% slower. That is the cost of not running out of heap at SF100.
- q67 at SF100 8g completes with the live heap at the cap, because spill waves still take a quarter of the threshold above a full query. Smaller wave floors and hybrid eviction (keeping the partitions that fit) are follow-ups.
- The in-memory aggregation output still counts its key Strings as shared. Only the spill path re-counts them.

## Correction (2026-11-28, #2623)

This record and the comments first said that the one-thread fallback cost TPC-DS q75 1.3x and that fewer chunks in flight cost q67 1.2x at a 256 MB threshold. Both came from A/B runs without an A/A. Re-measured on main 762bd319 (spark2, SF10, 256 MB forced spill, one JVM per stage with both arms; the arm named "restored" has the removed code back; 3 rounds of 5 runs for the 99 queries, 3 rounds of 15 runs for q23, q39, q67 and q75; every result equal to DuckDB):

| TPC-DS total, wall, main / restored | Round 1 | Round 2 | Round 3 |
|---|---:|---:|---:|
| Fewer chunks in flight (restored) | 0.970 | 0.984 | 0.986 |
| One-thread wave fallback (restored) | 0.998 | 1.017 | 1.013 |
| Both restored | 0.983 | 0.978 | 0.976 |
| A/A (identical code) | 1.004 | 1.011 | 0.998 |

- **Chunks in flight: confirmed, smaller than claimed.** q67 is the only query that moves in all three rounds: main takes 0.87, 0.89 and 0.90 of the time with fewer chunks in flight (0.88, 0.83 and 0.88 with both caps restored), so the capped code is 11–15% slower (14–20% with both restored); the A/A gives 0.98, 1.01 and 0.98.
- **One-thread fallback: no measurable difference.** No query moves in all three rounds, and main is 0–2% slower than the restored code on the total, about the A/A's spread. Reserving the copy outright stays; this is not evidence that the fallback is slow.
- **q75: no claim either way.** It runs in two modes, about 620 and 790 ms, that change between JVMs and between arms; the A/A of identical code shows the same split (focus ratios 0.81–0.83).

# ADR: Route a spilled partition's rows by another hash than its file

Date: 2026-11-29 · PR #2680

## Context

An aggregation that spills writes its rows to 64 files by the leading six bits of the key hash, and a wave that holds a single file aggregates it with the in-memory parallel path ([the aggregation spill](2026-11-27-engine-aggregation-spill.md)). That path routes rows to `GroupTable.partitionCount(parallelism)` partitions, 64 on a 20-thread machine, by the leading bits of the same hash. Every row of one file has the same six, so all of them went to one partition and one thread grouped them. Split files had the same problem with the split's hash. Keys routed packed (integer-like) use another hash of the packed key and were not affected, so it shows with string keys: TPC-DS q67 at SF100 on an 8 GB heap.

## Decision

- Unpacked routing of a spilled partition's rows in memory remixes the hash with its own seed, 2 (the files use 0 and 1), before it takes the leading bits (`spilled_routing_remix`). The remix is per routing, so a later change can hash a subset of the keys there.
- Only where the rows come from a spill file. An aggregation that fits in memory routes as before, and waves of several partitions don't use this path.
- One seed is enough: the hash is remixed from the key hash, not from the file's bits, for first and split files alike.

## Measured

On one DGX Spark (20 threads), `spilled_routing_remix` off, off2, on, on2 in one JVM, 4 JVMs per cell and 8 timed rounds, with the rule written before the runs. "A/A" is the largest spread between two engines of the same arm, over the JVMs. SF100 cells:

| Query, heap | on/off | on | off | A/A | Spilled routings per run (off, on) |
| --- | --- | --- | --- | --- | --- |
| q67, 8 GB | 0.891 | 13.66 s | 15.32 s | 0.021 | 10, 7 |
| q67, 12 GB | 0.994 | 12.14 s | 12.22 s | 0.071 | 0, 0 |
| q67, 16 GB | 0.995 | 10.32 s | 10.37 s | 0.032 | 0, 0 |
| q67, 32 GB | 1.008 | 5.02 s | 4.98 s | 0.045 | 0, 0 |
| q22, 8 GB | 0.991 | 1.06 s | 1.07 s | 0.110 | 1, 1 |

- q67 at 8 GB: on was below both off engines in 4 of 4 JVMs. CPU 0.963, GC time 0.908, spilled MB unchanged (11,127 and 11,128), peak tracked memory 3,847 and 3,775 MB. On fills all 64 in-memory partitions (448 of 448 per run); off fills 1 per routing (10 of 10).
- The cells at 12 to 32 GB had no spilled routing in any run, so they say nothing about the change. q22 takes the path once per run and is not distinguishable.
- The number of routings differs between the arms (10 and 7) because waves are sized from the headroom left when they start; the cause was not traced further.
- SF10, default heap, off/off2/on: TPC-H 4033/4147/4065 ms, TPC-DS 8824/8865/8832 ms. No query spills there. Forced 256 MB threshold: TPC-H 5295/5141/5301 ms, TPC-DS 13315/13376/13336 ms. Only q18 (TPC-H) and q67 (TPC-DS) route spilled partitions there: q18 1079/870/968 ms, q67 1700/1698/1611 ms, one JVM, no claim. Queries over 1.10 don't route any.
- No run failed or ran out of memory. RSS and heap after GC are at the cap at 8 GB in both arms.

Contents against DuckDB: every cell run equal (720 of 720 dumps, warm-ups included). All 121 queries at SF100 and 8 GB, off and on, SF10 default and forced: no mismatch, the count compared equals the count written in every arm. 136 dumps (H q11; DS q18, q44, q65, q71, q73) are the same multiset in another row order, and their sort columns are equal row by row.

## Consequences

- The rows of one file can spread over the in-memory partitions only up to their number: a skewed key still lands in one.
- Split files (no bench run split a file) are covered by a unit test, not by a bench.
- Nothing changes for aggregations that don't spill, or whose waves hold several partitions.

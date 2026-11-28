# ADR: Spilled joins write only probe rows that may match; large builds still filter by bitmap

Date: 2026-11-28 · PR #2609

## Context

- The grace hash join ([ADR](2026-11-27-engine-grace-hash-join.md)) is already hybrid: partitions that fit stay in memory, and only evicted partitions write their build rows and probe rows. At SF100 with -Xmx8g, TPC-H q9 still spilled 23.3 GB (4.5x DuckDB) and TPC-DS q78 9.6 GB (4.7x).
- q9: 21.9 GB was lineitem probe rows routed past the spilled orders build (150M rows, 51/64 partitions evicted). At SF100 the plan joins orders before partsupp ⋈ part(green). The green build's runtime filter on l_partkey would drop 95% of lineitem at the scan, but its 4.3M rows pass `RowKeyFilter.MaxKeys` (4M). Past that cap a build set only the range filter, and the green part keys span the whole key range.
- q78: the top LEFT joins of the aggregated CTEs spill (13–26M-row builds, 51–55/64 evicted). Most store groups have no web or catalog match, so their rows went to probe files only to come back unmatched.
- TPC-H q9 at SF10 with -Xmx1536m timed out after 300 s. jstack showed every worker in a split spill tail's task, each building its partition's join in tasks of the same runner and waiting for them behind the other tail tasks. GC was idle.

## Decision

- **`large_build_row_filter`.** A build past `MaxKeys` rows still sets a bitmap per-row filter when its key range spans at most `MaxLargeBitmapBits` (2^27 values, 16 MB), and the range alone otherwise. A Bloom filter past `MaxKeys` was not chosen: 16 bits per row on 4–150M-row FK builds costs memory and probe time for filters that mostly drop nothing, while the bitmap is bounded by the span. Filters that keep most rows already pause themselves.
- **`spill_join_probe_bloom`.** From the moment a build spills, every routed row's key hash goes into one register-blocked Bloom filter of 1/64 of the spill threshold (8 KB–256 MB, reserved in the query's memory). Kept partitions' rows go in too, so a partition evicted later is covered. A probe row of an evicted partition that the filter rules out joins the in-memory table instead of being written: no kept row has a key of its partition, so inner and semi joins drop it and left and anti joins emit it unmatched, exactly as its partition's join would have; right and full joins only mark build matches, and it has none. The hash is a 64-bit remix of the seeded key hash for one key column (so its bits are not the partition bits), and for several columns each column's own `GroupTable` hash mixed in turn: `GroupTable` combines columns as `31 * h + x` into 32 bits, which leaves q78's (year, item, customer) with ~8M distinct values, and a filter over it ruled out only a fifth of the probe rows. The filter is dropped as soon as more rows went in than fill 70% of its bits (q9's 150M order keys, before inserting them all), and a probe copy stops testing it after a 64K-row sample that passes more than 90%. NULL keys never enter it and keep their routing. The filter is freed once every probe has routed.
- **`spill_tail_local_builds`.** A join copy that joins only some spilled partitions (one task of a split spill tail) builds them on its own thread (`TaskRunner.Sequential`). The tail already runs the partitions in parallel, and builds elsewhere run in `prepare` on the calling thread, so this is the only nested build in a pool task.
- Smaller spill rows (narrow ints, dictionary codes, item 5d) are left out: once the filters keep the unmatchable rows out, the volume targets hold without changing the block format.

## Consequences

- SF100, -Xmx8g, one JVM per query on a DGX Spark, rows match DuckDB: TPC-H q9 14.1 s → 5.8–6.9 s (4.5x → 1.8–2.1x DuckDB), spilled 23.3 → 2.6 GB (probe rows 21.9 → 1.2 GB, from the bitmap). TPC-DS q78 15.7 s → 9.0 s (4.2x → 2.4x), spilled 10.0 → 4.2 GB (probe rows written per join ~34M → 0.2M, from the Bloom filter).
- TPC-H q9 SF10 -Xmx1536m finishes instead of hanging.
- SF10 orders builds (15M rows over a 60M key span) also get a bitmap; at the default heap the SF10 A/B is in the PR.
- Spilled builds (`FilterKeys`) still set only the range past `MaxKeys`; giving them the capped bitmap means building it batch by batch while routing (follow-up).

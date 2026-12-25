# connected_components vs min-label passes on the cdp-bench identity graph

The same ID unification (every identity node → its component's smallest node) on the same graph, computed six ways on the Wvlet engine and DuckDB, to see what the `connected_components` operator (#2897) buys over the self-join passes of `cdp_identity_full`.

## Method

- Harness: `wvlet-runner/.jvm/src/test/scala/wvlet/lang/runner/cdpbench/CdpGraphBench.scala`, gated by `WVLET_CDP_GRAPH_BENCH=<people,...>`; `CdpIdentityGraph.scala` next to it generates the graph and the oracle.
- Graph: the cdp-bench generator's people (`CdpGen`, seed 1), keyed as `cdp_identity_nodes`/`cdp_identity_edges` read them at the origin: `c:` customer → `e:` email and `p:` phone from the CRM snapshot, `d:` device → `c:` customer from the snapshot events; edges in both directions. Erasures and stream events are left out, since they don't change the graph's shape.
- Dirty variant: 0.5% of customers link to one shared device (`d:shared-kiosk`) and another 0.5% to one placeholder email, so two hub nodes merge thousands of people.
- Files: `<root>/cdp-graph-<label>/edges/*.parquet` (`src`, `dst`, one file per 10K-people block) and `nodes/*.parquet` (`node`), registered as engine tables `edges` and `nodes`, and read by DuckDB through `read_parquet`.
- Oracle: an in-memory union-find over the sorted nodes; each variant's warm-up output is checked against it (one row per node, the right component) and the run fails on a mismatch. Every variant matched at every scale.
- A — passes on the engine, driven from Scala until no label changes (Wvlet has no loop yet, #2893): `label_0 = from nodes | select node, node as label`, then per pass `from label_cur concat { from edges as e | join label_cur as l on e.dst = l.node | select e.src as node, l.label } | group by node | agg label.min as label`, plus a join counting changed labels. Pass results stay in memory as `MemTable`s.
- A_lstore — A through the runner's `QueryExecutor`, each pass saved to a new table of an L-Store database inside `transaction { ... save to g.main.label_<i> }`; loading the inputs into L-Store is not timed.
- B — `from edges concat { from nodes | select node as src, node as dst } | connected_components(src, dst)` (self edges list every node, as `label_0` does), `union_find_components` on.
- C — B with `union_find_components` off: the same operator propagates min labels in memory instead of union-find.
- D_passes — A's passes as DuckDB SQL (`create table label_next as ...`, the change count, drop and rename), in-process `duckdb_jdbc`.
- D_recursive — the `WITH RECURSIVE … USING KEY` SQL the compiler generates for B's query on DuckDB.
- Timing: one checked warm-up per variant, then 3 timed runs in alternating variant order with `System.gc()` before each; median wall and process CPU, max peak heap. "Passes" counts the final pass that changes nothing.
- Machine: DGX Spark (20 cores, 121 GB), JDK 25, `-Xmx64g`, DuckDB `memory_limit=48GB`, under `flock ~/wvlet-bench.lock`, DeepSeek stopped. 10M ran A, B, C and D_passes only.

## Graphs

| graph | nodes | edge rows | components | max component | p99 component | passes to fixpoint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10K | 26,366 | 30,392 | 11,171 | 64 | 6 | 8 |
| 10K-dirty | 26,368 | 30,510 | 11,114 | 111 | 6 | 8 |
| 100K | 264,778 | 307,072 | 111,250 | 1,704 | 6 | 12 |
| 100K-dirty | 264,780 | 308,506 | 110,540 | 4,012 | 6 | 12 |
| 1M | 2,650,618 | 3,070,130 | 1,115,667 | 16,474 | 6 | 10 |
| 1M-dirty | 2,650,620 | 3,084,638 | 1,108,498 | 39,839 | 6 | 10 |
| 10M | 26,509,272 | 30,697,894 | 11,161,420 | 167,417 | 6 | 13 |
| 10M-dirty | 26,509,274 | 30,841,924 | 11,090,075 | 401,764 | 6 | 14 |

## Results

Median of 3 runs; wall and CPU in ms, peak heap in MB, "vs A" is the wall ratio. The B and C rows at 1M and 10M come from a re-run on spark1 after the bench freed each variant's pass tables and connectors, so their peak heap no longer includes an earlier variant's leftovers (it dropped from 22.7 GB to 19.0 GB for B at 10M).

| graph | variant | passes | wall | CPU | peak heap | vs A |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 10K | A | 8 | 110 | 210 | 200 | 1.00 |
| 10K | A_lstore | 8 | 1,233 | 1,420 | 713 | 11.20 |
| 10K | B | 1 | 17 | 30 | 59 | 0.16 |
| 10K | C | 1 | 12 | 20 | 59 | 0.11 |
| 10K | D_passes | 8 | 189 | 340 | 59 | 1.71 |
| 10K | D_recursive | 1 | 80 | 140 | 59 | 0.73 |
| 100K | A | 12 | 564 | 2,610 | 1,774 | 1.00 |
| 100K | A_lstore | 12 | 4,498 | 5,840 | 2,256 | 7.98 |
| 100K | B | 1 | 130 | 170 | 584 | 0.23 |
| 100K | C | 1 | 127 | 220 | 584 | 0.23 |
| 100K | D_passes | 12 | 686 | 2,630 | 455 | 1.22 |
| 100K | D_recursive | 1 | 461 | 880 | 623 | 0.82 |
| 100K-dirty | A | 12 | 535 | 2,230 | 1,797 | 1.00 |
| 100K-dirty | B | 1 | 126 | 170 | 655 | 0.24 |
| 100K-dirty | D_passes | 12 | 721 | 2,780 | 524 | 1.35 |
| 1M | A | 10 | 3,647 | 27,940 | 9,079 | 1.00 |
| 1M | A_lstore | 10 | 30,409 | 82,080 | 20,131 | 8.34 |
| 1M | B | 1 | 2,723 | 3,140 | 2,583 | 0.75 |
| 1M | C | 1 | 2,517 | 2,900 | 2,588 | 0.69 |
| 1M | D_passes | 10 | 2,025 | 26,270 | 1,278 | 0.56 |
| 1M | D_recursive | 1 | 4,966 | 11,910 | 2,641 | 1.36 |
| 1M-dirty | A | 10 | 3,602 | 29,200 | 8,712 | 1.00 |
| 1M-dirty | A_lstore | 10 | 29,783 | 82,670 | 21,261 | 8.27 |
| 1M-dirty | B | 1 | 2,521 | 3,110 | 3,099 | 0.70 |
| 1M-dirty | C | 1 | 2,730 | 3,060 | 3,096 | 0.76 |
| 1M-dirty | D_passes | 10 | 2,161 | 26,910 | 1,788 | 0.60 |
| 1M-dirty | D_recursive | 1 | 4,903 | 12,370 | 3,152 | 1.36 |
| 10M | A | 13 | 59,856 | 490,820 | 59,304 | 1.00 |
| 10M | B | 1 | 35,743 | 53,720 | 19,003 | 0.60 |
| 10M | C | 1 | 35,303 | 52,010 | 19,116 | 0.59 |
| 10M | D_passes | 13 | 25,261 | 366,690 | 7,264 | 0.42 |
| 10M-dirty | A | 14 | 63,835 | 566,450 | 65,567 | 1.00 |
| 10M-dirty | B | 1 | 37,536 | 62,410 | 25,828 | 0.59 |
| 10M-dirty | C | 1 | 38,016 | 64,170 | 25,782 | 0.60 |
| 10M-dirty | D_passes | 14 | 27,440 | 397,700 | 11,726 | 0.43 |

The other 10K-dirty and 100K-dirty rows track the clean ones within noise; the bench's report has them all, with per-pass times.

- Per pass at 10M, A takes about 2.1 s for the pass and 2.2 s for the change count, flat after the first pass (3.1 s); D_passes takes 1.35 s and 0.4 s.

## Findings

- The operator does the same work with 6–9x less CPU than the passes at every scale (10M: 54 s vs 491 s) and about 3x less heap (10M: 19 GB vs 59 GB), and it is the fastest wall time up to 100K (4–9x faster than A).
- From 1M up, DuckDB running the passes wins on wall time (10M: 25 s vs B's 36 s) while burning 7x B's CPU: B's CPU is only 1.5x its wall, so the operator runs almost serially.
- The operator's time is its serial setup, not the algorithm: B (union-find) and C (min-label propagation) take the same time, and `ConnectedComponentsOp.components` builds one `GroupTable` dictionary and sorts all node keys on the calling thread. Building the dictionary in parallel partitions and sorting in parallel is the follow-up that should put B ahead of D_passes on wall too. It landed as #2904: on the same spark1 graph, B at 10M takes 6.2 s wall and 85 s CPU against the serial operator's 36.5 s.
- Passes to fixpoint grow with the graph and vary with its shape: 8 at 10K, 12 at 100K, 10 at 1M, 13–14 at 10M; the hubs of the dirty variant add a pass at 10M. `cdp_identity_full`'s fixed 4 rounds leave labels unsettled from 100K up: at 10M about 99K labels still change in passes 5–12, about 10K at 1M.
- Staging every pass to L-Store in a transaction (A_lstore) costs 8–11x A's wall, so a loop over saved tables is not a way to make the passes durable; the operator makes the question moot with one pass.
- DuckDB's recursive CTE `USING KEY` form is slower than DuckDB's own passes from 1M up (5.0 s vs 2.0 s), and needs memory: with `memory_limit=2GB` it took 94 s at 1M. It wasn't run at 10M.
- Running the bench found a SQL generation bug: an operator child that is a set operation or a `limit` was emitted without parentheses inside the recursive CTE, which DuckDB rejected. `SqlGenerator.connectedComponents` now wraps such a child in a subquery, and `EngineConnectedComponentsTest` checks both shapes against DuckDB.
- An earlier 1M run with `-Xmx5g` (DeepSeek holding the rest of the memory) put A at 8.4 s and B at 8.1 s; heap pressure hides the operator's gain, so the numbers above come from the run with DeepSeek stopped.

## Reproduce

- `WVLET_CDP_GRAPH_BENCH=10000,100000 ./sbt "runnerJVM/testOnly *CdpGraphBench"` writes the graphs under `target/` and a report to `target/cdp-graph-bench/report-<time>.md`.
- Options: `WVLET_CDP_GRAPH_BENCH_DIRTY=clean|dirty|both`, `_VARIANTS=A,B,...`, `_RUNS=3`, `_ROOT=<dir>`, `_DUCKDB_MEMORY=48GB`; give the JVM heap through `JAVA_TOOL_OPTIONS=-Xmx64g` (10M needs about 64 GB for A).

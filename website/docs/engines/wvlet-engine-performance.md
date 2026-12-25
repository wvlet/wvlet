---
sidebar_label: Performance
description: "The Wvlet engine on TPC-H and TPC-DS at scale factor 10 against DuckDB, with DataFusion and Trino as references: the results, the setup, and how to reproduce them."
---

# Performance

The [Wvlet engine](wvlet-engine.md) runs every TPC-H and TPC-DS query at scale factor 10. This page reports its speed on those suites against DuckDB, with DataFusion and Trino as references, and how to reproduce the numbers.

## Results

At scale factor 10, the Wvlet engine is on par with DuckDB on TPC-H (1.00x of its time by geometric mean) and faster on TPC-DS (0.85x). Both engines read the same Parquet files and know nothing else about the data. The numbers are for warm processes: see [How it is measured](#how-it-is-measured).

TPC-H and TPC-DS at scale factor 10 (about 10 GB of raw data as Parquet files), on an NVIDIA DGX Spark, commit [`d3ae5a856`](https://github.com/wvlet/wvlet/commit/d3ae5a856), 2026-12-23. Each ratio is the engine's time divided by DuckDB's on the same queries: lower is better, and 1.00x is DuckDB's time.

| Suite | Total | Geometric mean | Geometric mean of each JVM | Total time, Wvlet / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (22 queries) | 1.03x | 1.00x | 0.99x to 1.04x | 4.16 s / 4.03 s |
| TPC-DS (99 queries) | 0.88x | 0.85x | 0.84x to 0.86x | 9.35 s / 10.66 s |

- Every query ran without errors, and every timed run returned DuckDB's rows. TPC-DS q17 returns no rows on this data in either engine.
- The engine is faster than DuckDB on 66 of the 99 TPC-DS queries (q88 at 0.26x, q26 at 0.44x) and on 10 of the 22 TPC-H queries (q11 at 0.58x, q22 at 0.59x).
- The engine is slowest against DuckDB on TPC-H q1 (2.27x), an aggregation over nearly all of `lineitem`, and q6 (1.55x). On TPC-DS, these are q17 (1.58x) and q59 (1.34x).

## Other engines as references

DataFusion and Trino ran the same queries as SQL at scale factor 10 in November 2026, on another machine: an Apple M5 Pro with 18 cores and 48 GB. Each engine is divided by DuckDB's time in its own run on that machine, so compare these ratios with the ones above only roughly:

| Engine | TPC-H, total / geometric mean | TPC-DS, total / geometric mean |
| --- | ---: | ---: |
| DataFusion 55.0.0 (Python bindings, 2026-11-25) | 1.90x / 1.67x | 3.59x / 1.73x |
| Trino 484 (single node, 2026-11-24) | 18.2x / 13.4x | 21.9x / 18.6x (89 queries) |

- DuckDB ran with its default settings here, not with those in [How it is measured](#how-it-is-measured).
- DataFusion's TPC-DS total is dominated by one query, q72; its geometric mean is the fairer comparison.
- Trino ran single-node in its in-process testing harness with default settings and a 16 GB query memory limit, not as a tuned cluster, and rejected 10 TPC-DS queries written in DuckDB's SQL. Trino is built for clusters, so treat it only as a rough reference.

## How it is measured

- **Machine**: NVIDIA DGX Spark (20 Arm cores: Cortex-X925 and Cortex-A725, 121 GiB of memory, Linux). Only the CPU is used. The machine also ran other services. The load average was between 1.5 and 12 when the runs started, part of it from the run before.
- **Wvlet engine**: JDK 25.0.5 with a 24 GB heap, on all 20 cores.
- **DuckDB**: version 2.0.1 through JDBC in the same JVM, on all 20 cores and with its default memory limit (97 GiB). Its Parquet footer cache and its external file cache are on, and `preserve_insertion_order` is `false`.
- **Data**: Parquet files generated with DuckDB's `tpch` and `tpcds` extensions; both engines read the same files directly.
- **What the engines know**: only the files. The engine is told no primary keys, and plans from the statistics in the Parquet footers. Both engines keep the footers cached.
- **Runs**: five fresh JVMs for each suite. Each JVM runs the whole suite 10 times untimed, and then each query once untimed and 3 times timed, alternating between the engines. A query's time is the median of the five JVMs' medians.
- **What is timed**: from the query text to the last value of the result. For the Wvlet engine, the text is the Wvlet query, and compiling it is timed. For DuckDB, it is the SQL that Wvlet generates from the same query, and generating it isn't timed.

A process that has just started is slower, as Java still compiles the engine's code while it runs. In the first pass of each JVM, the engine took 7.6 to 8.0 s on TPC-H and 16.3 to 16.6 s on TPC-DS, against 3.9 to 4.1 s and 10.9 to 11.1 s for DuckDB.

## Reproduce

The benchmark is opt-in and never gates CI. Build the `engine-bench` command, then run it from the root of the repository:

```bash
./sbt bench/pack
wvlet-bench/target/pack/bin/engine-bench tpch --sf 10 --preset fair --jvms 5 --heap 24g    # or tpcds
```

These options set the conditions above. See [Benchmarking](../development/benchmark.md#the-fair-configuration) for what `--preset fair` stands for and for the other options, such as `--cold` for files that neither engine has seen. Compare numbers from one machine only.

---
slug: wvlet-engine-performance
title: 'How fast is the Wvlet engine? TPC-H and TPC-DS at SF10 and SF100'
authors: [xerial]
tags: [tech, release]
draft: true
---

{/* TODO(release): set the folder date, replace every number from the release-tag runs, regenerate the charts with ~/.treasure-work/.claude/skills/wvlet-bench-dashboard/scripts/blog_charts.py, and remove draft: true. Numbers below: SF10 at 8e1797df (2026-12-20), SF100 at 486f0758 (2026-12-21). */}

The Wvlet engine is an in-process columnar query engine written in Scala. It has been the default engine of the `wvlet` command since [2026.12.0](https://github.com/wvlet/wvlet/releases). At scale factor 10, it runs the 99 TPC-DS queries in 0.85x of DuckDB's time, and the 22 TPC-H queries in 1.03x. This post gives the numbers, how we measured them, what makes the engine fast, and where it is still slower.

<!-- truncate -->

## Wvlet runs queries without a database

Wvlet compiles flow-style queries into SQL for DuckDB, Trino, Snowflake, and Hive. A language that only generates SQL needs a database before it can run anything. The Wvlet engine removes that requirement. `wvlet run` reads Parquet, Iceberg, JSON, and CSV files directly. The same engine code runs on the JVM, as a native binary, in Node.js, and in the browser. A profile can also [join tables from different connectors](/docs/usage/connectors), and the engine computes the join.

You run your laptop analysis on this engine, so it has to be fast. We compared it with DuckDB, the standard choice for in-process analytics, on the two standard decision-support benchmarks.

## Wvlet is faster than DuckDB on TPC-DS and close on TPC-H

We ran every engine on one NVIDIA DGX Spark, with JDK 25 and the same Parquet files. The machine has 20 Arm cores (10 Cortex-X925 and 10 Cortex-A725) and 121 GB of memory. Each number below is the sum of the median time of each query. The ratio in parentheses is the time divided by DuckDB's time, so lower is better.

| Suite | Wvlet | DuckDB 2.0.1 | ClickHouse 26.11 | DataFusion 55 |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF10 (22 queries) | **4.1 s** (1.03x) | 4.0 s | 6.8 s | 7.0 s |
| TPC-DS SF10 (99 queries) | **9.1 s** (0.85x) | 10.7 s | 27.9 s | 37.7 s |
| TPC-H SF100 (22 queries) | **34.1 s** (1.16x) | 29.4 s | 510 s | 70 s |
| TPC-DS SF100 (99 queries) | **62.4 s** (0.87x) | 71.9 s | 290 s | 835 s |

One slow query can dominate a total. The geometric mean of the ratios to DuckDB gives each query the same weight:

| Suite | Wvlet | ClickHouse | DataFusion |
| --- | ---: | ---: | ---: |
| TPC-H SF10 | 1.07x | 1.66x | 1.66x |
| TPC-DS SF10 | 0.87x | 1.97x | 1.71x |
| TPC-H SF100 | 1.17x | 3.23x | 2.18x |
| TPC-DS SF100 | 0.91x | 2.09x | 2.02x |

![Geometric mean of each engine's time divided by DuckDB's time, per suite. Wvlet is at 0.87x and 0.91x on TPC-DS, and at 1.07x and 1.17x on TPC-H. ClickHouse and DataFusion are between 1.66x and 3.23x.](./ratio-vs-duckdb.svg)

- Every engine ran every query with no errors. We compared the contents of Wvlet's results with DuckDB's, not only the row counts.
- At SF10, Wvlet is faster than DuckDB on 70 of the 99 TPC-DS queries. The largest gains are q88 at 0.28x and q95 at 0.45x.
- At SF10, Wvlet is faster than DuckDB on 7 of the 22 TPC-H queries, with q22 at 0.51x and q9 at 0.66x.
- A few queries dominate the totals of the other engines. TPC-DS q72 takes 613 s of DataFusion's SF100 total. TPC-H q5 and q9 take 218 s and 172 s of ClickHouse's SF100 total.

Each bar in the next two charts is one TPC-DS query. A bar below the 1x line means that Wvlet was faster than DuckDB on that query.

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. Wvlet is faster on 70 of the 99 queries.](./tpcds-sf10-per-query.svg)

![TPC-DS SF100 queries sorted by Wvlet's time divided by DuckDB's time. Wvlet is faster on 52 of the 99 queries.](./tpcds-sf100-per-query.svg)

## How we measured

The benchmark is the `engine-bench` command in the Wvlet repository, so you can [run the benchmark yourself](#reproduce-the-results).

- **Data.** DuckDB's `tpch` and `tpcds` extensions generated the Parquet files. Every engine reads the same files.
- **Queries.** The 22 TPC-H and 99 TPC-DS queries are written in Wvlet, in [spec/tpch](https://github.com/wvlet/wvlet/tree/main/spec/tpch) and [spec/tpcds](https://github.com/wvlet/wvlet/tree/main/spec/tpcds). The Wvlet engine runs them directly. DuckDB runs the SQL that Wvlet generates from them. ClickHouse and DataFusion run the standard SQL text.
- **DuckDB setup.** DuckDB 2.0.1 runs through JDBC in the same JVM as Wvlet, on all cores. Its Parquet footer cache is on, and `preserve_insertion_order` is `false`. The Wvlet engine also caches footers and does not keep the order of unordered results.
- **Runs.** Each query gets one warm-up run, then 3 timed runs, and we report the median. Runs alternate between Wvlet and DuckDB, so a change in machine load affects both engines. Both engines read every value of every result row.
- **ClickHouse and DataFusion.** We ran both with default settings through their Python packages: ClickHouse 26.11 in chDB 4.5.1, and DataFusion 55.0.0. Each one ran in the same process as DuckDB's Python package, which gave each run its own DuckDB time. We did not tune them, and both engines target more setups than this one. Read their numbers as references, not as a contest.
- **Memory at SF100.** The Wvlet engine had a 48 GB JVM heap. The other engines used their default memory settings, and DuckDB's memory limit was 97 GB.

### What Wvlet knows that DuckDB doesn't

Two differences favor Wvlet in the numbers above. We measured both.

- **File statistics.** The engine keeps statistics of the files it has read and uses them to order joins, much like `ANALYZE` in a database. The timed runs reuse these statistics. The first query over files that the engine has never read is slower.
- **Declared keys.** The benchmark declares the TPC primary keys to the engine. DuckDB reads the Parquet files without constraints. Without the keys, Wvlet was 4 to 7% slower.

`engine-bench --preset fair` removes both differences. The engine gets no keys and plans only from the Parquet footers, which DuckDB caches too. Each query also compiles inside the timed region. With this preset, over 5 fresh JVMs, Wvlet ran TPC-H SF10 in {/* TODO: fair-preset numbers from the 2026-12-21 run */} of DuckDB's time and TPC-DS SF10 in {/* TODO */}.

## Wvlet is fast because it does less work

Wvlet beats DuckDB mostly on queries where it reads or computes less, not where it does the same work faster. Each item below links to the pull request and gives the speedup that it measured at SF10.

- **Plans from file statistics.** The optimizer orders joins by the row counts and value ranges in Parquet footers. It estimates date and integer range filters from the minimum and maximum of each row group ([#2407](https://github.com/wvlet/wvlet/pull/2407), TPC-DS q40 at 0.54x). It places an `IN` subquery by the exact row count of the subquery ([#2394](https://github.com/wvlet/wvlet/pull/2394), TPC-DS q18 at 0.61x).
- **Join filters inside the Parquet scan.** After a hash join builds its table, the keys of that table filter the other input while its Parquet pages decode ([#2389](https://github.com/wvlet/wvlet/pull/2389), TPC-DS q80 at 0.69x, and [#2411](https://github.com/wvlet/wvlet/pull/2411)). The scan skips row groups that hold none of the keys of a small join table ([#2487](https://github.com/wvlet/wvlet/pull/2487), TPC-DS q17 at 0.64x).
- **Rewrites that read less data.** An inner join that only filters rows becomes a semi join ([#2359](https://github.com/wvlet/wvlet/pull/2359), TPC-DS q95 10x faster). A correlated `avg` becomes a window over the join, so TPC-H q17 reads `lineitem` once ([#2486](https://github.com/wvlet/wvlet/pull/2486), 0.58x). A scalar subquery and the main query share one filtered scan ([#2464](https://github.com/wvlet/wvlet/pull/2464), TPC-DS q44 at 0.56x).
- **Parallel work.** Large hash tables build in parallel ([#2360](https://github.com/wvlet/wvlet/pull/2360)). The columns of one row group decode in parallel ([#2494](https://github.com/wvlet/wvlet/pull/2494)).
- **Fewer operations per row.** Group keys pack into 64-bit integers ([#2396](https://github.com/wvlet/wvlet/pull/2396), and [#2460](https://github.com/wvlet/wvlet/pull/2460) with TPC-H q18 at 0.68x). Strings stay as dictionary codes ([#2430](https://github.com/wvlet/wvlet/pull/2430), [#2455](https://github.com/wvlet/wvlet/pull/2455)). Scalar expressions compile into register programs that evaluate a whole batch per operator ([#3434](https://github.com/wvlet/wvlet/pull/3434), [#3437](https://github.com/wvlet/wvlet/pull/3437), [#3439](https://github.com/wvlet/wvlet/pull/3439)).

Each of these optimizations has an `Optimization` toggle, and we measured each one on and off in the same JVM. [Lean models](https://github.com/wvlet/wvlet/tree/main/formal) check the optimizer rules for join-key filters, `NOT IN`, and decorrelation.

## Wvlet is still slower on scans and first queries

On TPC-H at SF10, Wvlet is slower than DuckDB on 15 of the 22 queries. Only q1 (2.55x) and q3 (1.63x) take more than 1.5x of DuckDB's time.

![TPC-H SF10 queries sorted by Wvlet's time divided by DuckDB's time. Wvlet is faster on 7 of the 22 queries, and q1 is the slowest at 2.55x.](./tpch-sf10-per-query.svg)

- **Scans with little other work.** TPC-H q1 (2.55x) and q6 (1.44x) read most of `lineitem` and aggregate it, and Parquet decoding takes most of their time. Wvlet decodes Parquet in portable Scala code that also runs in the browser and Node.js. DuckDB decodes it in C++.
- **The first query of each suite.** TPC-DS q01 (2.78x) and TPC-H q1 include JIT compilation of the engine's code. The CLI packages ship an ahead-of-time cache that reduces this cost for short queries.
- **TPC-H at SF100.** Scan-heavy queries take a larger share of the time as the data grows, and Wvlet is at 1.16x.

## The engine is a prototype, not yet a product

The engine has reached the speed of the benchmarks, but it is still a prototype. AI coding agents did much of the optimization work. Each change had to pass an on-and-off comparison against DuckDB, golden plan tests, and result checks. A product needs more work than that: spilling to disk for queries larger than memory, workloads beyond TPC benchmarks, distributed execution, and years of production use.

## Reproduce the results

Install the `wvlet` command by following [Installation](/docs/usage/install). Then run a TPC-H query on the built-in sample data:

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
```

To run the benchmark, build `engine-bench` from the repository:

```bash
git clone https://github.com/wvlet/wvlet.git && cd wvlet
./sbt bench/pack
wvlet-bench/target/pack/bin/engine-bench tpch --sf 10
```

Use `tpcds` in place of `tpch` for TPC-DS, and add `--preset fair` for the fair setup. The [engine performance page](/docs/engines/wvlet-engine-performance) lists the options, and the [benchmarking guide](/docs/development/benchmark) explains the fair setup. Results depend on the machine, so compare engines on one machine.

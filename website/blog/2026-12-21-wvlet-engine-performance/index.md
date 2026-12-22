---
slug: wvlet-engine-performance
title: 'Wvlet: a new DBMS in Scala that runs at native speed like DuckDB'
authors: [xerial]
tags: [tech, release]
description: Wvlet's own query engine, written in Scala, runs TPC-H and TPC-DS at 1.02x and 0.90x of DuckDB's query time on the JVM. The same engine runs in your browser, in Python, and as a native library.
image: ./social-card.png
---

![A sketch of a teal Wvlet locomotive running on a stone viaduct built on Uni. A scroll shows a flow-style Wvlet query. A gauge shows Wvlet at 1.02x of DuckDB's time on TPC-H and 0.90x on TPC-DS at SF10. The track splits to SQL for DuckDB, Trino, Snowflake, and Hive, and to the Wvlet engine on the JVM, in the browser, and as native code. Other labels read: about 250 optimizer rules, 100 GB of data in 8 GB of memory, and a better query language and a fast engine.](./visual-summary.jpg)

[Wvlet](https://wvlet.org/wvlet/) is an open-source query language that redesigns SQL. You write a Wvlet query in the order that the data flows, so you read it from top to bottom. A SQL query reads inside out. Its `select` list comes first but runs near the end, and each step after an aggregation wraps the query in another subquery:

![A query based on TPC-H Q1 in Wvlet and in the SQL that Wvlet generates from it. Each Wvlet line maps to the processing steps in order: read lineitem, filter by ship date, aggregate, filter by count, add a column, and sort. In the SQL, red arrows show that the select lists, written first, run at the aggregate and add-column steps.](./written-vs-processing-order.png)

Wvlet started in 2024 as a compiler that translates Wvlet queries into SQL for DuckDB, Trino, Snowflake, and Hive ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). A compiler alone has two limits. It can't run a query without a database, and it can't join tables that live in different engines. To remove both limits, we made Wvlet a DBMS with its own query engine, written in Scala.

With the engine, `wvlet run` queries Parquet, Iceberg, JSON, and CSV files with no database to set up. One [federated query](/docs/usage/federated-queries) can join a Trino table with a local CSV file. SQL generation still works. The compiler generates SQL from the same plan, so the same query runs on DuckDB or Trino without changes.

The engine runs on the JVM at about the speed of DuckDB, which is written in C++. On the TPC-H and TPC-DS benchmarks, the geometric mean of its query time is 1.02x and 0.90x of DuckDB's, where lower is faster. The engine is built on [Uni](https://wvlet.org/uni/), our cross-platform Scala 3 library, so the same code also runs as JavaScript and as native code. In the [Wvlet Playground](https://wvlet.org/wvlet/playground/), it runs inside your browser.

<!-- truncate -->

Try the query yourself. It is the query from the figure above, with a smaller count threshold for the TPC-H tiny tables. Click **Run** to run it in this page on the Wvlet engine, compiled to JavaScript. Click **Open in Playground** to change the query and see how each added line changes the result:

```wvlet run
from tpch.tiny.lineitem
where l_shipdate <= '1998-09-02'::date
group by l_returnflag, l_linestatus
agg
  l_extendedprice.sum as sum_base_price,
  (l_extendedprice * (1 - l_discount)).sum as sum_disc_price,
  _.count as count_order
where count_order > 1000
add sum_disc_price / sum_base_price as disc_ratio
order by disc_ratio desc
```

## How fast the Wvlet engine runs on TPC-H and TPC-DS

We wanted to know whether a portable engine written in Scala could run at native speed, so we compared it with DuckDB, the reference engine for in-process analytics. We ran the engine on the JVM, together with DuckDB, ClickHouse, and DataFusion, on TPC-H and TPC-DS at scale factor 10 (SF10), about 10 GB of raw data in Parquet files. The machine was one NVIDIA DGX Spark: a 20-core Arm CPU (10 Cortex-X925 and 10 Cortex-A725 cores), 128 GB of unified memory, and an NVMe SSD. All engines ran on the CPU. The chart shows each engine's query time divided by DuckDB's time, as the geometric mean over the queries of each suite. At 1x, an engine matches DuckDB, and lower is faster:

![Geometric mean of each engine's query time divided by DuckDB's time at SF10. Wvlet is at 1.02x on TPC-H and 0.90x on TPC-DS. ClickHouse and DataFusion are between 1.66x and 1.97x.](./ratio-vs-duckdb.svg)

Wvlet takes 1.02x of DuckDB's time on TPC-H and 0.90x on TPC-DS. DuckDB ran in the same JVM as Wvlet, through JDBC, with its Parquet metadata cache on. Before timing, both engines ran the whole suite 10 times to warm up. Then each query ran 3 times on each engine, in turns, and each time in the charts is the median. We repeated these runs in 5 new JVMs and took the median again. Wvlet got no primary keys, and it planned each query only from the statistics in Parquet footers, as DuckDB does. Wvlet's times also include compiling each query from its text. For every query, Wvlet returned the same rows as DuckDB. The numbers come from commit `18ec6a57` with [#3370](https://github.com/wvlet/wvlet/pull/3370) applied. The [engine performance page](/docs/engines/wvlet-engine-performance) describes the benchmark and an earlier run on an Apple M5 Pro.

ClickHouse (through chDB) and DataFusion ran in-process on the same Parquet files, and we timed each one against DuckDB in a separate run. Both used their default settings, with one exception. The queries are written in DuckDB's SQL, so ClickHouse needed its settings for standard SQL semantics. DuckDB's settings also differed between runs: tuned in Wvlet's run, and default in the others. The baselines therefore differ a little. We didn't tune ClickHouse or DataFusion for this machine, so read their numbers as references, not as a ranking.

Individual queries are close to DuckDB's time too, not only the average. At SF10, 80 of the 99 TPC-DS queries take between 0.67x and 1.5x of DuckDB's time. In the chart below, each bar is one query, as Wvlet's time divided by DuckDB's time. Teal bars are below 1x:

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. The ratios range from about 0.46x to 1.75x, 62 of the 99 queries are below 1x, and 80 are between 0.67x and 1.5x.](./tpcds-sf10-per-query.svg)

The next figure shows where the engine sits in Wvlet. The compiler turns a query into a typed logical plan. From that plan, Wvlet either generates SQL for other engines or runs the plan on its own engines. All of these engines read their data through Uni. The benchmarks above used the columnar engine on one machine:

![Wvlet's architecture. A Wvlet query or SQL is parsed into a logical plan, then typed and rewritten into a typed logical plan. From the typed logical plan, Wvlet either generates SQL for DuckDB, Trino, Snowflake, and Hive, or converts it into a runtime plan, optimizes it into physical operators, and runs it on its columnar, distributed, graph, OLTP, and federation engines. All engines run on Uni, which provides the JVM, Scala.js, and Scala Native runtimes, the Parquet, Iceberg, Delta, and Arrow formats, compression, and S3, GCS, and Azure storage.](./architecture.png)

Like other modern analytical engines, the columnar engine processes a batch of column values at a time, not one row at a time. It uses all cores with [morsel-driven parallelism](https://db.in.tum.de/~leis/papers/morsels.pdf). The engine splits the input into small pieces, such as Parquet row groups, and each thread takes the next piece when it finishes one. Hash joins and aggregations spill to disk when memory runs short.

The speed doesn't come from new techniques. The optimizer has about 250 rules, and most of them come from research papers and from other engines. Join ordering uses [DPccp](https://www.vldb.org/conf/2006/p930-moerkotte.pdf), a dynamic-programming algorithm that considers only join pairs connected by a join condition. Eager aggregation, which aggregates rows before a join to make the join smaller, follows Yan and Larson's [eager group-by](https://www.vldb.org/conf/1995/P345.PDF). Perfect hash joins and aggregation over dictionary-encoded columns follow DuckDB, and common-subexpression elimination follows DuckDB and DataFusion. Wvlet adopts a technique only when other engines found it effective across workloads, and no rule targets a specific benchmark query. Each rule has its own switch. We ran TPC-H and TPC-DS with each rule on and off, and no rule slowed a query down beyond run-to-run noise.

Most of the speed comes from reading less data. The optimizer orders joins by the row counts and value ranges in Parquet footers. For each hash join, the engine passes the join keys from one input to the scan of the other input, so a selective join skips most rows of its large input. The optimizer also rewrites queries to read less. For example, it turns an inner join that only filters rows into a semi join. This rewrite alone makes TPC-DS q95 10x faster.

A fast engine also needs a fast Parquet reader. Each time a profile showed the engine waiting on Parquet, we fixed the reader in Uni. Any Scala application that reads Parquet with Uni gets the faster reader too.

DuckDB is slightly faster on TPC-H as a whole. Its lead is largest in two cases. The first is a scan with little other work, such as TPC-H q1, where Wvlet takes 2.2x of DuckDB's time. The second is the first query after the JVM starts, because the JVM must compile the engine's code first.

At SF100, the engine also completes all 22 TPC-H and 99 TPC-DS queries in an 8 GB heap by spilling to disk, and returns the same rows as DuckDB. It is slower than DuckDB on the queries that spill.

## One portable engine for your terminal, your browser, and your code

Because the engine is built on Uni, the same code runs as a JVM program, as JavaScript, and as a native library. Wvlet uses all three, so you can run a query wherever your data and code already are.

On an Apple silicon Mac or on Linux, install `wvlet` with Homebrew and start the REPL with `wv`. The `wvlet` package comes with TPC-H data, so you can run a query right away. End each query with `;`:

```bash
brew install wvlet/wvlet/wvlet
wv
```

```text
wv> from tpch.sf1.lineitem
  │ group by l_returnflag
  │ agg _.count as n;
┌──────────────┬─────────┐
│ l_returnflag │    n    │
│    string    │  long   │
├──────────────┼─────────┤
│ A            │ 1482897 │
│ N            │ 3039307 │
│ R            │ 1480782 │
├──────────────┴─────────┤
│ 3 rows                 │
└────────────────────────┘
```

You don't need to install Java to run on the JVM. The Homebrew formula and the `wvlet` packages for macOS arm64 and Linux bundle a Java 25 runtime. jlink cuts that runtime down to the 16 JDK modules that Wvlet uses. Each package also ships an ahead-of-time cache of the engine's classes, so `wvlet` starts faster:

![The Java runtime on disk on macOS arm64. A full JDK 25 takes 385 MB with 71 modules. The runtime that jlink builds for wvlet takes 86 MB with 16 modules, and it is bundled inside the wvlet package.](./jlink-runtime-size.svg)

Besides the command line, the same engine runs in these places:

| Where | How | Build |
| --- | --- | --- |
| Browser | [Wvlet Playground](https://wvlet.org/wvlet/playground/) and the Run buttons in the docs | JavaScript |
| Node.js | `npm install -g @wvlet/cli` | JavaScript |
| Java and Scala | [Embedded engine](/docs/bindings/jvm) in your JVM process | JVM |
| BI tools and Spark | [JDBC driver](/docs/bindings/jdbc) for DBeaver, DataGrip, and Spark | JVM |
| Python | `pip install wvlet`, which [runs queries in your Python process](/docs/bindings/python) | native |
| C, C++, and Rust | [`libwvlet`](/docs/bindings/c) through a C interface | native |
| VS Code | The [Wvlet extension](/docs/usage/vscode) runs a query in the editor, with nothing else to install | JavaScript |

See [Language Bindings](/docs/bindings/) for the status of each binding. To build your own cross-platform application on the same library, see the [Uni documentation](https://wvlet.org/uni/).

## What's next

These results show that a portable DBMS can run at native speed. You don't have to choose between a better query language and a fast engine. The same plan also runs distributed: on two DGX Sparks, Wvlet runs all 22 TPC-H queries at SF1000, about 337 GB of Parquet per machine. We will write about distributed execution in a separate post. So far, we have measured the engine on the TPC benchmarks only. Next, we will run it on more kinds of workloads and data. Try it in the [Wvlet Playground](https://wvlet.org/wvlet/playground/), or run `brew install wvlet/wvlet/wvlet` and query your own Parquet files.

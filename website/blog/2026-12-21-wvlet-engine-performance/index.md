---
slug: wvlet-engine-performance
title: 'Wvlet: From a query language to a native-speed DBMS in Scala'
authors: [xerial]
tags: [tech, release]
description: Wvlet grew from a query language that compiles to SQL into a DBMS with its own query engine, written in Scala. On the JVM, the engine runs TPC-H and TPC-DS at 1.02x and 0.90x of DuckDB's query time.
image: ./social-card.png
---

![A sketch of a teal Wvlet locomotive running on a stone viaduct built on Uni. A scroll shows a flow-style Wvlet query. A gauge shows Wvlet at 1.02x of DuckDB's time on TPC-H and 0.90x on TPC-DS at SF10. The track splits to SQL for DuckDB, Trino, Snowflake, and Hive, and to the Wvlet engine on the JVM, in the browser, and as native code. Other labels read: about 250 optimizer rules, 100 GB of data in 8 GB of memory, and a better query language and a fast engine.](./visual-summary.webp)

[Wvlet](https://wvlet.org/wvlet/) is an open-source query language that redesigns SQL. You write a Wvlet query in the order that the data flows, so you read it from top to bottom. A SQL query reads inside out. Its `select` list comes first but runs near the end, and each step after an aggregation wraps the query in another subquery:

![A query based on TPC-H Q1 in Wvlet and in the SQL that Wvlet generates from it. Each Wvlet line maps to the processing steps in order: read lineitem, filter by ship date, aggregate, filter by count, add a column, and sort. In the SQL, red arrows show that the select lists, written first, run at the aggregate and add-column steps.](./written-vs-processing-order.png)

Wvlet started in 2024 as a compiler that translates Wvlet queries into SQL for DuckDB, Trino, Snowflake, and Hive, to fix the shortcomings of 50-year-old SQL ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). Then AI changed the picture. AI assistants now write most SQL queries, so people no longer feel SQL's shortcomings as much, and a language that only translates into SQL lost most of its value. That was our challenge.

Our answer was to give Wvlet its own query engine, written in Scala. With its own engine, Wvlet is no longer limited to what other databases can run. The same query plan runs on a columnar engine, on a distributed engine across machines, on a [graph engine](/docs/syntax/graphs), and on an [NVIDIA GPU](/docs/engines/wvlet-engine-gpu). A [federated query](/docs/usage/federated-queries) can join a Trino table with a Snowflake table, and `wvlet run` queries Parquet, Iceberg, JSON, and CSV files with no database to set up. The engine is built on [Uni](https://wvlet.org/uni/), our cross-platform Scala 3 library, so the same engine code compiles to the JVM, to JavaScript, and to native code. You can run it in your web browser, in a Python process, or in a C program.

An engine is only useful if it is fast, and the first version was much slower than DuckDB. To close the gap, we studied query optimization techniques from research papers and other engines, and adopted about 250 of them as optimizer rules, one at a time. We made sure each rule keeps query results correct, and we measured low-level costs, such as how fast the engine reads Parquet and decompresses Snappy. Today, the engine runs on the JVM at about the speed of DuckDB, which is written in C++. On TPC-H and TPC-DS, its query time is 1.02x and 0.90x of DuckDB's, where lower is faster.

<!-- truncate -->

Try the query from the figure, here on the TPC-H tiny tables with a smaller count threshold. **Run** runs it in this page on the Wvlet engine compiled to JavaScript, and **Open in Playground** lets you edit it:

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

## Matching DuckDB on one machine, and scaling out to two

We compared the engine on the JVM with DuckDB, the reference for in-process analytics, on TPC-H and TPC-DS at scale factor 10 (SF10, about 10 GB of Parquet files). They ran on one NVIDIA DGX Spark with 20 Arm cores and 128 GB of memory, and ClickHouse and DataFusion ran on the same files as references. The chart shows each engine's geometric-mean query time divided by DuckDB's, so lower is faster:

![Geometric mean of each engine's query time divided by DuckDB's time at SF10. Wvlet is at 1.02x on TPC-H and 0.90x on TPC-DS. ClickHouse and DataFusion are between 1.66x and 1.97x.](./ratio-vs-duckdb.svg)

Wvlet returned the same rows as DuckDB for every query. To keep the comparison fair, Wvlet got no primary keys, planned only from Parquet footer statistics as DuckDB does, and counted query compilation in its time. Both engines were warmed up first, and each time is a median over 5 JVMs (commit `18ec6a57` with [#3370](https://github.com/wvlet/wvlet/pull/3370)). ClickHouse and DataFusion ran with default settings against a default DuckDB, so read their bars as references, not as a ranking. DuckDB is faster on plain scans, such as TPC-H q1, and on the first query after the JVM starts. The [engine performance page](/docs/engines/wvlet-engine-performance) describes the benchmark.

The engine also handles data larger than its memory. At SF100, it completes all 22 TPC-H and 99 TPC-DS queries in an 8 GB heap by spilling to disk, at 1.19x and 1.04x of DuckDB's time. The same plan also runs distributed. On two DGX Sparks, Wvlet runs all 22 TPC-H queries at SF1000, about 337 GB of Parquet per machine, in 433 seconds in total. DuckDB and DataFusion don't run distributed, so we compared Wvlet with Trino and Spark on the same machines and files, both with their documented settings. Every engine started each query with an empty page cache:

![Total time of the 22 TPC-H queries at SF1000 on two DGX Sparks. Wvlet takes 433 seconds, Trino 484 takes 642 seconds, and Spark 4.3.0 takes 2,081 seconds.](./sf1000-distributed.svg)

The next figure shows where the engine sits in Wvlet. The compiler turns a query into a typed logical plan. From that plan, Wvlet either generates SQL for other engines or runs the plan on its own engines, which read data through Uni:

![Wvlet's architecture. A Wvlet query or SQL is parsed into a logical plan, then typed and rewritten into a typed logical plan. From the typed logical plan, Wvlet either generates SQL for DuckDB, Trino, Snowflake, and Hive, or converts it into a runtime plan, optimizes it into physical operators, and runs it on its columnar, distributed, graph, OLTP, and federation engines. All engines run on Uni, which provides the JVM, Scala.js, and Scala Native runtimes, the Parquet, Iceberg, Delta, and Arrow formats, compression, and S3, GCS, and Azure storage.](./architecture.png)

The columnar engine processes a batch of column values at a time and uses all cores with [morsel-driven parallelism](https://db.in.tum.de/~leis/papers/morsels.pdf). Its optimizer rules include [DPccp](https://www.vldb.org/conf/2006/p930-moerkotte.pdf) join ordering, [eager aggregation](https://www.vldb.org/conf/1995/P345.PDF), and DuckDB's perfect hash joins. We adopted a technique only when other engines found it effective across workloads, so no rule targets a specific benchmark query. Each rule has its own switch, and we checked that no rule slows a TPC query down beyond run-to-run noise.

Most of the gain comes from reading less data. The keys from one side of a hash join filter the scan of the other side, and rewrites such as turning a filtering join into a semi join make TPC-DS q95 10x faster. The Parquet and Snappy measurements led to fixes in Uni's Parquet reader, so any Scala application that uses Uni gets the faster reader too.

## One portable engine for your terminal, your browser, and your code

Because the engine is built on Uni, the same code runs on the JVM, as JavaScript, and as a native library. To try it on an Apple silicon Mac or Linux, install `wvlet` with Homebrew and start the REPL with `wv`. It comes with TPC-H data, and each query ends with `;`:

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

You don't need to install Java. The `wvlet` packages bundle a Java 25 runtime that jlink cuts down to the 16 JDK modules Wvlet uses:

![The Java runtime on disk on macOS arm64. A full JDK 25 takes 385 MB with 71 modules. The runtime that jlink builds for wvlet takes 86 MB with 16 modules, and it is bundled inside the wvlet package.](./jlink-runtime-size.svg)

The same engine also runs in these places:

| Where | How | Build |
| --- | --- | --- |
| Browser | [Wvlet Playground](https://wvlet.org/wvlet/playground/) and the Run buttons in the docs | JavaScript |
| Node.js | `npm install -g @wvlet/cli` | JavaScript |
| Java and Scala | [Embedded engine](/docs/bindings/jvm) in your JVM process | JVM |
| BI tools and Spark | [JDBC driver](/docs/bindings/jdbc) for DBeaver, DataGrip, and Spark | JVM |
| Python | `pip install wvlet`, which [runs queries in your Python process](/docs/bindings/python) | native |
| C, C++, and Rust | [`libwvlet`](/docs/bindings/c) through a C interface | native |
| VS Code | The [Wvlet extension](/docs/usage/vscode) runs a query in the editor, with nothing else to install | JavaScript |

See [Language Bindings](/docs/bindings/) for the status of each binding.

## What's next

A portable DBMS can run at native speed, so you don't have to choose between a better query language and a fast engine. We will cover distributed execution, and workloads beyond TPC, in later posts. Try it in the [Wvlet Playground](https://wvlet.org/wvlet/playground/), or run `brew install wvlet/wvlet/wvlet` and query your own Parquet files.

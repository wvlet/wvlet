---
slug: wvlet-engine-performance
title: 'Wvlet: a new DBMS in Scala that runs at native speed like DuckDB'
authors: [xerial]
tags: [tech, release]
---

![A hand-drawn summary of this post as a railway. On the left, SQL is a tangled roller-coaster track, while flow-style queries run on a straight line. An engine shed shows Wvlet's own engine: no database to set up, joins across engines, and SQL generation. In the center, a locomotive with the Wvlet logo speeds past a signal post that reads comparable to DuckDB, about 250 optimizer rules, vectorized on all cores. The track is laid on a stone bed marked Uni, and Unicon, the Uni unicorn, waves the train toward three stations, JVM, JavaScript, and native, under a banner that reads a portable DBMS at native speed.](./visual-summary.jpg)

SQL makes you read a query inside out. The `select` list that you write first runs near the end, and each step after an aggregation wraps the query in one more subquery. [Wvlet](https://wvlet.org/wvlet/), an open-source query language, fixes the order. You write a query in the order that the data flows, and you read it from top to bottom:

![A query based on TPC-H Q1 in Wvlet and in the SQL that Wvlet generates from it. Each Wvlet line maps to the processing steps in order: read lineitem, filter by ship date, aggregate, filter by count, add a column, and sort. In the SQL, red arrows show that the select lists, written first, run at the aggregate and add-column steps.](./written-vs-processing-order.png)

Wvlet started in 2024 as a compiler from Wvlet to SQL for DuckDB, Trino, Snowflake, and Hive ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). But a language that only generates SQL can't run a query without a database, and it can't join tables that live in different engines. That is why Wvlet is now also a new DBMS, written in Scala, with its own query engine.

With the engine, you can query Parquet, Iceberg, JSON, or CSV files with `wvlet run`, with no database to set up. You can also join a Trino table with a local CSV file in one [federated query](/docs/usage/federated-queries). SQL generation still works. The compiler generates SQL from the same plan, so the same query runs on DuckDB or Trino without changes.

A DBMS on the JVM doesn't have to be slow. On the TPC-H and TPC-DS benchmarks, the Wvlet engine runs at a speed comparable to DuckDB, an engine written in C++. The engine is vectorized and multi-threaded, and its optimizer has about 250 rules. It is built on [Uni](https://wvlet.org/uni/), our cross-platform Scala 3 library. Uni reads and writes cloud-native data, such as Parquet, Iceberg, Delta Lake, and Arrow, with its own Snappy, ZSTD, LZ4, and GZIP codecs. Because Uni has the same API on the JVM, in JavaScript, and in native code, the same engine runs on all three, including inside your browser in the [Wvlet Playground](https://wvlet.org/wvlet/playground/).

<!-- truncate -->

Run the query yourself. The query below is the Wvlet query from the SQL comparison above, and its result comes from the Wvlet engine running in this page as JavaScript, on the TPC-H tiny tables. Click **Run** to run it again, or **Open in Playground** to change it and see how adding a line changes the result:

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

## Building a DBMS engine comparable to DuckDB

Few people will switch to a new query language if its engine is slow, so we set the bar at DuckDB, the reference for in-process analytics. We measured the engine on the JVM against DuckDB, ClickHouse, and DataFusion on TPC-H and TPC-DS, at scale factors 10 and 100, on one NVIDIA DGX Spark: a 20-core Arm CPU (10 Cortex-X925 and 10 Cortex-A725 cores), 128 GB of unified memory, and an NVMe SSD. All engines ran on the CPU. The chart gives each engine's query time divided by DuckDB's time, as the geometric mean over the queries of each suite, so 1x is DuckDB's speed:

![Geometric mean of each engine's query time divided by DuckDB's time. On TPC-DS, Wvlet is at 0.87x at SF10 and 0.91x at SF100. ClickHouse and DataFusion are between 1.66x and 3.23x.](./ratio-vs-duckdb.svg)

Wvlet's times are close to DuckDB's on both suites. ClickHouse and DataFusion ran with their default settings through their Python packages. Both are built for more setups than this one, so read their numbers as references, not as a ranking.

Individual queries stay close to DuckDB too, not only the average. At SF10, 80 of the 99 TPC-DS queries run within 1.5x of DuckDB's time, faster or slower. Each bar below is one query, as Wvlet's time divided by DuckDB's time:

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. The ratios range from about 0.3x to 2.8x, and 80 of the 99 queries are between 0.67x and 1.5x.](./tpcds-sf10-per-query.svg)

The architecture shows where the engine fits. The compiler turns a query into a typed logical plan. From that plan, Wvlet either generates SQL for other engines or runs the plan on its own engines, which read their data through Uni:

![Wvlet's architecture. A Wvlet query or SQL is parsed into a logical plan, then typed and rewritten into a typed logical plan. From the typed logical plan, Wvlet either generates SQL for DuckDB, Trino, Snowflake, and Hive, or converts it into a runtime plan, optimizes it into physical operators, and runs it on its columnar, distributed, graph, OLTP, and federation engines. All engines run on Uni, which provides the JVM, Scala.js, and Scala Native runtimes, the Parquet, Iceberg, Delta, and Arrow formats, compression, and S3, GCS, and Azure storage.](./architecture.png)

Like other modern analytical engines, the Wvlet engine processes data a batch of column values at a time, not a row at a time. It runs a query on all cores with morsel-driven parallelism: it splits the input into small pieces, such as Parquet row groups, and each thread takes the next piece when it finishes one. Hash joins and aggregations spill to disk when memory runs short.

The speed doesn't come from new tricks. The optimizer has about 250 rules, and most of them come from the literature and from other engines. Join ordering enumerates connected join pairs as DPccp does. Eager aggregation follows Yan and Larson's eager group-by. Perfect hash joins and aggregation over dictionary-encoded columns follow DuckDB, and common-subexpression elimination follows DuckDB and DataFusion. Wvlet adopts only techniques that others found effective across workloads, and it adds no rule for a specific benchmark query. Each rule has its own switch, and we ran TPC-H and TPC-DS with each rule on and off to confirm that it slows no query down.

The biggest wins come from reading less data. The optimizer orders joins with the row counts and value ranges in Parquet footers. It sends the keys of each hash join into the scan of the other input, so a selective join skips most of its large input. It also rewrites queries. For example, an inner join that only filters rows becomes a semi join, which makes TPC-DS q95 10x faster.

A fast engine also needs a fast data reader. Each time a profile showed the engine waiting on Parquet, the fix went into Uni, so any Scala application that reads Parquet with Uni gets the faster reader too.

DuckDB is still faster in two cases: on scans with little else to do, such as TPC-H q1, and on the first query, while the JVM compiles the engine's code. The [engine performance page](/docs/engines/wvlet-engine-performance) has the full setup.

## Use it from the command line, the browser, or your own code

Because the engine is built on Uni, the same code runs as a JVM program, as JavaScript, and as a native library. Wvlet uses all three, so you can run a query wherever your data and code already are.

To use the command line on an Apple silicon Mac or Linux, install `wvlet` with Homebrew, and start the REPL with `wv`. It comes with TPC-H data, so you can query right away. A query ends with `;`:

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

Running on the JVM doesn't mean installing Java. The Homebrew formula and the `wvlet` packages for macOS arm64 and Linux bundle their own Java 25 runtime, which jlink cuts down to the 16 JDK modules that Wvlet uses. The package also ships an ahead-of-time cache of the engine's classes, so a query starts faster:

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

So far, we have measured the engine on TPC benchmarks. Next, we will run it on more kinds of workloads and data. These results already show that a portable DBMS can run at native speed, and that you don't have to choose between a better query language and a fast engine.

## Try it

- Open the [Wvlet Playground](https://wvlet.org/wvlet/playground/) and run a query in your browser.
- Install the `wvlet` command with `brew install wvlet/wvlet/wvlet`, or see [Installation](/docs/usage/install) for other ways.
- To use Uni in your own application, see the [Uni documentation](https://wvlet.org/uni/).

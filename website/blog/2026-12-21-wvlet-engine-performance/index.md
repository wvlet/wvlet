---
slug: wvlet-engine-performance
title: 'Wvlet: a new DBMS in Scala that runs at native speed like DuckDB'
authors: [xerial]
tags: [tech, release]
---

SQL makes you read a query inside out. The `select` list that you write first runs near the end, and each step after an aggregation wraps the query in one more subquery. [Wvlet](https://wvlet.org/wvlet/), an open-source query language, fixes the order: you write a query in the order that the data flows, read it from top to bottom, and extend it by adding a line. Compare the two in the figure. The Wvlet query (left) maps straight down to its processing steps, while the arrows from the SQL that Wvlet generates for it (right) jump back and forth:

![A query based on TPC-H Q1 in Wvlet and in the SQL that Wvlet generates from it. Each Wvlet line maps to the processing steps in order: read lineitem, filter by ship date, aggregate, filter by count, add a column, and sort. In the SQL, red arrows show that the select lists, written first, run at the aggregate and add-column steps.](./written-vs-processing-order.png)

Wvlet started in 2024 as a compiler from Wvlet to SQL for DuckDB, Trino, Snowflake, and Hive ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). A better language helps only where you can run it, and a language that only generates SQL can't run without a database or join tables that live in different engines. That is why Wvlet is now also a new DBMS, written in Scala, with its own query engine. Point `wvlet run` at Parquet, Iceberg, JSON, or CSV files and query them with no database to set up, or join a Trino table with a local CSV file in one [federated query](/docs/usage/federated-queries). You give up nothing: the compiler still generates SQL from the same plan, so the same query runs on DuckDB or Trino without changes.

A DBMS on the JVM doesn't have to be slow. On the TPC-H and TPC-DS benchmarks, the Wvlet engine runs at a speed comparable to DuckDB, an engine written in C++. It gets there with a vectorized, multi-threaded engine and an optimizer of about 250 rules, built on [Uni](https://wvlet.org/uni/), our cross-platform Scala 3 library, which reads and writes cloud-native data, such as Parquet, Iceberg, Delta Lake, and Arrow, with its own Snappy, ZSTD, LZ4, and GZIP codecs. Because Uni has the same API on the JVM, in JavaScript, and in native code, the same engine runs on all three, including inside your browser in the [Wvlet Playground](https://wvlet.org/wvlet/playground/).

<!-- truncate -->

You can check the portability claim on this page. The result below comes from the query in the figure, run on the TPC-H tiny tables by the Wvlet engine compiled to JavaScript. Click **Run** to run it again, or **Open in Playground** to change it and see how adding a line changes the result:

```wvlet run
from tpch.tiny.lineitem
where l_shipdate <= '1998-09-02'::date
group by l_returnflag, l_linestatus
agg
  sum_base_price = l_extendedprice.sum,
  sum_disc_price = (l_extendedprice * (1 - l_discount)).sum,
  count_order    = _.count
where count_order > 1000
add sum_disc_price / sum_base_price as disc_ratio
order by disc_ratio desc
```

## Building a DBMS engine comparable to DuckDB

A new query language is a hard sell if its engine is slow, so we set the bar at DuckDB, the reference for in-process analytics. We measured the engine on the JVM against DuckDB, ClickHouse, and DataFusion on TPC-H and TPC-DS, at scale factors 10 and 100, on one NVIDIA DGX Spark. The chart gives each engine's query time divided by DuckDB's time, as the geometric mean over the queries of each suite, so 1x is DuckDB's speed:

![Geometric mean of each engine's query time divided by DuckDB's time. On TPC-DS, Wvlet is at 0.87x at SF10 and 0.91x at SF100. ClickHouse and DataFusion are between 1.66x and 3.23x.](./ratio-vs-duckdb.svg)

Wvlet lands next to DuckDB on both suites. ClickHouse and DataFusion ran with their default settings through their Python packages. Both are built for more setups than this one, so read their numbers as references, not as a ranking.

The average doesn't hide slow outliers. Each bar below is one TPC-DS query at SF10, as Wvlet's time divided by DuckDB's time, and most queries stay close to 1x:

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. The ratios range from about 0.3x to 2.8x, and 80 of the 99 queries are between 0.67x and 1.5x.](./tpcds-sf10-per-query.svg)

The architecture explains how one language can both generate SQL and run at this speed. The compiler turns a query into a typed logical plan. From that plan, Wvlet either generates SQL for other engines or runs the plan on its own engines, which read their data through Uni:

![Wvlet's architecture. A Wvlet query or SQL is parsed into a logical plan, then typed and rewritten into a typed logical plan. From the typed logical plan, Wvlet either generates SQL for DuckDB, Trino, Snowflake, and Hive, or converts it into a runtime plan, optimizes it into physical operators, and runs it on its columnar, distributed, graph, OLTP, and federation engines. All engines run on Uni, which provides the JVM, Scala.js, and Scala Native runtimes, the Parquet, Iceberg, Delta, and Arrow formats, compression, and S3, GCS, and Azure storage.](./architecture.png)

The engine uses the design that makes modern analytical engines fast. It processes data a batch of column values at a time, not a row at a time. It runs a query on all cores with morsel-driven parallelism: it splits the input into small pieces, such as Parquet row groups, and each thread takes the next piece when it finishes one. Hash joins and aggregations spill to disk when memory runs short.

The speed doesn't come from new tricks. The optimizer has about 250 rules, and most of them come from the literature and from other engines. Join ordering enumerates connected join pairs as DPccp does. Eager aggregation follows Yan and Larson's eager group-by. Perfect hash joins and aggregation over dictionary-encoded columns follow DuckDB, and common-subexpression elimination follows DuckDB and DataFusion. Wvlet adopts only techniques that others found generally effective, and it adds no rule for a specific benchmark query. Each rule has its own switch, and we ran TPC-H and TPC-DS with each rule on and off to confirm that it slows no query down.

The biggest wins come from reading less data. The optimizer orders joins with the row counts and value ranges in Parquet footers. It sends the keys of each hash join into the scan of the other input, so a selective join skips most of its large input. It also rewrites queries. For example, an inner join that only filters rows becomes a semi join, which makes TPC-DS q95 10x faster.

There is still room to grow. DuckDB is faster on scans with little else to do, such as TPC-H q1, and on the first query, while the JVM compiles the engine's code. The [engine performance page](/docs/engines/wvlet-engine-performance) has the full setup.

## Uni: fast data access on the JVM, in JavaScript, and in native code

A fast engine is only as fast as its data reader. Each time a profile showed the engine waiting on Parquet, the fix went into Uni: decoding only the rows a query keeps, keeping strings as dictionary codes, and reading the row groups of one file in parallel. Because the fixes live in Uni, not in the engine, any Scala application that reads Parquet or Iceberg with Uni gets the same speed.

Uni also removes the usual cost of portability. It has one API for files, object storage, HTTP, and compression on all three runtimes, so about 94% of the engine code is shared, and a fix on the JVM is a fix in the browser too. The [Wvlet Playground](https://wvlet.org/wvlet/playground/) and the query at the top of this post run the same engine, compiled to about 1.6 MB of JavaScript, with no WebAssembly build and no server. The browser version doesn't need the speed of the JVM version. It needs to give the same results, so you can try a query in the browser and trust it on a server.

## What's next

The engine is still a prototype. Before it is a product, it needs to prove itself on workloads beyond TPC benchmarks and through time in production. That is where we need you: run Wvlet on your own data, and tell us where it falls short in [GitHub issues](https://github.com/wvlet/wvlet/issues). The results so far show that a portable DBMS can run at native speed, and that you don't have to choose between a better query language and a fast engine.

## Try it

- Open the [Wvlet Playground](https://wvlet.org/wvlet/playground/) and run a query in your browser.
- Install the `wvlet` command by following [Installation](/docs/usage/install), and query the built-in TPC-H data:

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
```

- To use Uni in your own application, see the [Uni documentation](https://wvlet.org/uni/).

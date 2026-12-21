---
slug: wvlet-engine-performance
title: 'Wvlet: a new DBMS in Scala that runs at native speed like DuckDB'
authors: [xerial]
tags: [tech, release]
---

[Wvlet](https://wvlet.org/wvlet/) is an open-source, flow-style query language, and now a new DBMS written in Scala. You write a query in the order that the data flows. Wvlet compiles it to SQL for DuckDB, Trino, Snowflake, or Hive, or runs it on its own query engine.

On the JVM, the Wvlet engine runs the TPC-H and TPC-DS benchmarks at a speed comparable to DuckDB, an engine written in C++. The speed comes from two parts. The engine itself is a vectorized, multi-threaded query engine with an optimizer of about 250 rules. Under it is [Uni](https://wvlet.org/uni/), our cross-platform Scala 3 library. Uni reads and writes cloud-native data, such as Parquet, Iceberg, Delta Lake, and Arrow, on local disk and on S3, GCS, and Azure, with its own Snappy, ZSTD, LZ4, and GZIP codecs. Its Parquet reader was tuned together with the engine.

Uni has the same API on the JVM, in JavaScript, and in native code. Because Wvlet builds on Uni, Wvlet is cross-platform too: the same code runs on the JVM, compiles to JavaScript, and builds into a native binary. You can try it now in the [Wvlet Playground](https://wvlet.org/wvlet/playground/), where it runs inside your browser.

<!-- truncate -->

## On the JVM, Wvlet runs as fast as engines written in C++

We measured the engine on the JVM against DuckDB, ClickHouse, and DataFusion on TPC-H and TPC-DS, at scale factors 10 and 100, on one NVIDIA DGX Spark. DuckDB was our reference throughout this work. The chart gives each engine's query time divided by DuckDB's time, as the geometric mean over the queries of each suite, so 1x is DuckDB's speed:

![Geometric mean of each engine's query time divided by DuckDB's time. On TPC-DS, Wvlet is at 0.87x at SF10 and 0.91x at SF100. ClickHouse and DataFusion are between 1.66x and 3.23x.](./ratio-vs-duckdb.svg)

ClickHouse and DataFusion ran with their default settings through their Python packages. Both are built for more setups than this one, so read their numbers as references.

Per query, Wvlet's times fall on both sides of DuckDB's. Each bar below is one TPC-DS query at SF10, as Wvlet's time divided by DuckDB's time:

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. The ratios range from about 0.3x to 2.8x, and 80 of the 99 queries are between 0.67x and 1.5x.](./tpcds-sf10-per-query.svg)

DuckDB is still faster on scans with little else to do, such as TPC-H q1, and on the first query, while the JVM compiles the engine's code. The [engine performance page](/docs/engines/wvlet-engine-performance) has the full setup.

## From a SQL generator to a query engine

Wvlet started in 2024 as a flow-style query language that compiles to SQL ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). In Wvlet, you write the operators in the order that the data flows through them.

Here is a Wvlet query based on TPC-H Q1. It reads the `lineitem` table, filters it, aggregates it, filters the groups, adds a column, and sorts. Click **Run** to run it again on the Wvlet engine inside this page, or **Open in Playground** to change it:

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

The figure below shows the same query over the full TPC-H data in Wvlet (left) and the SQL that `wvlet compile` generates from it for DuckDB (right). The middle column gives the order in which the steps run:

![A query based on TPC-H Q1 in Wvlet and in the SQL that Wvlet generates from it. Each Wvlet line maps to the processing steps in order: read lineitem, filter by ship date, aggregate, filter by count, add a column, and sort. In the SQL, red arrows show that the select lists, written first, run at the aggregate and add-column steps.](./written-vs-processing-order.png)

In the SQL, the data starts at `from lineitem` on line 9, and the two `select` lists that are written first run near the end (red arrows). Each filter or column added after the aggregation nests the query one level deeper. In Wvlet, the written order and the processing order are the same, and you add a step by adding a line.

The compiler turns each Wvlet query into a typed logical plan, and then into SQL for DuckDB, Trino, Snowflake, or Hive.

Generating SQL has three limits. A query needs a database before it can run. A query can do only what the target engine's SQL can do. And one query can't read tables that live in different engines, because each engine sees only its own tables.

So in November 2026, Wvlet added its own columnar engine, which runs the typed logical plan directly. The engine removes each limit:

- **No database to set up.** `wvlet run` reads Parquet, Iceberg, JSON, and CSV files on your laptop directly.
- **One query across engines.** In a [federated query](/docs/usage/federated-queries), each source runs the part of the query that reads its own tables, and the Wvlet engine joins the results. This query joins an access log in Trino with a local CSV file:

  ```wvlet
  from trino.www_access as a
  join 'data/plans.csv' as p on a.user_id = p.user_id
  group by p.plan
  agg _.count as pv
  ```

- **New engines without a new language.** Engines for distributed, graph, and incremental processing take the same typed logical plan, so they need no change to the language or the compiler.

The compiler still generates SQL from the same plan, so a query that runs on Wvlet's engine also runs on DuckDB or Trino without changes.

The figure below shows the architecture. The query language and the typed logical plan are shared by every target. Everything that differs per target stays on the right: SQL generation for external engines, Wvlet's own engines, and Uni underneath them. Formal models in Lean 4 and differential tests against DuckDB check the typing, rewrite, and optimization rules.

![Wvlet's architecture. A Wvlet query or SQL is parsed into a logical plan, then typed and rewritten into a typed logical plan. From the typed logical plan, Wvlet either generates SQL for DuckDB, Trino, Snowflake, and Hive, or converts it into a runtime plan, optimizes it into physical operators, and runs it on its columnar, distributed, graph, OLTP, and federation engines. All engines run on Uni, which provides the JVM, Scala.js, and Scala Native runtimes, the Parquet, Iceberg, Delta, and Arrow formats, compression, and S3, GCS, and Azure storage.](./architecture.png)

## Where the speed comes from

### A vectorized engine with about 250 optimizer rules

The Wvlet engine processes data a batch of column values at a time, not a row at a time. It runs a query on all cores with morsel-driven parallelism: it splits the input into small pieces, such as Parquet row groups, and each thread takes the next piece when it finishes one. Hash joins and aggregations spill to disk when memory runs short.

The optimizer has about 250 rules, and most of them come from the literature and from other engines. Join ordering enumerates connected join pairs as DPccp does. Eager aggregation follows Yan and Larson's eager group-by. Perfect hash joins and aggregation over dictionary-encoded columns follow DuckDB, and common-subexpression elimination follows DuckDB and DataFusion. Wvlet adopts only techniques that others found generally effective, and it adds no rule for a specific benchmark query. Each rule has its own switch, and we ran TPC-H and TPC-DS with each rule on and off to confirm that it slows no query down.

Many rules cut the data that a query reads. The optimizer orders joins with the row counts and value ranges in Parquet footers. It sends the keys of each hash join into the scan of the other input, so a selective join skips most of its large input. It also rewrites queries. For example, an inner join that only filters rows becomes a semi join, which makes TPC-DS q95 10x faster.

### Uni reads cloud-native data fast

An analytical query spends much of its time reading Parquet files, so the Parquet reader sets how fast a scan can be. The Wvlet engine and Uni's Parquet reader improved together. Each time a profile showed the engine waiting on Parquet, the fix went into Uni:

- **Decode only the rows a query keeps.** Uni decodes the filter columns first, and the other columns only for the rows that pass ([uni#1189](https://github.com/wvlet/uni/pull/1189)).
- **Keep strings as dictionary codes.** Uni can return a string column as its dictionary entries, without a copy per row ([uni#1198](https://github.com/wvlet/uni/pull/1198)). The engine groups and joins on the codes.
- **Decode in bulk and reuse buffers.** Uni decodes plain numbers in bulk, reuses page buffers, and decodes dictionary indices in one loop per page ([uni#1173](https://github.com/wvlet/uni/pull/1173), [uni#1200](https://github.com/wvlet/uni/pull/1200)).
- **Decompress fast.** Uni's ZSTD decompressor, written in Scala, reaches 86 to 89% of the speed of zstd-jni, which calls the native zstd library.
- **Read row groups in parallel.** Positional reads let many threads scan one file at the same time ([uni#1210](https://github.com/wvlet/uni/pull/1210)). This change alone took TPC-DS q68 from 1.5x of DuckDB's time to 0.9x.

On the JVM, Uni also uses native libraries where they help, such as snappy-java for Snappy decoding, as most JVM software does. None of this work is specific to Wvlet. Any Scala application that reads Parquet or Iceberg with Uni gets the same reader.

## The same code runs in your browser

Uni gives the engine one API for files, object storage, HTTP, and compression on the JVM, in JavaScript, and in native code. As a result, about 94% of the engine code is shared by the three builds. The engine compiles with [Scala.js](https://www.scala-js.org/) to about 1.6 MB of JavaScript, and with [Scala Native](https://scala-native.org/) to a native binary.

The first Wvlet Playground compiled your query to SQL and ran the SQL on DuckDB-Wasm. Today, the [Wvlet Playground](https://wvlet.org/wvlet/playground/) runs Wvlet's own engine in the page, as ordinary JavaScript, with no WebAssembly build and no server. The TPC-H Q1 query earlier in this post, and the **Run** buttons in the Wvlet documentation, run on the same engine. The browser version doesn't need the speed of the JVM version. It runs small tables and examples, and it gives the same results as the engine on a server.

## What's next

The engine is still a prototype. Before it is a product, it needs to prove itself on workloads beyond TPC benchmarks and through time in production. The results so far show that a DBMS written in Scala can run at native speed.

## Try it

- Open the [Wvlet Playground](https://wvlet.org/wvlet/playground/) and run a query in your browser.
- Install the `wvlet` command by following [Installation](/docs/usage/install), and query the built-in TPC-H data:

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
```

- To build your own portable Scala application, see the [Uni documentation](https://wvlet.org/uni/).

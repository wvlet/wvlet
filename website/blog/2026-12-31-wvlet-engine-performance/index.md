---
slug: wvlet-engine-performance
title: 'One query engine for every platform: faster than DuckDB on the JVM, and in your browser without WASM'
authors: [xerial]
tags: [tech, release]
draft: true
---

{/* TODO(release): set the folder date, replace the numbers with the release-tag runs, regenerate the charts with ~/.treasure-work/.claude/skills/wvlet-bench-dashboard/scripts/blog_charts.py, and remove draft: true. Numbers below: SF10 at 8e1797df (2026-12-20), SF100 at 486f0758 (2026-12-21). */}

The Wvlet engine is a columnar query engine written once, in Scala, that runs everywhere. On the JVM, it runs the TPC-DS benchmark faster than DuckDB, which is written in C++, and much faster than DataFusion, which is written in Rust. The same code compiles to JavaScript and runs in your browser as an ordinary script, with no WebAssembly build. It also runs in Node.js and as a native binary. [Uni](https://wvlet.org/uni/), the Scala 3 library under the engine, is what makes one codebase both portable and fast. You can try the engine now in the [Wvlet Playground](https://wvlet.org/wvlet/playground/), where it runs inside your browser.

<!-- truncate -->

![Geometric mean of each engine's query time divided by DuckDB's time. On TPC-DS, Wvlet is at 0.87x at SF10 and 0.91x at SF100. ClickHouse and DataFusion are between 1.66x and 3.23x.](./ratio-vs-duckdb.svg)

## From a SQL generator to a query engine

Wvlet started in 2024 as a flow-style query language that compiles to SQL ([Wvlet: Redesigning 50-Year-Old SQL for Modern Data Analytics](/blog/release-2024-9)). In Wvlet, you write the operators in the order that the data flows through them. This query, based on TPC-H Q1, reads `lineitem`, filters it, aggregates it, filters the groups, adds a column, and sorts:

```wvlet
from lineitem
where l_shipdate <= '1998-09-02'::date
group by l_returnflag, l_linestatus
agg
  sum_base_price = l_extendedprice.sum,
  sum_disc_price = (l_extendedprice * (1 - l_discount)).sum,
  count_order    = _.count
where count_order > 1000000
add sum_disc_price / sum_base_price as disc_ratio
order by disc_ratio desc
```

`wvlet compile` turns it into this SQL for DuckDB:

```sql
select *, sum_disc_price / sum_base_price as disc_ratio
from (
  select
    l_returnflag,
    l_linestatus,
    sum(l_extendedprice) as sum_base_price,
    sum((l_extendedprice * (1 - l_discount))) as sum_disc_price,
    count(*) as count_order
  from lineitem
  where l_shipdate <= cast('1998-09-02' as date)
  group by l_returnflag, l_linestatus
)
where count_order > 1000000
order by disc_ratio desc
```

In the SQL, the data starts at `from lineitem` on line 9, and the two `select` lists that are written first run near the end. Each filter or column added after the aggregation nests the query one level deeper. In Wvlet, the written order and the processing order are the same, and you add a step by adding a line.

The compiler turns a Wvlet query into a typed logical plan, and then into SQL for DuckDB, Trino, Snowflake, or Hive. The first Playground worked the same way: it compiled your query to SQL and ran the SQL on DuckDB-Wasm.

A language that only generates SQL can do only what the target SQL can do, and it needs a database before it can run anything. So in November 2026, Wvlet added its own columnar engine. The engine runs the same typed logical plan directly, with no SQL in between. The compiler still generates SQL for other engines from that plan, so a query runs on DuckDB, on Trino, or on Wvlet's engine without changes. Today the Playground runs Wvlet's own engine, and DuckDB-Wasm is gone from the page.

## Portable or fast, pick one

Fast analytical engines are written in C++ or Rust and compiled for each machine. To run in a browser, they compile to WebAssembly, as DuckDB-Wasm does, and ship a separate build with its own limits. Engines on the JVM, such as Spark and Trino, run on servers but not in a browser.

Scala compiles to three targets: JVM bytecode, JavaScript with [Scala.js](https://www.scala-js.org/), and native code with [Scala Native](https://scala-native.org/). A query engine written in Scala can run on all three, if everything under it runs there too. That is the hard part. An engine needs files, object storage, HTTP, compression, Parquet, and threads, and each platform provides them differently.

## Uni makes every platform look the same

[Uni](https://github.com/wvlet/uni) is a Scala 3 library for the whole stack, from logging and JSON to HTTP, RPC, and cloud data. It gives the engine one API for each platform service and picks the implementation for the platform:

- **Files and object storage.** One `FileSystem` and `ObjectStore` API reads local disk, S3, GCS, and Azure Blob storage.
- **HTTP.** The same client uses the JDK's HTTP client on the JVM, `fetch` in the browser, Node.js's HTTP module in Node.js, and curl in a native binary.
- **Parquet, Iceberg, and Delta Lake.** One reader and writer for the table formats, with its own decoders for Snappy, ZSTD, and LZ4.
- **The best of each platform.** On the JVM, Uni uses native libraries where they help, such as snappy-java for Snappy decoding, as most JVM software does. Elsewhere, it uses its own Scala code.

As a result, about 94% of the engine code is shared by the JVM, JavaScript, and native builds. The rest, about 7,000 lines, bridges differences in threads and file I/O. A Parquet speedup in Uni speeds up the engine on every platform at once. Portable code doesn't have to be slow code either: Uni's ZSTD decompressor, written in Scala, reaches 86 to 89% of the speed of zstd-jni, which calls the native zstd library.

## On the JVM, it is fast

The JVM gives the engine a mature just-in-time compiler, threads on every core, and native libraries where they help. We measured the engine on the JVM against DuckDB, ClickHouse, and DataFusion on TPC-H and TPC-DS, at scale factors 10 and 100, on one NVIDIA DGX Spark. Each number is the sum of the median time of each query:

| Suite | Wvlet (Scala) | DuckDB (C++) | ClickHouse (C++) | DataFusion (Rust) |
| --- | ---: | ---: | ---: | ---: |
| TPC-DS SF10 (99 queries) | **9.1 s** | 10.7 s | 27.9 s | 37.7 s |
| TPC-DS SF100 (99 queries) | **62.4 s** | 71.9 s | 290 s | 835 s |
| TPC-H SF10 (22 queries) | 4.1 s | **4.0 s** | 6.8 s | 7.0 s |
| TPC-H SF100 (22 queries) | 34.1 s | **29.4 s** | 510 s | 70 s |

Wvlet is faster than DuckDB on 70 of the 99 TPC-DS queries at SF10. Each bar below is one query, and a bar below the 1x line means that Wvlet was faster:

![TPC-DS SF10 queries sorted by Wvlet's time divided by DuckDB's time. Wvlet is faster on 70 of the 99 queries.](./tpcds-sf10-per-query.svg)

Two kinds of work got the engine here. Uni's Parquet reader decodes only the rows that a query keeps, keeps strings as dictionary codes, and reads the row groups of one file in parallel. The engine plans joins with the file statistics that Uni reads, sends its join keys into Uni's row filter, and rewrites queries to read less data. It still loses to DuckDB on scans with little else to do, such as TPC-H q1, and on the first query, while the JVM compiles the engine's code. The [engine performance page](/docs/engines/wvlet-engine-performance) has the full setup.

## In the browser, it is just JavaScript

The same engine compiles with Scala.js to about 1.6 MB of JavaScript. [Open the Wvlet Playground](https://wvlet.org/wvlet/playground/) to see it: the page runs the engine itself, with no server and no installation, over TPC-H tables that it generates in the browser. The **Run** buttons in the Wvlet documentation run examples on the same engine, right on the page.

Because the engine is JavaScript, there is no WebAssembly module to load and no bridge between JavaScript and WebAssembly memory. The engine calls the browser's own APIs, such as `fetch`, through Uni.

Outside the browser, the same JavaScript runs in Node.js as the `wvlet` command of the npm package `@wvlet/cli`. Scala Native builds the same engine into a native binary.

## What's next

The engine is still a prototype. Before it is a product, it needs spilling to disk for queries larger than memory, workloads beyond TPC benchmarks, and time in production. The results so far show that one portable codebase can compete with engines built for a single platform.

## Try it

- Open the [Wvlet Playground](https://wvlet.org/wvlet/playground/) and run a query in your browser.
- Install the `wvlet` command by following [Installation](/docs/usage/install), and query the built-in TPC-H data:

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
```

- To build your own portable Scala application, see the [Uni documentation](https://wvlet.org/uni/).

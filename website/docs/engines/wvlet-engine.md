---
sidebar_label: Wvlet Engine
description: "Wvlet's own in-process columnar engine runs Wvlet plans directly on Parquet, Iceberg, JSON, and CSV data, on the JVM, the native CLI, Node.js, and in the browser, with no database or DuckDB required."
---

# Wvlet Engine

The Wvlet engine is the query engine built into Wvlet, and the default of `wvlet run`, the shell, `wvlet build`, and `wvlet flow run`. It reads your files directly and runs inside the `wvlet` process, so there is no database to install and no SQL in between:

```bash
wvlet run "from 'data/orders.parquet' group by status agg _.count"
```

With no data at hand, query the [built-in sample tables](wvlet-engine-sample-data.md):

```bash
wvlet run "from tpch.tiny.orders group by o_orderstatus agg _.count"
```

To query your files and keep tables, continue with [Tables and Files](wvlet-engine-tables.md). The rest of this page describes where the engine runs, what it supports, and its settings.

- **Complete on the standard benchmarks**: it runs all 22 TPC-H and 99 TPC-DS queries.
- **On par with DuckDB at scale factor 10**: vectorized, multi-threaded operators planned by a cost-based optimizer run TPC-DS in 0.85x of DuckDB's time and TPC-H in 1.00x (geometric means). These are numbers for warm processes, with neither engine told any keys. See [Performance](wvlet-engine-performance.md) for the setup.
- **One engine everywhere**: the same Scala codebase runs on the JVM, as a native binary, in Node.js, and in the browser.

## Where it runs

The engine reads Parquet and Iceberg with its own Scala readers, so no platform requires a database or a native library. On the JVM it decodes Snappy-compressed Parquet pages with [snappy-java](https://github.com/xerial/snappy-java) when a native build fits the platform, and uses the pure-Scala decoder otherwise. `-Dwvlet.uni.snappy.useSnappyJava=false` forces the pure-Scala decoder, which the other platforms always use.

- **JVM**: the `wvlet` command (and `wv`, its interactive shell) from Homebrew or a release package ([Installation](../usage/install.md)).
- **Node.js**: `wvlet run` from the npm package `@wvlet/cli`.
- **Native binary**: the Scala Native build of the CLI.
- **Browser**: the [Playground](../usage/playground.md) runs the engine compiled to JavaScript.
- **Your application**: [embed the engine](wvlet-engine-embedding.md) from Java, Scala, Python, or C.
- **GPU (experimental)**: an example module offloads joins and aggregations through cudf. See [GPU Executor](wvlet-engine-gpu.md).

## What it supports

- Queries over files and tables: filters, projections, joins (including ASOF joins), aggregations, window functions, subqueries, `pivot`, `unnest`, lambdas, and `show` commands.
- All 22 TPC-H and 99 TPC-DS queries, and built-in [TPC-H and TPC-DS catalogs](wvlet-engine-sample-data.md) to try them.
- Parquet, Iceberg, JSON, and CSV data, on local disk, https, and S3. See [Tables and Files](wvlet-engine-tables.md) for reading and writing them, and [File formats and options](wvlet-engine-tables-reference.md#file-formats-and-options) for each format.
- Writes to tables, files, and Iceberg tables, table and schema changes, and versioned [L-Store](wvlet-engine-lstore.md) databases. See [Managing Tables and Schemas](../syntax/table-management.md) for the statements.
- Durations (SQL's `INTERVAL`) in columns: `'1 day':duration`, [`x.seconds`, `n.days`, and the other units](../syntax/stdlib.md#data-sizes-elapsed-times-and-counts), DuckDB's `to_seconds(x)` and other `to_*` functions, and `timestamp - timestamp` make them. They compare, sort, and group as DuckDB normalizes them (`1 month` = `30 days` = `720 hours`), add to each other and to dates and timestamps, multiply and divide by numbers, take `min`, `max`, and `avg`, and print as DuckDB does (`1 day 12:00:00`). `x.to_seconds` gives a number of seconds. As in DuckDB, `sum` of durations is an error: use `x.to_seconds.sum`.
- `range(...)` and `generate_series(...)` as tables: `from range(10)`, `from generate_series(1, 9, 2) as t(n)`, or a series per row with `cross join range(n)`. Dates and timestamps step by an interval.

The engine reports an error for recursive CTEs, `execute`, table functions such as `read_csv(...)`, and some engine-specific functions. Map values run, but some map results can differ from DuckDB's. For these, use `-t duckdb` or a DuckDB profile.

Views, `update`, and `import ':memory:' as <name>` work on in-memory tables and last until the session ends. The engine doesn't store views in a database, and changes rows of stored tables with a [merge](../syntax/table-management.md#merge-when-clauses) instead of `update`.

## When a query runs on the engine

- `wvlet run`, the shell, `wvlet build`, and `wvlet flow run` use the engine when you give neither `-t` nor `--profile`. `-t wvlet` selects it explicitly.
- With `--host`, `-t wvlet` sends the query to a [remote wvlet server](../usage/remote-server.md) instead of running it in-process.
- With a Trino or Snowflake profile, a query that reads only local files runs on the engine.
- A profile can hold a `wvlet` connector next to other connectors. `use wvlet` switches to it, and the engine joins tables of different connectors. See [Working with Multiple Connectors](../usage/connectors.md).

## Memory and spilling

On the JVM, the engine writes an operator's input to temporary files when the query's large in-memory structures (join tables, aggregation inputs, sort buffers) would pass half of the JVM's max heap (`-Xmx`). It then processes the input in parts instead of running out of memory.

- Aggregations, hash joins, sorts, and window functions that share a `partition by` key spill this way. Other operators, such as window functions without a shared `partition by` key and top-N rankings, keep their rows in memory.
- A `delete`, a keyed `append to`, and a merge keep the rows of every file that they rewrite in memory, and a changed column type those of the whole table. On a server, a write that needs more than [`--max-query-memory`](../usage/cli-reference.md#wvlet-server-start) for them fails with `RESOURCE_EXHAUSTED` and leaves the table as it was. Change fewer rows at once, or raise the limit.
- The files go in a folder of their own under the system temp folder (`java.io.tmpdir`), readable only by you, and are deleted when the query ends.
- To spill earlier or later, pass a threshold in bytes to the JVM: `JAVA_OPTS=-Dwvlet.engine.spillThreshold=4000000000`. `-Djava.io.tmpdir=<folder>` moves the files. Applications that [embed the engine](wvlet-engine-embedding.md) set both with `WvletEngine.withSpillThreshold` and `withSpillDirectory`.
- The browser and Node.js builds never spill. The Native binary spills only when an embedding application sets a threshold.

## Functions

Queries on the engine can call the [standard library](../syntax/stdlib.md) functions and the functions the engine implements. The engine has its own `wvlet` dialect context: it runs the DuckDB variants of the standard library (`def ... in duckdb`), and an engine-only variant can be written as `def ... in wvlet`. A function it lacks, such as DuckDB's `array_unique`, fails at compile time instead of at run time:

```
[FUNCTION_NOT_FOUND] Function array_unique is not supported by the wvlet engine. Use a standard library function, or run the query on the DuckDB connector (a profile with type: duckdb)
```

When the name is another engine's function that a standard library function covers, the message names that function instead (for example, `count_approx_distinct` for Trino's `approx_distinct`). Calls inside `sql"..."` fragments are not checked until the engine runs them.

A call with arguments the engine doesn't implement, such as DuckDB's `max(x, n)`, fails when the query is planned:

```
max expects 1 argument, but got 2
```

In `sql"..."` fragments and SQL queries, these functions take DuckDB's optional arguments: `trim`, `ltrim`, and `rtrim` the characters to remove, `trunc` a number of digits (a constant one for decimals), `list_sort(xs, 'desc', 'nulls first')` and `list_reverse_sort(xs, 'nulls first')` a constant order, `list_slice(xs, 1, 5, 2)` a step, and `array_length(xs, 1)` a dimension, which must be 1.

The regular expression functions of `sql"..."` fragments and SQL queries (`regexp_matches`, `regexp_replace`, `regexp_extract`, `regexp_extract_all`, `regexp_split_to_array`) take DuckDB's options as a constant last argument, such as `regexp_matches(s, 'abc', 'i')`: `c` and `i` for case-sensitive and case-insensitive matching, `l` for a literal pattern, `s` to let `.` match a newline (`m`, `n`, and `p` undo it), and `g` to replace every match.

Patterns have RE2's syntax, as in DuckDB: `$` matches only at the end of the text, or of a line with `(?m)`. In a replacement, `\0` to `\9` are groups, `\\` is a backslash, and `$` is text. Inline flags other than `i`, `m`, and `s` are rejected. In the browser, `(?m)^` is rejected.

The fraction of `quantile_cont`, `quantile_disc`, `quantile`, and `approx_quantile` and the separator of `string_agg` must be constants. `lag`, `lead`, `ntile`, and `nth_value` read their integer argument from each row.

## Next

- [Tables and Files](wvlet-engine-tables.md): query files, save results, and keep tables across sessions.
- [Sample Data](wvlet-engine-sample-data.md): the built-in TPC-H and TPC-DS tables.
- [Performance](wvlet-engine-performance.md): TPC-H and TPC-DS at scale factor 10, against DuckDB, DataFusion, and Trino.
- [GPU Executor](wvlet-engine-gpu.md): the experimental cudf offload and its DGX Spark results.
- [Running on a Cluster](wvlet-engine-cluster.md): split large queries over several machines.
- [Embedding](wvlet-engine-embedding.md): run the engine inside your application from Java, Scala, Python, or C.

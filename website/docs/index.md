---
description: "Wvlet is a flow-style query language with its own columnar query engine that also compiles to SQL for DuckDB, Trino, Snowflake, and Hive. Start here for the mental model, installation, and a map of the docs."
sidebar_label: Introduction
sidebar_position: 1
title: Introduction
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors
  to="/docs/"
  anchors={{
    'features': '/docs/why-wvlet',
    'documentation-overview': '/docs/#find-your-way',
    'flow-style-query': '/docs/why-wvlet#write-the-steps-in-the-order-they-run',
    'dual-syntax-support-sql-and-wvlet': '/docs/#where-queries-run',
    'column-level-operators': '/docs/why-wvlet#change-one-column-without-listing-the-others',
    'chaining-function-calls': '/docs/why-wvlet#chain-function-calls-with-dots',
    'functional-data-modeling': '/docs/why-wvlet#reuse-queries-as-models',
    'flow-orchestration-experimental': '/docs/why-wvlet#orchestrate-flows',
    'managing-queries-as-a-reusable-module': '/docs/why-wvlet#manage-queries-as-a-module',
    'incremental-processing': '/docs/why-wvlet#build-models-into-tables-incrementally',
    'traditional-sql-limitations': '/docs/why-wvlet#sqls-syntax-doesnt-follow-the-data-flow',
    'modern-sql-challenges': '/docs/why-wvlet#sql-lacks-tools-for-managing-many-queries',
    'write-the-steps-in-the-order-they-run': '/docs/why-wvlet',
    'change-one-column-without-listing-the-others': '/docs/why-wvlet',
    'chain-function-calls-with-dots': '/docs/why-wvlet',
    'reuse-queries-as-models': '/docs/why-wvlet',
    'manage-queries-as-a-module': '/docs/why-wvlet',
    'build-models-into-tables-incrementally': '/docs/why-wvlet',
    'orchestrate-flows-experimental': '/docs/why-wvlet#orchestrate-flows',
    'sqls-syntax-doesnt-follow-the-data-flow': '/docs/why-wvlet',
    'sql-lacks-tools-for-managing-many-queries': '/docs/why-wvlet',
    'one-size-doesnt-fit-all': '/docs/why-wvlet',
    'what-wvlet-adds-to-sql': '/docs/why-wvlet',
    'why-wvlet': '/docs/why-wvlet',
    architecture: '/docs/development/compiler-internals',
  }}
/>

# Introduction

Wvlet (pronounced as weave-let) is a flow-style query language with its own columnar query engine. You write a query in the order the data flows: start from a table, then pass it through one operator per line. The same query runs on the in-process Wvlet engine, with no database to set up, or compiles to SQL for DuckDB, Trino, Snowflake, or Hive.

It addresses three things that make SQL hard to work with: a syntax that doesn't follow the data, no tools for managing many queries, and a different dialect on each engine. [Why Wvlet?](./why-wvlet.md) compares the two side by side.

## How a Wvlet query reads

A Wvlet query reads from top to bottom, like a UNIX pipe. This one counts the 1994 shipments of each shipping mode:

```wvlet run
-- Start with a table scan
from tpch.tiny.lineitem
-- Keep the rows of 1994
where l_shipdate >= '1994-01-01'::date
where l_shipdate < '1995-01-01'::date
-- Make one group per shipping mode
group by l_shipmode
-- Count the rows of each group
agg _.count as cnt
```

Three rules explain every Wvlet query:

- **Each operator takes a table and returns a table.** `where` returns fewer rows, `group by` returns one row per group, and `agg` adds columns to each group. Any operator can follow any other.
- **Each line sees only the line above.** A line works on the columns that the line before it returns, not on the original table.
- **You can stop at any line.** Remove the last lines, or add `describe`, to see the rows or the columns at that point. This is how you build and debug a query one step at a time.

[How a Wvlet query works](./syntax/how-queries-work.md) explains these rules in detail. The example queries the TPC-H tables that every Wvlet engine session can read as `tpch.tiny.<table>` (see the [Quick Start](./syntax/quick-start.md)). Click **Run** to run it in your browser.

## Where queries run

Wvlet runs in many places, and the query stays the same. Pick the one that fits your data:

| Your data or program | Run Wvlet on |
| --- | --- |
| Parquet, Iceberg, JSON, or CSV files, or no data yet | The built-in [Wvlet engine](./engines/wvlet-engine.md), with no setup |
| Tables in a database | [DuckDB](./engines/duckdb.md), [Trino](./engines/trino.md), or [Snowflake](./engines/snowflake.md) |
| Hive, BigQuery, or a tool that takes SQL | [Generated SQL](./usage/cli.md) |
| A Python, Java, Scala, C, or Rust program | The engine [inside your application](./bindings/index.md) |
| Nothing installed | The [playground](./usage/playground.md) in your browser |
| A team that shares data | A [Wvlet server](./usage/server-setup.md), on one host or [a cluster](./engines/wvlet-engine-cluster.md) |

[Run Wvlet Anywhere](./engines/index.md) has the command for each, and shows how to move a query from one to another.

The Wvlet engine is the default of `wvlet run` and the `wvlet` shell (REPL). It runs in-process on the JVM, Node.js, web browsers, or as a native binary, and saves results as files or [Iceberg tables](./engines/wvlet-engine-tables.md#iceberg-tables). It runs all 22 TPC-H and 99 TPC-DS queries. For the other engines, Wvlet compiles the query to their SQL dialect, so it runs where your data already lives. One query can also [join tables from several of them](./usage/federated-queries.md).

Wvlet reads SQL too. `.sql` files go through the same compiler as `.wv` files and have the same features, including running on the Wvlet engine. `wvlet to_wvlet` converts existing SQL into flow-style queries, so you can adopt Wvlet one query at a time. See [Coming from SQL](./syntax/coming-from-sql.md).

## Find your way

| You want to | Read |
| --- | --- |
| Write your first query | [Install](./usage/install.md) `wvlet`, then the ten-minute [Quick Start](./syntax/quick-start.md) |
| Use Wvlet with your database, application, or server | [Run Wvlet Anywhere](./engines/index.md) |
| See how Wvlet compares with SQL | [Why Wvlet?](./why-wvlet.md) |
| Look up an operator or a function | [Syntax](./syntax/index.md) and the [Standard Library](./syntax/stdlib.md) |
| Learn the language in order | [How a query works](./syntax/how-queries-work.md), then the pages after it |
| Query files and keep tables | [Tables and Files](./engines/wvlet-engine-tables.md) |
| Build models and schedule jobs | [Pipelines](./syntax/pipelines.md): [models](./syntax/data-models.md), [builds](./syntax/model-pipelines.md), and [flows](./syntax/flow.md) |
| Move a dbt project to Wvlet | [Coming from dbt](./syntax/coming-from-dbt.md) |
| Join tables of several databases | [Connect Data Sources](./connectors/index.md) |
| Let an AI agent write queries | [Wvlet for AI Agents](./for-ai-agents.md) |
| Look up a command, or set up an editor | [CLI Reference](./usage/cli-reference.md) and the [VS Code Extension](./usage/vscode.md) |
| Learn how Wvlet works, or contribute | [Design Philosophy](./development/design.md) and [Building Wvlet](./development/build.md) |

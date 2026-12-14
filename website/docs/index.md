---
description: "Wvlet is a flow-style query language with its own columnar query engine that also compiles to SQL for DuckDB, Trino, Snowflake, and Hive. Start here to learn the language, find a guide, or look up an operator."
sidebar_label: Introduction
sidebar_position: 1
title: Introduction
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors map={{
  'why-wvlet': '/docs/development/design#why-wvlet',
  'traditional-sql-limitations': '/docs/development/design#traditional-sql-limitations',
  'modern-sql-challenges': '/docs/development/design#modern-sql-challenges',
  'one-size-doesnt-fit-all': '/docs/development/design#one-size-doesnt-fit-all',
  'architecture': '/docs/development/design#architecture',
  'features': '/docs/book/thinking-in-flows',
  'flow-style-query': '/docs/book/thinking-in-flows',
  'dual-syntax-support-sql-and-wvlet': '/docs/syntax/coming-from-sql',
  'column-level-operators': '/docs/book/thinking-in-flows#change-the-columns-you-need-and-keep-the-rest',
  'chaining-function-calls': '/docs/book/first-analysis#keep-the-orders-of-1995',
  'functional-data-modeling': '/docs/syntax/data-models',
  'flow-orchestration-experimental': '/docs/syntax/flow',
  'managing-queries-as-a-reusable-module': '/docs/syntax/data-models#sharing-models-across-files',
  'incremental-processing': '/docs/syntax/model-pipelines#incremental-models',
}} />

# Introduction

Wvlet (pronounced weave-let) is a query language for tables. A Wvlet query starts from a table and applies one operator per line, in the order the data flows:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
group by o_orderpriority
agg _.count as orders
order by o_orderpriority
```

Read it from top to bottom: read the orders, keep those of 1995, group them by priority, count each group, and sort. Each line works on the result of the line above it, so you can stop at any line and look at the data so far.

## Where queries run

- **The Wvlet engine** runs queries inside the `wvlet` process, on macOS, Linux, Windows, Node.js, and in web browsers. It reads Parquet, Iceberg, JSON, and CSV files, and saves results as files, tables, and databases, with no database server to set up. It is the default.
- **[Connectors](./connectors/index.md)** compile the same query to the SQL of [DuckDB](./engines/duckdb.md), [Trino](./engines/trino.md), [Snowflake](./engines/snowflake.md), or Hive, so it runs where your data already is.

Wvlet also reads SQL. A `.sql` file runs like a `.wv` file, and `wvlet to_wvlet` converts a SQL query into a Wvlet query, so you can adopt Wvlet one query at a time. See [Coming from SQL](./syntax/coming-from-sql.md).

## How these docs are organized

- **[The Wvlet Book](./book/index.md)** teaches the language in order, from the first query to scheduled pipelines. Start here if you are new to Wvlet.
- **Guides** show how to do one task, such as querying files, connecting to Trino, or building models like a dbt project.
- **[Reference](./syntax/index.md)** lists every operator, function, command, and option, for when you know what you are looking for.
- **Internals** explain how the engine and the compiler work, the [design choices](./development/design.md) behind the language, and how to [build Wvlet](./development/build.md).

## Where to start

- New to Wvlet: read [Getting started](./book/getting-started.md), the first chapter of the book.
- Know SQL and want the short version: read [Thinking in flows](./book/thinking-in-flows.md), then [Coming from SQL](./syntax/coming-from-sql.md).
- No installation: open the [playground](pathname:///playground/), which runs queries in your browser.
- Using an AI coding agent: see [For AI agents](./for-ai-agents.md).

---
description: "The Wvlet Book teaches Wvlet from the first query to scheduled pipelines, one idea per chapter, with examples you can run in your browser."
sidebar_label: About the book
---

# The Wvlet Book

This book teaches Wvlet from your first query to pipelines that rebuild tables on a schedule. Each chapter adds one idea and builds on the chapters before it, so read them in order the first time. Later, use the [documentation](../index.md), such as [Query syntax](../syntax/query-syntax.md) and the [standard library](../syntax/stdlib.md), to look up an operator, a function, or an option.

## Who this book is for

You know what a table is, and you have filtered or summed one, in SQL, a spreadsheet, or a dataframe library. You don't need to know SQL. When a Wvlet idea has a SQL counterpart, the book names it, so SQL users can map what they already know.

## How to read the examples

Most examples query the TPC-H sample tables, such as `tpch.tiny.orders` and `tpch.tiny.customer`. Every Wvlet session can read them, so the examples need no setup. An example with a **Run** button runs in your browser on the same engine as the `wvlet` command. Click **Run** to see its result, or **Open in Playground** to change the query and run it again.

Try changing the examples. A query that fails to compile tells you which column or table it could not find, and that error is often the fastest way to learn how an operator works.

## Chapters

1. [Getting started](./getting-started.md): install `wvlet`, run a query in the shell, in the browser, and from a file.
2. [A first analysis](./first-analysis.md): answer one business question by growing a query a line at a time.
3. [Thinking in flows](./thinking-in-flows.md): how each line turns one table into the next, and why the order of lines matters.

The chapters below are being written. Until each one is ready, its link goes to the page that covers the topic today.

4. Values and expressions: types, null, and method calls such as `name.upper`. See [Query syntax: expressions](../syntax/query-syntax.md#expressions) and [Standard library](../syntax/stdlib.md).
5. Grouping, aggregation, and windows: what a group holds, and windows that keep every row. See [`group by`](../syntax/query-syntax.md#group-by) and [Window functions](../syntax/window.md).
6. Combining tables: joins, `concat`, `unnest`, and `pivot`. See [`join`](../syntax/query-syntax.md#join) and [AsOf join](../syntax/asof-join.md).
7. Naming and reusing queries: values, models with parameters, and functions. See [Data models](../syntax/data-models.md).
8. Where data lives: files, tables, and databases. See [Tables and files](../engines/wvlet-engine-tables.md).
9. Running on other engines: the same query on DuckDB, Trino, or Snowflake. See [Connectors](../connectors/index.md).
10. Testing queries: check a result as the query runs. See [Test syntax](../syntax/test-syntax.md).
11. Building pipelines: build a folder of models in dependency order. See [Model pipelines](../syntax/model-pipelines.md).
12. Orchestrating with flows: stages, retries, and schedules. See [Flows](../syntax/flow.md).

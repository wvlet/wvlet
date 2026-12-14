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
    'features': '/docs/#what-wvlet-adds-to-sql',
    'flow-style-query': '/docs/#write-the-steps-in-the-order-they-run',
    'dual-syntax-support-sql-and-wvlet': '/docs/#where-queries-run',
    'column-level-operators': '/docs/#change-one-column-without-listing-the-others',
    'chaining-function-calls': '/docs/#chain-function-calls-with-dots',
    'functional-data-modeling': '/docs/#reuse-queries-as-models',
    'flow-orchestration-experimental': '/docs/#orchestrate-flows-experimental',
    'managing-queries-as-a-reusable-module': '/docs/#manage-queries-as-a-module',
    'incremental-processing': '/docs/#build-models-into-tables-incrementally',
    'traditional-sql-limitations': '/docs/#sqls-syntax-doesnt-follow-the-data-flow',
    'modern-sql-challenges': '/docs/#sql-lacks-tools-for-managing-many-queries',
  }}
/>

# Introduction

Wvlet (pronounced as weave-let) is a flow-style query language with its own columnar query engine. You write a query in the order the data flows: start from a table, then pass it through one operator per line. The same query runs on the in-process Wvlet engine, with no database to set up, or compiles to SQL for DuckDB, Trino, Snowflake, or Hive.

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

[How a Wvlet query works](./syntax/how-queries-work.md) explains these rules in detail. The examples on this page query the TPC-H tables that every Wvlet engine session can read as `tpch.tiny.<table>` (see the [Quick Start](./syntax/quick-start.md)). Click **Run** to run one in your browser.

## Where queries run

You choose where a query runs:

- **The Wvlet engine** runs in-process on the JVM, Node.js, web browsers, or as a native binary. It is the default of `wvlet run` and the `wvlet` shell (REPL), reads Parquet, Iceberg, JSON, and CSV files with no database to set up, and saves results as files or [Iceberg tables](./engines/wvlet-engine-tables.md#iceberg-tables). It runs all 22 TPC-H and 99 TPC-DS queries. See [Wvlet Engine](./engines/wvlet-engine.md).
- **[Connectors](./connectors/)**: Wvlet compiles the same query to the SQL dialect of [DuckDB](./engines/duckdb.md), [Trino](./engines/trino.md), [Snowflake](./engines/snowflake.md), or Hive, so it runs where your data already lives.

Wvlet reads SQL too. `.sql` files go through the same compiler as `.wv` files and have the same features, including running on the Wvlet engine. `wvlet to_wvlet` converts existing SQL into flow-style queries, so you can adopt Wvlet one query at a time. See [Coming from SQL](./syntax/coming-from-sql.md). To embed Wvlet in your own application, see [Language Bindings](./bindings/).

## Documentation overview

The sidebar follows the order in which most people use Wvlet:

- **Get Started**: [install](./usage/install) `wvlet` and run the [Quick Start](./syntax/quick-start.md) on built-in sample data.
- **Language**: the [Syntax](./syntax/index.md) page listing every operator, [how a query works](./syntax/how-queries-work.md), then one page per topic in reading order, and the [standard library](./syntax/stdlib.md).
- **Tables and Databases**: query files, save results as [tables and files](./engines/wvlet-engine-tables.md), and keep versioned databases.
- **Pipelines**: [choose between models, builds, and flows](./syntax/pipelines.md), define [models](./syntax/data-models.md), [build them](./syntax/model-pipelines.md) in dependency order, and schedule [flows](./syntax/flow.md).
- **Connectors**: run the same queries on [DuckDB, Trino, or Snowflake](./connectors/), or join tables across them.
- **Tools and Integrations**: the CLI, VS Code, and [language bindings](./bindings/).
- **Internals**: how the [Wvlet engine](./engines/wvlet-engine.md) and compiler work, and how to [build Wvlet](./development/build.md).

## What Wvlet adds to SQL

Each section below shows one thing that is shorter or safer to write in Wvlet than in SQL, with a link to the page that explains it.

### Write the steps in the order they run

The query above starts with `from` and adds steps in the order they run. You can add an operator to the end, or comment out the last lines, without rewriting the query. To learn the operators, see [Syntax](./syntax) and the [Design Philosophy](./development/design).

### Change one column without listing the others

Column-level operators change only the columns they name, and every other column passes through:

```wvlet run
from tpch.tiny.lineitem
-- Add a new column
add l_quantity * l_extendedprice as revenue
-- Rename a column
rename l_shipdate as ship_date
-- Exclude a column
exclude l_comment
-- Move columns to the left
shift l_orderkey, revenue, ship_date
limit 5
```

In SQL, the same query enumerates every column in each query stage:

```sql
select * from
  (select l_orderkey, revenue, ship_date, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode from
    (select l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, ship_date, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, revenue from
      (select l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate as ship_date, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment, revenue from
        (select *, l_quantity * l_extendedprice as revenue from lineitem))))
limit 5
```

See [Rows and columns](./syntax/rows-and-columns.md).

### Chain function calls with dots

Call a function on a value with a dot, and chain the calls from left to right:

```wvlet run
from tpch.tiny.lineitem
group by l_shipmode
agg _.count, l_quantity.sum.round(0)
```

In SQL, every function call is nested in parentheses, which takes more cursor and eye movement to write and read:

```sql
-- You need to wrap each function call with parentheses (More cursor movements!)
select l_shipmode, count(*), round(sum(l_quantity), 0)
from lineitem
group by l_shipmode
```

See the [Standard Library](./syntax/stdlib.md).

### Reuse queries as models

A model is a named query that can take parameters, like a function that returns a table. See [Data Models](./syntax/data-models.md) for models, functions, and table declarations:

```wvlet run
model customers_in(nation_id: long) = {
  from tpch.tiny.customer
  where c_nationkey = nation_id
}

-- Call the model, and join it with another table
from customers_in(1) as c
join tpch.tiny.nation as n on c.c_nationkey = n.n_nationkey
select c.c_name, n.n_name
limit 3
```

When the query compiles to SQL, the call is replaced with the model's query, and `nation_id` with the value you pass, `1`.

### Manage queries as a module

Queries saved as `.wv` files in a local folder work as a module. Models defined in one file can be referenced from other files in the same folder, and `package` / `import` organize them into namespaces:

```wvlet
-- lib/persons.wv
package example

model adults = {
  from persons
  where age >= 18
}
```

```wvlet
-- report.wv
import example.*

from adults
```

Modules resolve from the local project folder. To share models across projects, such as one pipeline template run for many tenants, keep the shared `.wv` files in the same repository or vendor them in (a copy or a git submodule), and pass per-tenant settings as model parameters.

### Build models into tables, incrementally

Mark models with `with { materialized: 'table' }` and run `wvlet build` to persist them in dependency order, like a dbt project. See [Model Pipelines](./syntax/model-pipelines).

Mark a model with `materialized: 'incremental'`, and `wvlet build` keeps its table up to date by applying only what changed in its sources since the last build. You write only the model's query, with no watermark columns or `is_incremental()` filters:

```wvlet
model daily_sales with { materialized: 'incremental' } = {
  from orders
  where status = 'paid'
  group by order_date
  agg amount.sum as total
}
```

When rows are appended to `orders`, the build updates the totals of only the days the new paid orders fall on. When `orders` is unchanged, the build skips the model:

```
flow build (run: ...):
  stage daily_sales: success (attempts: 1), incremental (4 changes)
```

Scans, filters, projections, `concat`, inner joins, aggregations, and `distinct` are refreshed incrementally; other queries are rebuilt, and the build says why. See [Incremental models](./syntax/model-pipelines#incremental-models).

### Orchestrate flows (experimental)

Organize queries into data pipelines with `flow` and `stage` constructs, including retries, timeouts, scheduling, sensors, and failure notifications:

```wvlet
flow daily_report with {
  schedule: cron('0 2 * * *')  -- 2 AM daily
  concurrency: 1
} = {
  stage extract = from raw_events | where event_date = current_date
  stage load = from extract | append to daily_summary
  stage fallback if extract.failed = from backup_events | append to daily_summary
}
```

Flow orchestration is experimental. See [Flows](./syntax/flow) for details, and share syntax feedback on [this tracking issue](https://github.com/wvlet/wvlet/issues/2021).

## Why Wvlet?

Wvlet queries (saved as .wv files) describe data processing pipelines in the order they run. The Wvlet engine runs them directly, or the compiler turns them into SQL query sequences for a SQL engine.

### SQL's syntax doesn't follow the data flow

SQL's syntax often does not match the semantic order of data processing. Here is an example cited from _[A Critique of Modern SQL And A Proposal Towards A Simple and Expressive Query Language (CIDR '24)](https://www.cidrdb.org/cidr2024/papers/p48-neumann.pdf)_:

<center>
![semantic-order](./img/sql-semantic-order.png)
</center>

In SQL, the syntactic order of `SELECT ...` statements does not align with the actual data flow inside SQL engines.

Wvlet starts queries with `from ...` (a table scan), then passes the rows through later operators such as `where`, `group by`, and `select`. This resembles passing table values through [a UNIX pipe](https://en.wikipedia.org/wiki/Pipeline_(Unix)):

```wvlet
-- Starts from table scan
from (table name)
where column = 'filtering condition'
...
where (more filtering conditions)
-- Grouping records by keys
group by key1, key2, ...
-- HAVING clause after group by
where (conditions for groups)
-- Specify columns to output
select c1, c2, ...
order by (ordering columns...)
```

This flow-style syntax lets you write complex queries in a natural order, and add operators in the middle of a query to test or debug its data. Google's SQL has adopted the same flow style with its pipe syntax: _[SQL Has Problems. We Can Fix Them: Pipe Syntax In SQL (VLDB 2024)](https://research.google/pubs/sql-has-problems-we-can-fix-them-pipe-syntax-in-sql/)_.

### SQL lacks tools for managing many queries

The SQL standard (e.g., SQL-92) lacks essential features for managing multiple queries, such as:

- Reusing and generating queries
- Multi-query optimization, like incremental processing and pipeline execution
- Debugging or testing capabilities

SQL was not designed for today's complex data analytics needs. Wvlet modernizes the [50-year-old SQL](https://dl.acm.org/doi/10.1145/3649887), making it more intuitive and functional while incorporating software engineering best practices.

For more on Wvlet's motivation and design, see the presentation slides at Trino Summit 2024:

<center>
<iframe class="speakerdeck-iframe" frameborder="0" src="https://speakerdeck.com/player/4148a46ee4f24fb0816d1207439cbd33" title="Wvlet: A New Flow-Style Query Language For Functional Data Modeling and Interactive Data Analysis - Trino Summit 2024" allowfullscreen="true" ></iframe>
</center>

### One size doesn't fit all

No single engine fits every workload. An in-process columnar engine suits local files and applications, a GPU suits heavy joins and aggregations, and a warehouse suits data that already lives there. Wvlet keeps one language across these choices, so each workload can run where it runs best:

- The Wvlet engine runs multi-threaded on the JVM and as a native binary, and the same engine compiled to JavaScript runs in Node.js and in the browser; the [playground](./usage/playground.md) runs queries in your browser with no server.
- An experimental GPU backend offloads joins and aggregations to NVIDIA GPUs (cudf), and falls back to the CPU for what the device can't run.
- For data in a warehouse, the compiler generates SQL for DuckDB, Trino, Snowflake, or Hive.

## Architecture

The Wvlet compiler parses `.wv` and `.sql` files, resolves names and types against the catalog and the [standard library](./syntax/stdlib.md), and produces a logical plan. The plan then either runs on the Wvlet engine or becomes SQL for a SQL engine. You can specify the directory to scan for .wv files with the `-w (workdir)` option.

```mermaid
flowchart LR
  subgraph wvlet[" "]
    query("Flow-style query<br/><small>.wv · .sql files</small>")
    compiler("Compiler<br/><small>parse · type check</small>")
    stdlib("Standard library")
    engine("Wvlet engine<br/><small>JVM · Node.js · browser · native</small>")
    sqlgen("SQL generator")
  end
  sql("DuckDB<br/>Trino<br/>Snowflake<br/>Hive")

  query ==>|Query| compiler
  stdlib -.- compiler
  compiler ==>|Logical plan| engine
  compiler ==>|Logical plan| sqlgen
  sqlgen ==>|SQL| sql

  classDef stage font-weight:600
  classDef lib font-weight:600
  classDef target font-weight:600
  class query,compiler,engine,sqlgen stage
  class stdlib lib
  class sql target
  linkStyle default stroke:#e6ad1f,stroke-width:4px
  linkStyle 1 stroke:#7f9aa0,stroke-width:2px,stroke-dasharray:4 4
```

- __Logical Plan__: Represents relational operators (e.g., scan, filter, projection) in a tree structure.
- __Wvlet Engine__: Optimizes the logical plan and executes it on columnar data in the same process.
- __SQL Generator__: Turns the logical plan into SQL statements in the target engine's dialect.
- [__Standard Library__](./syntax/stdlib.md): Provides common data type definitions with convenient operators while handling differences between SQL dialects.

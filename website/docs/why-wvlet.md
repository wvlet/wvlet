---
title: Why Wvlet?
sidebar_label: Why Wvlet?
description: "Why Wvlet redesigns SQL: queries that read in the order the data flows, tools for reusing and building many queries, and one language across engines, each compared with SQL."
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors
  to="/docs/why-wvlet"
  anchors={{'orchestrate-flows-experimental': '/docs/why-wvlet#orchestrate-flows'}}
/>

# Why Wvlet?

SQL is 50 years old, and three of its problems show up in everyday analytics work: its syntax doesn't follow the data, it has no tools for managing many queries, and each engine speaks its own dialect. This page takes them in turn and shows what Wvlet does instead: [one language](#one-language-for-the-whole-work) from the first look at the data to the tables you keep. Click **Run** to run an example in your browser.

## SQL's syntax doesn't follow the data flow

SQL's syntax often does not match the semantic order of data processing. Here is an example cited from _[A Critique of Modern SQL And A Proposal Towards A Simple and Expressive Query Language (CIDR '24)](https://www.cidrdb.org/cidr2024/papers/p48-neumann.pdf)_:

<center>
![semantic-order](./img/sql-semantic-order.png)
</center>

In SQL, the syntactic order of `SELECT ...` statements does not align with the actual data flow inside SQL engines.

Wvlet starts queries with `from ...` (a table scan), then passes the rows through later operators such as `where`, `group by`, and `select`. This resembles passing table values through [a UNIX pipe](https://en.wikipedia.org/wiki/Pipeline_(Unix)):

```wvlet skip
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

### Write the steps in the order they run

A Wvlet query starts with `from` and adds steps in the order they run. You can add an operator to the end, or comment out the last lines, without rewriting the query. To learn the operators, see [Syntax](./syntax) and the [Design Philosophy](./development/design).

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

## SQL lacks tools for managing many queries

The SQL standard (e.g., SQL-92) lacks essential features for managing multiple queries, such as:

- Reusing and generating queries
- Multi-query optimization, like incremental processing and pipeline execution
- Debugging or testing capabilities

SQL was not designed for today's complex data analytics needs. Wvlet modernizes the [50-year-old SQL](https://dl.acm.org/doi/10.1145/3649887), making it more intuitive and functional while incorporating software engineering best practices.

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

Mark models with `with { materialized: 'table' }` and run `wvlet build` to persist them in dependency order. See [Model Pipelines](./syntax/model-pipelines).

Mark a model with `materialized: 'incremental'`, and `wvlet build` keeps its table up to date by applying only what changed in its sources since the last build. You write only the model's query, with no watermark columns or filters for new rows:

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
build (run: ...) in target/lstore:
  main.daily_sales  120 rows  85ms  incremental (4 changes)
Built 1 model in 1.32s
```

Scans, filters, projections, `concat`, inner and left joins, aggregations, `distinct`, and window functions with `partition by` are refreshed incrementally; other queries are rebuilt, and the build says why. See [Incremental models](./syntax/model-pipelines#incremental-models).

### Orchestrate flows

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

See [Flows](./syntax/flow).

## One language for the whole work

Work with data often needs one tool for exploring, another for building tables, another for testing them, and another for scheduling. A query then has to be rewritten each time it moves. In Wvlet, the query you explore with is the one you name, test, build, and schedule:

| You want to | Write |
| --- | --- |
| Explore a table or a file | A query in the [REPL](./usage/repl.md), one operator at a time |
| Use a query again | A [`model`](./syntax/data-models.md) with a name and parameters |
| Check a result | A [`test`](./syntax/test-syntax.md) in the query, or on the rows that a build wrote |
| Keep results as tables | A `materialized` model, built with [`wvlet build`](./syntax/model-pipelines.md) |
| Run steps on a schedule | A [`flow`](./syntax/flow.md) |
| Join tables of several databases | One [query across databases](./usage/federated-queries.md) |
| Search text, or find similar items | [Full-text](./syntax/full-text-search.md), [vector](./syntax/vector-search.md), and [hybrid](./syntax/hybrid-search.md) search operators, on the Wvlet engine |

The compiler checks columns and types across all of them. When it knows the columns of the source tables, renaming a column in a model reports the queries, tests, and flows that still use the old name.

## One size doesn't fit all

No single engine fits every workload. An in-process columnar engine suits local files and applications, a GPU suits heavy joins and aggregations, and a warehouse suits data that already lives there. Wvlet keeps one language across these choices, so each workload can run where it runs best:

- The Wvlet engine runs multi-threaded on the JVM and as a native binary, and the same engine compiled to JavaScript runs in Node.js and in the browser; the [playground](./usage/playground.md) runs queries in your browser with no server.
- A GPU backend offloads joins and aggregations to NVIDIA GPUs (cudf), and falls back to the CPU for what the device can't run.
- For data in a warehouse, the compiler generates SQL for DuckDB, Trino, Snowflake, or Hive.

[Run Wvlet Anywhere](./engines/index.md) shows how to run a query on each engine.

## Learn more

For more on Wvlet's motivation and design, see the presentation slides at Trino Summit 2024:

<center>
<iframe class="speakerdeck-iframe" frameborder="0" src="https://speakerdeck.com/player/4148a46ee4f24fb0816d1207439cbd33" title="Wvlet: A New Flow-Style Query Language For Functional Data Modeling and Interactive Data Analysis - Trino Summit 2024" allowfullscreen="true" ></iframe>
</center>

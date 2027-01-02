---
description: "A hands-on Wvlet tutorial: start the Wvlet shell, query the built-in TPC-H tables on the Wvlet engine with no setup, and build flow-style queries step by step."
sidebar_label: Quick Start
sidebar_position: 1
title: Quick Start
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors
  to="/docs/syntax/quick-start"
  anchors={{
    'a-walk-through-example': '/docs/syntax/quick-start#run-your-first-queries',
    'writing-queries': '/docs/syntax/quick-start#write-a-query-one-line-at-a-time',
    'exploring-data': '/docs/syntax/quick-start#look-inside-a-query',
    'reusing-queries': '/docs/syntax/quick-start#reuse-queries',
    'saving-queries-in-wv-files': '/docs/syntax/quick-start#save-queries-in-wv-files',
  }}
/>

# Quick Start

This tutorial takes about ten minutes. You run queries on built-in sample data, look at a table's columns and rows in the middle of a query, and save a query to reuse it. By the end, you can read and write the flow-style queries that the rest of these docs use.

## Run your first queries

If you haven't installed the `wvlet` command, [install Wvlet](../usage/install.md) first. `wv` starts an [interactive shell](../usage/repl.md) that runs queries on the in-process [Wvlet engine](../engines/wvlet-engine.md), so there is no database to set up.

Every Wvlet engine session can read a generated [TPC-H benchmark](https://www.tpc.org/tpch/) data set as `tpch.<scale>.<table>`. This tutorial uses the smallest one, `tpch.tiny` (scale factor 0.01). Rows are generated in memory while a query reads them, so nothing is written to disk. See [Built-in tpch and tpcds catalogs](../engines/wvlet-engine-sample-data.md) for larger scale factors and the TPC-DS tables.

:::tip
The shell's prompt is `wv>`. To run one query without the shell, use `wvlet run`, for example `wvlet run "from tpch.tiny.customer limit 3"`.
:::

Start the shell:

```bash
$ wv
```

*Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).*

Type each query below at the `wv>` prompt and end it with `;`. While you type a multi-line query, the shell starts each new line with `│`, which isn't part of the query. Each example shows its result, computed on the same engine; click **Run** to run it again in your browser, or click into the query to edit and run it in place.

To list the tables, use `show tables in`:

```wvlet run
show tables in tpch.tiny
```

The simplest form of queries is `from (table name)`:

```wvlet run
from tpch.tiny.customer
```

This query returns all the columns in the `customer` table. If the query result doesn't fit to the screen, the Wvlet shell enters [UNIX `less` command](https://en.wikipedia.org/wiki/Less_(Unix)) mode, which allows you to navigate table data using arrow keys, page up/down keys, and the `q` key to exit the mode. See [Interactive Shell](../usage/repl.md) for the list of the available shortcut keys.

To limit the number of rows to display, you can use the `limit` operator:

```wvlet run
from tpch.tiny.customer
limit 3
```

To select specific columns, you can use the `select` operator:

```wvlet run
from tpch.tiny.customer
select c_name, c_nationkey
limit 5
```

To select specific rows from the table, you can use the `where` operator:

```wvlet run
from tpch.tiny.customer
where c_nationkey = 1
select c_name, c_address
limit 5
```

## Write a query one line at a time

Each line of a query usually holds one [relational operator](./how-queries-work.md), which takes the table from the line above and returns a new table. So you can read a query from top to bottom, and grow it by adding a line at the end.

### One-Liner Queries

Newlines, however, are not mandatory. You can fit the whole query within a single line, which is convenient for quick data exploration:

```wvlet run
from tpch.tiny.customer where c_mktsegment = 'HOUSEHOLD' limit 5
```

### Adding Comments

The multi-line syntax is convenient for improving the readability of your queries. As Wvlet adopts a flow-style syntax, you can add comments to each line of the query:

```wvlet run
from tpch.tiny.customer
-- Select customers for each market segment, e.g., HOUSEHOLD, BUILDING, etc.
group by c_mktsegment
-- Report the number of customers in each market segment
agg _.count as customer_count
```

Comments in Wvlet start with `--` and continue to the end of the line.

## Look inside a query

Because every line returns a table, you can stop at any line and look at its columns or its rows. This is the fastest way to find a mistake in a long query.

### Describing Table Schema

To learn about the table schema, the list of columns and types in the table, you can use the `describe` operator:

```wvlet run
from tpch.tiny.customer
describe
```

`describe` is also a relational operator, which can be filtered by the `where` operator:

```wvlet run
from tpch.tiny.customer
describe
where column_name like '%name%'
```

### Quick Schema Check

A more convenient way to see the table schema is to use `ctrl-j ctrl-d` shortcut keys in the Wvlet shell:

```wvlet
from tpch.tiny.customer -- Press ctrl-j ctrl-d here
where c_nationkey = 1
select c_name, c_nationkey
limit 5
```

The shell shows the schema of `from tpch.tiny.customer`:

```wvlet run
from tpch.tiny.customer
describe
```

`ctrl-j ctrl-d` internally runs `(the query fragment up to the current line) describe` to show the schema of the current query fragment.

You can also check the schema in the middle of a query:

```wvlet
from tpch.tiny.customer
where c_nationkey = 1
select c_name, c_nationkey -- Press ctrl-j ctrl-d here
limit 5
```

The shell shows the schema of the query up to the `select` line:

```wvlet run
from tpch.tiny.customer
where c_nationkey = 1
select c_name, c_nationkey
describe
```

### Test Run to Peek Data

While editing queries, you will often need to look at the actual data. Type `ctrl-j` `ctrl-t` (test run) to see the intermediate query results at the line:

```wvlet
from tpch.tiny.customer -- Type ctrl-j ctrl-t here
where c_nationkey = 1
select c_name, c_nationkey
limit 5
```

The shell shows the rows of `from tpch.tiny.customer`:

```wvlet run
from tpch.tiny.customer
```

Test run is useful to refine your query as you add more relational operators:

```wvlet
from tpch.tiny.customer
select c_custkey, c_name, c_nationkey -- Type ctrl-j ctrl-t here
```

The shell shows the rows of the query up to that line:

```wvlet run
from tpch.tiny.customer
select c_custkey, c_name, c_nationkey
```

## Reuse queries

In Wvlet, you can name a query using the `select as` operator, and read it by that name in the subsequent queries:

```wvlet
from tpch.tiny.customer
where c_nationkey = 1
-- Name the query as domestic_customer
select as domestic_customer
```

The named query runs each time a subsequent query reads it:

```wvlet run
from tpch.tiny.customer
where c_nationkey = 1
select as domestic_customer;

from domestic_customer
limit 5
```

Unlike SQL views, which are registered to the system catalog, named queries are available only in the current scope (e.g., the current Wvlet shell session). See [Naming and reusing queries](./data-models.md) for `val`, `with`, and models.

## Save queries in .wv files

If you want to reuse the query in other sessions or share it with others, you can save the query to a file with the `.wv` extension:

```wvlet title="my_query.wv"
from tpch.tiny.customer
where c_nationkey = 1
```

Queries in `.wv` files can be loaded in the `from` operator:

```wvlet
-- Load the query written in my_query.wv file
from 'my_query.wv'
```

In the Wvlet shell, .wv files are loaded from the current directory. If you want to load files from other directories, use the `-w (working directory)` option to specify the base directory. To run a query file from the command line, use `wvlet run --file my_query.wv`.

:::tip
You can also define reusable data models and functions that accept parameters. Wvlet finds data models defined in `.wv` files in the working directory. See [Data Models](./data-models.md) for more details.
:::

## Next Steps

- [How a Wvlet query works](./how-queries-work.md) starts the Language section, which explains each operator in turn, and [Syntax](./index.md) lists them all.
- [Save Tables in a Database](../usage/databases.md) keeps results as versioned tables in a folder, with the `wvlet` CLI.
- [Tables and Files](../engines/wvlet-engine-tables.md) shows how to query your own Parquet, CSV, JSON, and Iceberg files, save results, and keep tables across sessions.
- [Run Wvlet Anywhere](../engines/index.md) shows how to run the same queries on DuckDB, Trino, or Snowflake, in your application, or on a server.

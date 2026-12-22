---
sidebar_label: Syntax
title: Syntax
description: "Every Wvlet operator and statement on one page: from, where, select, add, group by, agg, join, concat, order by, limit, table writes, and catalog commands, with the SQL equivalent of each and a link to the page that explains it."
---

import MovedAnchors from '@site/src/components/MovedAnchors';
import {syntaxIndexAnchors} from '@site/src/components/MovedAnchors/syntaxAnchors';
import HighlightInlineCode from '@site/src/components/HighlightInlineCode';

<MovedAnchors to="/docs/syntax/rows-and-columns" anchors={syntaxIndexAnchors} />

# Syntax

This page lists every Wvlet operator and statement, with its SQL equivalent, so you can look one up by name. Each entry links to the page that explains it with examples. To learn how operators fit together, start with [How a Wvlet query works](./how-queries-work.md).

A Wvlet query starts from a table and applies one operator per line, in the order the data flows. Most operators map to a SQL clause, so SQL users can read a query on sight. Chaining operators works like chaining calls on a [pandas DataFrame](https://pandas.pydata.org/docs/user_guide). Operator keywords are lower case.

```wvlet run
from nation
where n_regionkey = 1
add n_name.length as name_len
order by name_len desc
```

<HighlightInlineCode className="wv-syntax-tables">

## At a glance

| Operator | Description | SQL equivalent | Example |
| --- | --- | --- | --- |
| **Data sources** | | | |
| [`from`](./rows-and-columns.md#read-data-with-from) | Read data from a table or file | `SELECT * FROM` | `from customers` |
| [`with`](./data-models.md#name-a-subquery-with-with) | Define a reusable subquery | `WITH ... AS` | `with t as { from users }` |
| [`show tables`](./statements.md#list-tables-schemas-and-catalogs) | List available tables | `SHOW TABLES` | `show tables` |
| **Filtering and selection** | | | |
| [`where`](./rows-and-columns.md#keep-rows-with-where) | Filter rows | `WHERE` | `where age > 21` |
| [`select`](./rows-and-columns.md#select) | Choose columns | `SELECT` | `select name, age` |
| [`limit`](./rows-and-columns.md#sort-and-limit-rows) | Limit row count | `LIMIT` | `limit 10` |
| [`sample`](./rows-and-columns.md#sample-rows) | Random sampling | `TABLESAMPLE` | `sample 1000` |
| **Column operations** | | | |
| [`add`](./rows-and-columns.md#add) | Add new columns | `SELECT *, expr AS` | `add price * 0.9 as discounted` |
| [`exclude`](./rows-and-columns.md#exclude-rename-and-shift) | Remove columns | - | `exclude password` |
| [`rename`](./rows-and-columns.md#exclude-rename-and-shift) | Rename columns | `AS` | `rename user_id as id` |
| [`shift`](./rows-and-columns.md#exclude-rename-and-shift) | Reorder columns | - | `shift name, email` |
| **Aggregation** | | | |
| [`group by`](./aggregation.md#group-by-keeps-the-keys-agg-adds-to-them) | Group rows | `GROUP BY` | `group by category` |
| [`agg`](./aggregation.md#group-by-keeps-the-keys-agg-adds-to-them) | Add aggregations | `SELECT agg_func()` | `agg _.count, revenue.sum` |
| [`pivot`](./aggregation.md#turn-values-into-columns-with-pivot) | Pivot table | `PIVOT` | `pivot on month` |
| **Joining data** | | | |
| [`join`](./joins.md#inner-join) | Inner join | `JOIN` | `join orders on id = user_id` |
| [`left join`](./joins.md#left-join) | Left outer join | `LEFT JOIN` | `left join orders on ...` |
| [`concat`](./joins.md#stack-rows-with-concat) | Union all | `UNION ALL` | `concat { from archive }` |
| **Transformation** | | | |
| [`order by`](./rows-and-columns.md#sort-and-limit-rows) | Sort rows | `ORDER BY` | `order by created_at desc` |
| [`dedup`](./rows-and-columns.md#remove-duplicate-rows-with-dedup) | Remove duplicates | `DISTINCT` | `dedup` |
| [`unnest`](./unnest.md) | Expand arrays | `UNNEST` | `unnest(tags)` |
| [`apply`](./data-models.md#functions-and-query-fragments) | Apply a query fragment or a built-in operator | - | `apply reachable(src, dst)` |

## Read data

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`from table`](./rows-and-columns.md#read-data-with-from) | Read from a table | `SELECT * FROM table` |
| [`from 'file.parquet'`](./rows-and-columns.md#read-files) | Read from a file | - |
| [`from 'query.wv'`](./data-models.md#save-a-query-in-a-wv-file) | Read the result of a saved query | - |
| [`from [[...]]`](./rows-and-columns.md#read-inline-rows) | Read from inline values | `VALUES (...)` |
| [`with alias as { query }`](./data-models.md#name-a-subquery-with-with) | Define a reusable subquery | `WITH alias AS (query)` |
| [`from sql"..."`](./rows-and-columns.md#read-the-result-of-raw-sql) | Execute raw SQL | - |
| [`from sql"..." in connector`](./data-models.md#run-a-model-on-a-connector) | Send raw SQL to a connector of the profile | - |

## List the catalog

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`show tables`](./statements.md#list-tables-schemas-and-catalogs) | List all tables in the current schema | `SHOW TABLES` |
| [`show tables in schema`](./statements.md#list-tables-schemas-and-catalogs) | List tables in a specific schema | `SHOW TABLES IN schema` |
| [`show schemas`](./statements.md#list-tables-schemas-and-catalogs) | List all schemas in the catalog | `SHOW SCHEMAS` |
| [`show schemas in catalog`](./statements.md#list-tables-schemas-and-catalogs) | List schemas in a specific catalog | `SHOW SCHEMAS IN catalog` |
| [`show catalogs`](./statements.md#list-tables-schemas-and-catalogs) | List all available catalogs | `SHOW CATALOGS` |
| [`show models`](./statements.md#list-tables-schemas-and-catalogs) | List all available models | - |
| [`describe table`](./statements.md#inspect-a-query) | Show a table's or query's schema | `DESCRIBE table` |

## Filter and select rows

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`where condition`](./rows-and-columns.md#keep-rows-with-where) | Filter rows by condition | `WHERE condition` |
| [`select col1, col2`](./rows-and-columns.md#select) | Select specific columns | `SELECT col1, col2` |
| [`select *`](./rows-and-columns.md#select) | Select all columns | `SELECT *` |
| [`select distinct cols`](./rows-and-columns.md#select) | Select unique values | `SELECT DISTINCT cols` |
| [`limit n`](./rows-and-columns.md#sort-and-limit-rows) | Limit to n rows | `LIMIT n` |
| [`sample n`](./rows-and-columns.md#sample-rows) | Random sample of n rows | `TABLESAMPLE` |
| [`sample n%`](./rows-and-columns.md#sample-rows) | Random sample percentage | `TABLESAMPLE n PERCENT` |
| [`sample rendezvous(n%) by keys`](./rows-and-columns.md#rendezvous-sampling) | Sample the rows of n% of the key values, consistently across relations | `WHERE hash(seed, keys) < ...` |
| [`sample rendezvous(k) by keys`](./rows-and-columns.md#at-most-k-rows-per-key) | At most k rows per key value (user-contribution bounding) | `row_number() OVER (PARTITION BY keys ...) <= k` |
| [`exists { subquery }`](./expressions.md#conditions) | Check if a subquery has results | `EXISTS (subquery)` |

## Change columns

These operators change columns without changing the number of rows.

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`add expr as name`](./rows-and-columns.md#add) | Add a column to the right | `SELECT *, expr AS name` |
| [`add to left expr as name`](./rows-and-columns.md#add) | Add a column to the left | `SELECT expr AS name, *` |
| [`exclude col1, col2`](./rows-and-columns.md#exclude-rename-and-shift) | Remove specific columns | - |
| [`rename old as new`](./rows-and-columns.md#exclude-rename-and-shift) | Rename columns | `old AS new` |
| [`shift col1, col2`](./rows-and-columns.md#exclude-rename-and-shift) | Move columns to the left | - |
| [`shift to right cols`](./rows-and-columns.md#exclude-rename-and-shift) | Move columns to the right | - |

## Group and aggregate

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`group by cols`](./aggregation.md) | Group rows by columns | `GROUP BY cols` |
| [`agg expr1, expr2`](./aggregation.md) | Add aggregation expressions | `SELECT agg_func(...)` |
| `where` after `agg` | [Filter groups](./aggregation.md#filter-groups-with-where-after-agg) | `HAVING` |
| [`count`](./aggregation.md#count-rows-with-count) | Count all rows | `SELECT COUNT(*)` |
| [`pivot on col`](./aggregation.md#turn-values-into-columns-with-pivot) | Pivot table on column values | `PIVOT` |
| [`unpivot val for col in (...)`](./aggregation.md#turn-columns-into-rows-with-unpivot) | Unpivot columns to rows | `UNPIVOT` |

Common aggregation functions, used in `agg` after `group by`:

- `_.count`: count rows in the group
- `column.sum`: sum of column values
- `column.avg`: average of column values
- `column.min` / `column.max`: min and max values
- `column.count_distinct`: count distinct values
- `column.to_array`: collect values into an array
- `column.max_by(other)` / `column.min_by(other)`: value of `column` at the max or min of `other`

The [standard library](./stdlib.md#aggregate) lists the rest.

## Combine tables

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`join table on condition`](./joins.md#inner-join) | Inner join | `JOIN table ON condition` |
| [`left join table on condition`](./joins.md#left-join) | Left outer join | `LEFT JOIN table ON condition` |
| [`right join table on condition`](./joins.md#right-join) | Right outer join | `RIGHT JOIN table ON condition` |
| [`cross join table`](./joins.md#cross-join) | Cartesian product | `CROSS JOIN table` |
| [`asof join`](./asof-join.md) | Time-based join | - |
| [`concat { query }`](./joins.md#stack-rows-with-concat) | Union all results | `UNION ALL` |
| [`intersect { query }`](./joins.md#compare-rows-with-intersect-and-except) | Set intersection | `INTERSECT` |
| [`except { query }`](./joins.md#compare-rows-with-intersect-and-except) | Set difference | `EXCEPT` |

## Sort and transform rows

| Operator | Description | SQL equivalent |
| --- | --- | --- |
| [`order by col desc`](./rows-and-columns.md#sort-and-limit-rows) | Sort descending | `ORDER BY col DESC` |
| [`order by col asc`](./rows-and-columns.md#sort-and-limit-rows) | Sort ascending | `ORDER BY col ASC` |
| [`dedup`](./rows-and-columns.md#remove-duplicate-rows-with-dedup) | Remove duplicate rows | `SELECT DISTINCT *` |
| [`unnest(array_col)`](./unnest.md) | Expand an array to rows | `UNNEST(array_col)` |
| [`apply name(args)`](./data-models.md#functions-and-query-fragments) | Apply a query fragment, or a built-in operator such as the [graph](./graphs.md) and [interval](./intervals.md) operators | - |
| [`agg_func(expr) over (...)`](./window.md) | Window function | `OVER (...)` |

## Test and debug

| Operator | Description | Use case |
| --- | --- | --- |
| [`test condition`](./test-syntax.md) | Assert test conditions | Testing queries |
| [`debug { query }`](./statements.md#inspect-a-query) | Debug intermediate results | Debugging |
| [`describe`](./statements.md#inspect-a-query) | Show query schema | Understanding output columns |
| [`explain query`](./statements.md#inspect-a-query) | Show the query plan | Query optimization |
| [`explain analyze query`](./statements.md#find-out-why-a-query-is-slow) | Run the query and show each operator's rows and time | Finding what is slow |
| [`explain sql"..."`](./statements.md#inspect-a-query) | Explain raw SQL | SQL debugging |
| [`\| function(args)`](./data-models.md#functions-and-query-fragments) | Apply a table function or query fragment | Custom transformations |

## Write data

These operators save or change data. Each also has a block form that leads with the effect (`save to t { query }`); see [Managing Tables and Schemas](table-management.md).

| Operator | Description | Notes |
| --- | --- | --- |
| [`save to table`](./table-management.md#write-query-results-to-tables) | Create a new table | Overwrites if exists |
| [`save to table if not exists`](./table-management.md#seeding-a-table-once) | Seed a table once | No-op when the table exists |
| [`save to 'file.parquet'`](./table-management.md#write-files-and-iceberg-tables) | Save to a file | Supports various formats |
| [`save as view name`](./table-management.md#views) | Create or replace a view | Exports the query to SQL consumers |
| [`append to table`](./table-management.md#write-query-results-to-tables) | Append to an existing table | Creates the table if missing (declared shape wins) |
| [`append to table on keys`](./table-management.md#keyed-append-insert-or-update) | Insert-or-update by key | Lowered to `MERGE INTO` |
| [`update col = expr, ...`](./table-management.md#update-rows) | Update matching rows | From the source table, like `delete` |
| [`delete`](./table-management.md#delete-rows) | Delete matching rows | From the source table |

## Manage tables and schemas

Native statements for schemas, tables, and views; see [Managing Tables and Schemas](table-management.md) for the full guide.

| Statement | Description |
| --- | --- |
| [`table users = { id: int, ... }`](./types.md#declaring-table-schemas) | Declare a table shape (side-effect-free; used for type checking and auto-creation) |
| [`trait ip_address extends string = { def ... }`](./types.md#traits-method-interfaces) | Declare a method interface attached to a type |
| [`table backup like users`](./table-management.md#reuse-columns-with-like) | Declare a second table with the same columns |
| [`create schema s [in 'uri'] [if not exists] [with k: v]`](./table-management.md#schemas) / [`drop schema s [if exists] [with cascade: true]`](./table-management.md#schemas) | Schema lifecycle, locations, and engine options |
| [`create table t`](./table-management.md#create-and-drop-tables) / [`... if not exists`](./table-management.md#create-and-drop-tables) / [`create or replace table t`](./table-management.md#create-and-drop-tables) | SQL-equivalent table creation from a declaration |
| [`drop table t [if exists]`](./table-management.md#create-and-drop-tables) / [`truncate t`](./table-management.md#create-and-drop-tables) | Remove a table / delete all rows |
| [`reshape t { add c: type / rename a as b / exclude c / set or drop c not null / set c = value / drop c default }`](./table-management.md#change-a-tables-columns) | Evolve a table's columns |
| [`rename table a to b`](./table-management.md#rename-tables-and-schemas) / [`rename schema a to b`](./table-management.md#rename-tables-and-schemas) | Rename catalog objects |
| [`drop view v [if exists]`](./table-management.md#views) | Remove a view |
| [`import database 'file.duckdb' as name`](./table-management.md#attach-other-databases) | Attach an external database under an alias (`use '...' as name` is the older spelling) |
| [`use connector c`](../connectors/index.md#use-several-connectors) / [`use schema s`](../connectors/index.md#use-several-connectors) / [`use database name`](../connectors/index.md#use-several-connectors) / [`use device gpu`](../connectors/index.md#use-several-connectors) | Switch the current connector, schema, imported database, or device (the last two on the [Wvlet engine](../engines/wvlet-engine-tables.md)); bare `use x` is a shorthand, an error when x names more than one of a device, an imported database, and a connector |

## Define and script

| Statement | Description | See |
| --- | --- | --- |
| `val name = expr` | Name a value | [Naming and Reusing Queries](./data-models.md#name-a-value-or-a-table-with-val) |
| `val t(a, b) = [[...], ...]` | Name a table of constant rows | [Naming and Reusing Queries](./data-models.md#name-a-value-or-a-table-with-val) |
| `select as name` | Name a query result for the session | [Naming and Reusing Queries](./data-models.md#name-a-result-with-select-as) |
| `model name(params) = { query }` | Define a reusable query | [Naming and Reusing Queries](./data-models.md#define-a-model) |
| `def name(params) = expr` | Define a function or query fragment | [Functions and query fragments](./data-models.md#functions-and-query-fragments) |
| `apply name(args)` | Apply a query fragment | [Functions and query fragments](./data-models.md#functions-and-query-fragments) |
| `for x in values { ... }` | Repeat statements once per value | [Statements and Scripts](./statements.md#for-loops) |
| `-- comment`, `--- doc ---` | Comments and documentation comments | [Statements and Scripts](./statements.md#write-comments) |

[Expressions and Types](./expressions.md) lists the expression syntax: literals, quoting, casts, conditions, arrays, structs, and lambdas.

</HighlightInlineCode>

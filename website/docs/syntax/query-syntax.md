---
sidebar_label: Query Syntax
description: "Reference for every Wvlet operator and expression: from, where, select, add, group by, agg, join, concat, order by, limit, and how each maps to SQL."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Query Syntax

A Wvlet query starts from a table and applies one operator per line, in the order the data flows. Most operators map to a SQL clause, so SQL users can read a query on sight. Chaining operators works like chaining calls on a [pandas DataFrame](https://pandas.pydata.org/docs/user_guide).

This page lists every operator and expression. For a guided tour, start with the [Quick Start](./quick-start.md).

## Quick Navigation

- [Operator Quick Reference](#operator-quick-reference)
- [Data Source Operators](#data-source-operators)
- [Filtering & Selection](#filtering--selection)
- [Column Operations](#column-operations)
- [Aggregation & Grouping](#aggregation--grouping)
- [Joining & Combining Data](#joining--combining-data)
- [Sorting & Transformation](#sorting--transformation)
- [Advanced Operations](#advanced-operations)
- [Update Operations](#update-operations)
- [Table Management](#table-management)
- [Comments](#comments)
- [Expressions](#expressions)
- [Common Query Patterns](#common-query-patterns)

## Operator Quick Reference

### Core Operators at a Glance

| Operator | Description | SQL Equivalent | Example |
|----------|-------------|----------------|----------|
| **Data Sources** | | | |
| `from` | Read data from table/file | `SELECT * FROM` | `from customers` |
| `with` | Define reusable subquery | `WITH ... AS` | `with t as { from users }` |
| `show tables` | List available tables | `SHOW TABLES` | `show tables` |
| **Filtering & Selection** | | | |
| `where` | Filter rows | `WHERE` | `where age > 21` |
| `select` | Choose columns | `SELECT` | `select name, age` |
| `limit` | Limit row count | `LIMIT` | `limit 10` |
| `sample` | Random sampling | `TABLESAMPLE` | `sample 1000` |
| **Column Operations** | | | |
| `add` | Add new columns | `SELECT *, expr AS` | `add price * 0.9 as discounted` |
| `exclude` | Remove columns | - | `exclude password` |
| `rename` | Rename columns | `AS` | `rename user_id as id` |
| `shift` | Reorder columns | - | `shift name, email` |
| **Aggregation** | | | |
| `group by` | Group rows | `GROUP BY` | `group by category` |
| `agg` | Add aggregations | `SELECT agg_func()` | `agg _.count, revenue.sum` |
| `pivot` | Pivot table | `PIVOT` | `pivot on month` |
| **Joining Data** | | | |
| `join` | Inner join | `JOIN` | `join orders on id = user_id` |
| `left join` | Left outer join | `LEFT JOIN` | `left join orders on ...` |
| `concat` | Union all | `UNION ALL` | `concat { from archive }` |
| **Transformation** | | | |
| `order by` | Sort rows | `ORDER BY` | `order by created_at desc` |
| `dedup` | Remove duplicates | `DISTINCT` | `dedup` |
| `unnest` | Expand arrays | `UNNEST` | `unnest(tags)` |

### Typical Flow of a Wvlet Query

Wvlet queries start with the
`from` keyword, and you can chain multiple relational operators to process the input data and generate output data. Here's a typical flow:

```wvlet
from ...         -- Scan the input data
where ...        -- Apply filtering conditions
where ...        -- [optional] Apply more filtering conditions
add   ... as ... -- Add new columns
group by ...     -- Group rows by the given columns
agg ...          -- Add group aggregation expressions, such as _.count and amount.sum
where ...        -- Apply filtering conditions for groups (HAVING clause in SQL)
exclude ...      -- Remove columns from the output
shift ...        -- Shift the column position to the left
select ...       -- Select columns to output
order by ...     -- Sort the rows by the given columns
limit ...        -- Limit the number of rows to output
```

Unlike SQL, whose queries always must follow the `SELECT ... FROM ... WHERE ... GROUP BY ... ORDER BY ... LIMIT ...` structure, Wvlet uses the flow-style syntax to match the order of data processing order as much as possible, facilitating more intuitive query writing. A query should have a `from` statement to read the data, but
`select` is not mandatory in Wvlet.

## Relational Operators

In Wvlet, you need to use __lower-case__ keywords for SQL-like operators. Operators are organized by their primary function to help you find what you need quickly.

## Data Source Operators

These operators help you access and explore data sources in your environment.

### Catalog Discovery

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__show__ tables](#show-tables) | List all tables in current schema | `SHOW TABLES` |
| [__show__ tables __in__ `schema`](#show-tables) | List tables in specific schema | `SHOW TABLES IN schema` |
| [__show__ schemas](#show-schemas) | List all schemas in catalog | `SHOW SCHEMAS` |
| [__show__ schemas __in__ `catalog`](#show-schemas) | List schemas in specific catalog | `SHOW SCHEMAS IN catalog` |
| [__show__ catalogs](#show-catalogs) | List all available catalogs | `SHOW CATALOGS` |
| __show__ models | List all available models | - |
| __describe__ `table` | Show table/query schema | `DESCRIBE table` |

### Reading Data

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__from__ `table`](#from) | Read from table | `SELECT * FROM table` |
| [__from__ `'file.parquet'`](#from) | Read from file | - |
| [__from__ `[[...]]`](#from) | Read from inline values | `VALUES (...)` |
| [__with__ `alias` __as__ { `query` }](#with) | Define reusable subquery | `WITH alias AS (query)` |
| __from__ sql"..." | Execute raw SQL | - |
| [__from__ sql"..." __in__ `connector`](data-models.md#run-a-model-on-a-connector) | Send raw SQL to a connector of the profile | - |

## Filtering & Selection

These operators help you filter rows and select specific columns from your data.

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__where__ `condition`](#where) | Filter rows by condition | `WHERE condition` |
| [__select__ `col1`, `col2`](#select) | Select specific columns | `SELECT col1, col2` |
| __select__ * | Select all columns | `SELECT *` |
| __select distinct__ `cols` | Select unique values | `SELECT DISTINCT cols` |
| [__limit__ `n`](#limit) | Limit to n rows | `LIMIT n` |
| [__sample__ `n`](#sample) | Random sample of n rows | `TABLESAMPLE` |
| [__sample__ `n%`](#sample) | Random sample percentage | `TABLESAMPLE n PERCENT` |
| [__sample__ rendezvous(`n%`) by `keys`](#rendezvous-sampling) | Sample the rows of n% of the key values, consistently across relations | `WHERE hash(seed, keys) < ...` |
| [__sample__ rendezvous(`k`) by `keys`](#at-most-k-rows-per-key) | At most k rows per key value (user-contribution bounding) | `row_number() OVER (PARTITION BY keys ...) <= k` |
| __exists__ { `subquery` } | Check if subquery has results | `EXISTS (subquery)` |

## Column Operations

These operators help you manipulate columns without changing the number of rows.

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__add__ `expr` __as__ `name`](#add) | Add column to the right | `SELECT *, expr AS name` |
| [__add to left__ `expr` __as__ `name`](#add-to-left) | Add column to the left | `SELECT expr AS name, *` |
| [__exclude__ `col1`, `col2`](#exclude) | Remove specific columns | - |
| [__rename__ `old` __as__ `new`](#rename) | Rename columns | `old AS new` |
| [__shift__ `col1`, `col2`](#shift) | Move columns to left | - |
| __shift to right__ `cols` | Move columns to right | - |

## Aggregation & Grouping

These operators help you aggregate data and perform group operations.

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__group by__ `cols`](#group-by) | Group rows by columns | `GROUP BY cols` |
| [__agg__ `expr1`, `expr2`](#agg) | Add aggregation expressions | `SELECT agg_func(...)` |
| [__count__](#count) | Count all rows | `SELECT COUNT(*)` |
| [__pivot on__ `col`](#pivot) | Pivot table on column values | `PIVOT` |
| [__unpivot__ `val` __for__ `col` __in__ (...)](#unpivot) | Unpivot columns to rows | `UNPIVOT` |

### Common Aggregation Functions

When using `agg` after `group by`, you can use these aggregation functions:

- `_.count` - Count rows in group
- `column.sum` - Sum of column values
- `column.avg` - Average of column values
- `column.min` / `column.max` - Min/max values
- `column.count_distinct` - Count distinct values
- `column.to_array` - Collect values into an array
- `column.max_by(other)` / `column.min_by(other)` - Value of `column` at the max/min of `other`

## Joining & Combining Data

These operators help you combine data from multiple sources.

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__join__ `table` __on__ `condition`](#join) | Inner join | `JOIN table ON condition` |
| [__left join__ `table` __on__ `condition`](#join) | Left outer join | `LEFT JOIN table ON condition` |
| __right join__ `table` __on__ `condition` | Right outer join | `RIGHT JOIN table ON condition` |
| __cross join__ `table` | Cartesian product | `CROSS JOIN table` |
| [__asof join__](asof-join.md) | Time-based join | - |
| [__concat__ { `query` }](#concat) | Union all results | `UNION ALL` |
| [__intersect__ { `query` }](#intersect) | Set intersection | `INTERSECT` |
| [__except__ { `query` }](#except) | Set difference | `EXCEPT` |

## Sorting & Transformation

These operators help you sort and transform your data.

| Operator | Description | SQL Equivalent |
|----------|-------------|----------------|
| [__order by__ `col` __desc__](#order-by) | Sort descending | `ORDER BY col DESC` |
| [__order by__ `col` __asc__](#order-by) | Sort ascending | `ORDER BY col ASC` |
| [__dedup__](#dedup) | Remove duplicate rows | `SELECT DISTINCT *` |
| [__unnest__(`array_col`)](unnest.md) | Expand array to rows | `UNNEST(array_col)` |
| [__connected_components__(`src`, `dst`)](connected-components.md) | Group linked ids into components | `WITH RECURSIVE` (DuckDB) |
| [__reachable__(`src`, `dst`)](reachable.md) | Every node downstream of each node, with its depth | `WITH RECURSIVE` |
| [__interval_depth__(`start`, `end`)](intervals.md) | Number of open intervals at each start or end | Window running sum |
| [__interval_merge__(`start`, `end`)](intervals.md) | Merge overlapping intervals into covered ranges | Window gaps-and-islands |

## Advanced Operations

These operators provide advanced functionality for testing and debugging.

| Operator | Description | Use Case |
|----------|-------------|----------|
| [__test__ `condition`](test-syntax.md) | Assert test conditions | Testing queries |
| __debug__ { `query` } | Debug intermediate results | Debugging |
| __\|__ `function(args)` | Apply table function | Custom transformations |

## Update Operations

These operators allow you to save or modify data. Each also has a block form that leads with the
effect (`save to t { query }`); see [Managing Tables and Schemas](table-management.md).

| Operator | Description | Notes |
|----------|-------------|-------|
| __save to__ `table` | Create new table | Overwrites if exists |
| __save to__ `table` __if not exists__ | Seed a table once | No-op when the table exists |
| __save to__ `'file.parquet'` | Save to file | Supports various formats |
| __save as view__ `name` | Create or replace a view | Exports the query to SQL consumers |
| __append to__ `table` | Append to existing table | Creates the table if missing (declared shape wins) |
| __append to__ `table` __on__ `keys` | Insert-or-update by key | Lowered to `MERGE INTO` |
| __update__ `col = expr, ...` | Update matching rows | From source table, like `delete` |
| __delete__ | Delete matching rows | From source table |

## Table Management

Native statements for schemas, tables, and views — see
[Managing Tables and Schemas](table-management.md) for the full guide.

| Statement | Description |
|-----------|-------------|
| `table users = { id: int, ... }` | Declare a table shape (side-effect-free; used for type checking and auto-creation) |
| `trait ip_address extends string = { def ... }` | Declare a method interface attached to a type — see [Data Models](data-models.md) |
| `table backup like users` | Declare a second table with the same columns |
| `create schema s [in 'uri'] [if not exists] [with k: v]` / `drop schema s [if exists] [with cascade: true]` | Schema lifecycle, locations, and engine options |
| `create table t` / `... if not exists` / `create or replace table t` | SQL-equivalent table creation from a declaration |
| `drop table t [if exists]` / `truncate t` | Remove a table / delete all rows |
| `reshape t { add c: type / rename a as b / exclude c / set or drop c not null / set c = value / drop c default }` | Evolve a table's columns |
| `rename table a to b` / `rename schema a to b` | Rename catalog objects |
| `drop view v [if exists]` | Remove a view |
| `import database 'file.duckdb' as name` | Attach an external database under an alias (`use '...' as name` is the older spelling) |
| `use connector c` / `use schema s` / `use database name` / `use device gpu` | Switch the current connector, schema, imported database, or device (the last two on the [Wvlet engine](../engines/wvlet-engine-tables.md)); bare `use x` is a shorthand, an error when x names more than one of a device, an imported database, and a connector |

## Inspection Commands

These commands help you understand query structure and data.

| Operator | Description | Use Case |
|----------|-------------|----------|
| __describe__ `query` | Show query schema | Understanding output columns |
| __explain__ `query` | Show logical plan | Query optimization |
| __explain__ sql"..." | Explain raw SQL | SQL debugging |

## Comments

Wvlet supports two types of comments for documenting your queries:

### Single-line Comments (`--`)

Use double hyphens (`--`) for single-line comments. Everything after `--` on the same line is treated as a comment and ignored during query execution:

```wvlet
-- This is a single-line comment
from customers
where age > 18  -- Filter for adults only
-- Another comment
select name, email
```

### Documentation Comments (`---`)

Use triple hyphens (`---`) for documentation comments, especially for documenting models. These comments support Markdown formatting and are used for generating documentation:

```wvlet
---
## Customer Analysis Model

This model provides filtered customer data for analytics:

- Includes only active customers
- Excludes test accounts
- Adds calculated fields for analysis

Example usage:
  from customer_analysis
  where signup_date >= '2024-01-01':date
---
model customer_analysis = {
  from customers
  where status = 'active'
  where email not like '%test%'
  add current_date - signup_date as days_since_signup
}
```

Documentation comments are particularly useful for:
- Describing the purpose and usage of models
- Providing examples of how to use the model
- Documenting data transformations and business logic
- Adding metadata for team collaboration

## Expressions

One of the major difference from traditional SQL is that wvlet uses single or double quoted strings for representing string values and back-quoted strings for referencing column or table names, which might contain space or special characters.

| Operator                                              | Description                                                                                                                                              |
|:------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| 'single quote'                                        | String literal for string values and file names                                                                                                           |
| "double quote"                                        | Same as single quote strings                                                                                                                             |
| """triple quote string"""                             | Multi-line strings                                                                                                                                       |
| \`(back quote)\`                                      | Column or table name, which requires quotations                                                                                                          |
| __sql__"`sql expr`"                                   | SQL expression used for inline expansion                                                                                                                 |
| __sql__" ... $\{`expr`\} ..."                         | Interpolated SQL expression with embedded expressions                                                                                                    |
| __s__"... $\{expr\} ..."                              | Interpolated strings with expressions                                                                                                                    |
| __s__\`... $\{expr\} ...\`                            | Interpolated backquote strings with expressions                                                                                                          |
| [`expr`, ...]                                         | Array value                                                                                                                                              |
| [[`expr`, ...], ...]                                  | Array of arrays for representing table records                                                                                                           |
| \{`key`\: `value`, ...\}                              | Struct (row) value                                                                                                                                       |
| `_`                                                   | Underscore refers to the previous input                                                                                                                  |
| `agg_func(expr)` over (partition by ... order by ...) | [Window functions](window.md) for computing aggregate values computed from the entire query result. This follows similar window function syntax with SQL |
| `_1`, `_2`, ...                                       | Refers to 1-origin grouping keys in the preceding `group by` clause                                                                                      |
| `1`, `2`, ...                                         | Refers to 1-origin column index for `order by` clause                                                                                                    |
| `expr`::`type`                                        | Type cast the value to the target type. Equivalent to cast(`expr` as `type`) in SQL                                                                      |
| '2025-01-01'::date                                    | Cast the string to a date value                                                                                                                          |
| '1 year':duration, '30 days':duration                 | A duration (SQL's interval) value. Supports units: day, days, hour, hours, minute, minutes, second, seconds, month, months, year, and years. A date plus a duration is a timestamp on the Wvlet engine and DuckDB. Trino gives a date and accepts only day, month, and year durations there        |

:::note Type Annotations vs Type Casting
Single colon `:` is used for **type annotations** in declarations, such as `param: int` and `val name: string`, while double colon `::` is used for **runtime type casting**, such as `value::int` and `'2025-01-01'::date`.
:::
### Variable Definition

You can define a variable using `val` keyword:

```wvlet
-- Define a new variable
val name = 'wvlet'

-- Variable is evaluated once before running the query
select s"Hello ${x}!" as msg
-- Returns [['Hello wvlet!']]
```

#### Table Variable Constants

You can also define table constants using the `val` keyword with column names and data:

```wvlet
-- Basic table value constant
val products(id, name, price) = [
  [1, "Laptop", 999.99],
  [2, "Mouse", 29.99],
  [3, "Keyboard", 79.99],
]

from products
where _.price > 50
-- Returns [[1, "Laptop", 999.99], [3, "Keyboard", 79.99]]
```

You can specify type annotations for table columns:

```wvlet run
-- With type annotations
val users(id:int, name:string, active:boolean) = [
  [1, "Alice", true],
  [2, "Bob", false],
]

from users
where active = true
-- Returns [[1, "Alice", true]]
```

This syntax allows you to define inline data tables that can be referenced in your queries, which is particularly useful for testing, small lookup tables, or providing sample data.

### For Loops

A `for` loop repeats a block of statements once per value. Use it when the same steps apply to
several tables, dates, or tenants, instead of copying the block:

```wvlet
for d in ['2026_09_01', '2026_09_02', '2026_09_03'] {
  from s`events_${d}`
  where status = 'ok'
  group by user_id
  agg _.count as cnt
  add d as dt
  append to daily_summary
}
```

The loop variable behaves like a `val` that is visible only inside the loop body. You can use it
in expressions, in `s"..."` strings, and in backquote-interpolated table names, including
`save to` and `append to` targets.

The values can come from an array, a `val` holding an array, an array computed by a
function such as `range(1, 4)` (integers from 1 up to, but not including, 4), or a parenthesized
query. A computed array or a query is evaluated once before the loop starts. For a single-column
query, the loop variable is bound to each value. For a query with several columns, it is bound to
each row, and the body reads the columns as fields (`p.dt`):

```wvlet
val regions = ['us', 'eu', 'jp']

for r in regions {
  from sales
  where region = r
  save to s`sales_${r}`
}

-- Iterate over a range of integers: 1, 2, 3
for i in range(1, 4) {
  from s`shard_${i}`
  append to all_shards
}

-- Iterate over values discovered at run time
for t in (from tenants where active select tenant_id order by tenant_id) {
  from s`tenant_${t}`.orders
  agg _.count as orders
  add t as tenant_id
  append to order_counts
}

-- Iterate over rows: each column is a field of the loop variable
for p in (from partitions select dt, region) {
  from events
  where dt = p.dt and region = p.region
  save to s`events_${p.dt}_${p.region}`
}
```

To stop early, add `until (<query>)`. After each iteration the query runs, with the loop variable bound and the iteration's writes visible, and the loop ends once it returns a row. Reaching the last value without a stop is not an error. This repeats a step until it converges, up to a cap:

```wvlet
-- At most 20 passes; stop after the first pass that changed nothing
for i in range(1, 21) until (from passes where pass = i and changed = 0) {
  run flow merge_pass(pass = i)
}
```

`wvlet compile` can't check the condition without running the queries, so it generates every iteration of a loop over constant values and warns.

Iterations run one after another in order, and an error stops the loop. The body can contain any
statements, including `test` assertions (checked on every iteration; expected values must be
constants, not the loop variable) and nested `for` loops. To transform the rows of a table, use
relational operators such as `select` and `add` instead — a `for` loop repeats statements, not rows.

### String Concatenation

`+` concatenates when either side is a string, and `s"..."` concatenates its parts. Non-string
values are cast to strings, and NULL counts as an empty string, unlike SQL's `||`, so every engine
returns the same result:

```wvlet
select 'order-' + 2024           -- 'order-2024'
select 'hello' + null            -- 'hello'
select s"id: ${null}!"           -- 'id: !'
```

To get NULL when an operand is NULL, test it first: `if x is null then null else 'id: ' + x`.

### Conditional Expressions

| Operator                             | Description                                                                      |
|--------------------------------------|----------------------------------------------------------------------------------|
| `expr` __and__ `expr`                | Logical AND                                                                      |
| `expr` __or__  `expr`                | Logical OR                                                                       |
| __not__ `expr`                       | Logical NOT                                                                      |
| !`expr`                              | Logical NOT                                                                      |
| `expr` __is__ `expr`                 | Equality check                                                                   |
| `expr` __=__ `expr`                  | Equality check                                                                   |
| `expr` __is not__ `expr`             | Inequality check                                                                 |
| `expr` __!=__ `expr`                 | Inequality check                                                                 |
| `expr` __is null__                   | True if the expression is null                                                   |
| `expr` __= null__                    | True if the expression is null                                                   |
| `expr` __is not null__               | True if the expression is not null                                               |
| `expr` __!= null__                   | True if the expression is not null                                               |
| `expr` __in__ (`v1`, `v2`, ...)      | True if the expression value is in the given list                                |
| `expr` __in__ \{ from ... \}         | True if the expression value is in the given list provided by a sub query        |
| `expr` __not in__ (`v1`, `v2`, ...)  | True if the expression is not in the given list                                  |
| `expr` __between__ `v1` __and__ `v2` | True if the expression value is between v1 and v2, that is, v1 &le; (value) &le; v2 |
| `expr` __like__ `pattern`            | True if the expression matches the given pattern, such as `'abc%'`              |
| `expr` __like__ `pattern` __escape__ `char` | Like with escape character for escaping wildcards, such as `'ab\_c' escape '\'`|
| `expr` __not like__ `pattern`        | True if the expression does not match the given pattern                          |
| `expr` __not like__ `pattern` __escape__ `char` | Not like with escape character for escaping wildcards                    |
| __exists__ \{ from ... \}            | True if the subquery returns any rows                                            |
| __not exists__ \{ from ... \}        | True if the subquery returns no rows                                             |

#### If Expression

`if ... then .. else` expression can be used to switch the output value based on the condition:

```wvlet run
from lineitem
select
  if l_returnflag = 'A' then 1 else 0
  as return_code
```

The `if` expression can be nested as follows:

```wvlet run
from lineitem
select
  if l_returnflag = 'A' then 1
  else if l_returnflag = 'R' then 2
  else 0
  as return_code
```

#### Case Expression

To switch the output value based on the input value, you can use the `case` expression:

```wvlet run
from lineitem
select
  case l_returnflag
    when 'A' then 1
    when 'R' then 2
    else 0
  as return_code
```

You can also use the `case` expression with conditional expressions for clarity:

```wvlet run
from lineitem
select 
  case 
    when l_returnflag = 'A' then 1
    when l_returnflag = 'R' then 2
    else 0
  as return_code 
```

:::tip
Unlike SQL, Wvlet doesn't require `end` at the end of case expressions.
:::

### String Expressions

| Operator        | Description             |
|-----------------|-------------------------|
| `expr` __+__ `expr` | Concatenate two strings |

### Array Expressions

You can construct array values with `[e1, e2, ...]` syntax:

```wvlet run
select ['a', 'b', 'c'] as arr
```

Arrays can be accessed with index (1-origin):

```wvlet run
select ['a', 'b', 'c'] as arr
select arr[1] as first_element
```

### Map Expressions

Write a map value as `map {k1: v1, k2: v2, ...}`. Unlike in a struct, all keys must have the same type, and all values must have the same type. Write string keys in double quotes:

```wvlet run
select map {"a": 1, "b": 2} as m
```

### Struct/Row Expressions

Struct (row) expressions are used to represent key-value pairs. You can access the values by name:

```wvlet run
select {'i': 3, 's': 'str'} as obj
select 
  -- Name based access
  obj.i, obj.s,
  -- Lookup by name 
  obj['i'], obj['s']
```

Note that key names in a struct do not require quotes for plain key names:

```wvlet run
select {k1:1, k2:'v1'} as obj
select obj.k1, obj.k2
```

### Lambda Expression

To manipulate array values, call `transform`, `filter`, or `reduce` on an array with a lambda expression, as in Scala collections:

```wvlet run
select [4, 5, 6].transform(x -> x + 1) as arr
```

The lambda `x -> x + 1` is applied to each element of the array.

These methods can be chained, and they work on array columns too:

```wvlet
from [[1, ['apple', 'fig', 'banana']]] as fruits(id, names)
select names.filter(s -> s.length > 3).transform(s -> s.upper) as long_names
```

The lambda parameter takes the element type of the array, so `s` above is a string and `s.length` is the string length.

- `xs.transform(x -> ...)`: apply the lambda to each element.
- `xs.filter(x -> ...)`: keep the elements for which the lambda returns true.
- `xs.reduce((acc, x) -> ...)`: fold the elements from the first one. An empty array is an error.
- `xs.reduce(init, (acc, x) -> ...)`: fold the elements from an initial value, which an empty array returns. The accumulator takes the type of the initial value, as in `prices.reduce('', (acc, p) -> acc + p.to_string)`.
- `xs.exists(x -> ...)`: true if the lambda is true for some element; false for an empty array.
- `xs.forall(x -> ...)`: true if the lambda is true for every element; true for an empty array.
- `xs.zip_with(ys, (x, y) -> ...)`: combine the elements at the same position, as in `prices.zip_with(quantities, (p, q) -> p * q)`. The shorter array is padded with NULL, and a NULL array gives NULL.

Like SQL `or` and `and`, `exists` and `forall` return NULL when no element decides the answer and the lambda gives NULL for some element, as in `[1, null].exists(x -> x > 5)`.

To pass multiple arguments to the lambda function, wrap the parameters in parentheses:

```wvlet
select [4, 5, 6].reduce((a, b) -> a + b) as sum;

┌─────┐
│ sum │
│ int │
├─────┤
│  15 │
├─────┤
│ 1 … │
└─────┘
```

Lambda functions can be nested as follows:

```wvlet
select
  [1, 2, 3].transform(x -> [4, 5, 6].reduce((a, b) -> a + b) + x) as arr;

┌──────────────┐
│     arr      │
│  array(int)  │
├──────────────┤
│ [16, 17, 18] │
├──────────────┤
│ 1 rows       │
└──────────────┘
```

These methods run on the Wvlet engine, DuckDB, and Trino. An engine's own functions also accept lambdas, such as DuckDB's `list_transform(xs, x -> x + 1)`.

## Examples

### show tables

List the tables of the current schema:

```wvlet run
show tables
```

Add `in` to list the tables of another schema, and `where` to filter the table names. Every Wvlet engine session has the [sample data](../engines/wvlet-engine-sample-data.md) tables of TPC-H and TPC-DS:

```wvlet
show tables in tpch.tiny
where name like 'p%'

┌──────────┐
│   name   │
│  string  │
├──────────┤
│ part     │
│ partsupp │
├──────────┤
│ 2 rows   │
└──────────┘
```

### show schemas

List the schemas of a catalog:

```wvlet
show schemas in tpch

┌─────────┬────────┐
│ catalog │  name  │
│ string  │ string │
├─────────┼────────┤
│ tpch    │ tiny   │
│ tpch    │ sf1    │
│ tpch    │ sf10   │
│ tpch    │ sf100  │
│ tpch    │ sf1000 │
├─────────┴────────┤
│ 5 rows           │
└──────────────────┘
```

Without `in`, `show schemas` lists the schemas of the current catalog.

### show catalogs

List the catalogs:

```wvlet
show catalogs

┌────────┐
│  name  │
│ string │
├────────┤
│ wvlet  │
│ tpch   │
│ tpcds  │
├────────┤
│ 3 rows │
└────────┘
```

On a database connector, these commands list the database's tables, schemas, and catalogs.

### from

Read rows from a table:

```wvlet run
from nation
```

Read a file by its path. The extension sets the format:

- Parquet: `.parquet`
- CSV or TSV with a header row: `.csv`, `.tsv`, and gzip-compressed `.csv.gz`
- JSON, either an array of records or one record per line: `.json`, `.jsonl`, `.ndjson`, and gzip-compressed `.json.gz` and `.jsonl.gz`

```wvlet
from 'sample.parquet'
from 'events.jsonl.gz'
from 'users.csv'
```

Read files on the web or on S3 the same way:

```wvlet
from 'https://(path to your data)/sample.parquet'
from 's3://my-bucket/events/*.parquet'
```

[Tables and Files](../engines/wvlet-engine-tables.md) covers folders, globs, Iceberg tables, and saving results. The [file format reference](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) lists every format.

Wvlet reads a file's column names and types when it compiles the query. It reads the footer of a Parquet file, scans the values of a CSV file, and reads the first 20,480 records of a JSON file. A JSON field that first appears after those records is not in the schema. Wvlet keeps the schema until the file changes, so compiling the query again doesn't read the file again.

:::note
With the [DuckDB connector](../engines/duckdb.md), DuckDB reads the file, so DuckDB's formats and URLs apply. For example, it also reads zstd-compressed files such as `users.csv.zst`, and URLs with a query string, such as S3 presigned URLs. The Wvlet engine doesn't read those yet.
:::

#### Raw SQL statements

To use a SQL statement inside a query, write it with the `sql` string interpolation:

```wvlet run
from sql"select * from nation"
```

On the Wvlet engine, Wvlet parses the SQL and runs it, with DuckDB's function names. On a database connector, Wvlet sends the SQL to the database.

:::warning
On a database connector, Wvlet runs an extra query on the database to learn the column types of the SQL result. This query adds time, and it can make the operators that follow the SQL fail.
:::

### where

You can apply a filter condition to the input rows:

```wvlet run
from nation
where n_regionkey = 1
```

Unlike SQL, applying multiple `where` clauses is allowed in Wvlet:

```wvlet run
from nation
where n_regionkey = 1
where n_name like 'U%'
```

This is useful even when you need to generate Wvlet queries programatically as you only need to append new condition lines to the query. In SQL, you need to parse the text inside WHERE clause and concatenate condition with AND expression.

### count 

Wvlet has a shorthand notation for counting the number of input rows:

```wvlet run
from nation
count
```

This is equilvalen to:
```wvlet run
from nation
select _.count
```

Or more SQL-like expression can be used too:
```wvlet run
from nation
select count(*)
```

For clarity, you can use pipe `|` before the count operator:
```wvlet run
from nation
select n_name, n_regionkey,
-- pipe (|) is required after trailing comma
| count
```

### add

Add a new column to the input. This operator is helpful to reduce the typing effort as you don't need to enumerate all the columns in the `select` clause:

```wvlet
from nation
select n_name
add n_name.substring(1, 3) as prefix
limit 5;

┌───────────┬────────┐
│  n_name   │ prefix │
│  string   │ string │
├───────────┼────────┤
│ ALGERIA   │ ALG    │
│ ARGENTINA │ ARG    │
│ BRAZIL    │ BRA    │
│ CANADA    │ CAN    │
│ EGYPT     │ EGY    │
├───────────┴────────┤
│ 5 rows             │
└────────────────────┘
```

### add to left

Add a new column to the left side of the input. `add` places new columns on the right by default, and `add to right` says so explicitly:

```wvlet
from nation
select n_name
add to left n_name.substring(1, 3) as prefix
limit 5;

┌────────┬───────────┐
│ prefix │  n_name   │
│ string │  string   │
├────────┼───────────┤
│ ALG    │ ALGERIA   │
│ ARG    │ ARGENTINA │
│ BRA    │ BRAZIL    │
│ CAN    │ CANADA    │
│ EGY    │ EGYPT     │
├────────┴───────────┤
│ 5 rows             │
└────────────────────┘
```

### select

Output only the selected columns from the input:

```wvlet run
from nation
select n_name, n_regionkey
```

Name an output column with `expr as name`, or put the name first with `name = expr`:

```wvlet run
from nation
select n_name as nation_name, region = n_regionkey
```

Unlike SQL, Wvlet has no implicit aliases: `select n_name nation_name` is a compile error that suggests `as`, because an identifier after a column list applies a partial query (`def name = where ...`) and a missing comma would otherwise silently rename a column. The same applies to `add` and `agg`.

As in SQL, arbitrary expressions can be used in select statements. In Wvlet, however, you usually don't need a select statement
as the other column-at-a-time operators, such as `add`, `exclude`, and `shift`, can be used for manipulating column values.

### rename

The `rename` operator changes the column names in the input rows. This is useful when you want to rename columns in the output.

```wvlet run
from nation
rename n_name as nation_name
```

### exclude

The `exclude` operator removes specified columns from the input rows. This is useful when you want to drop certain columns from the output.

```wvlet run
from nation
exclude n_regionkey
```

### shift

The `shift` operator changes the position of specified columns in the input rows. You can move columns to the left or right.

Shift to the left (default):
```wvlet run
from nation
shift n_name
```

Shift to the right:
```wvlet run
from nation
shift to right n_comment
```

`rename`, `exclude`, and `shift` need the input columns. When the compiler doesn't know them, as with `wvlet compile` for a table with no catalog schema, they compile to star modifiers such as `select * exclude (n_comment)` and `select * rename (n_name as nation_name)` on DuckDB and Snowflake (BigQuery has `* except` but no rename). Other SQL engines, such as Trino and Hive, report an error naming the operator and the table; give the table a schema or select the columns explicitly.

### group by

The `group by` operator groups rows by one or more columns, creating groups of rows that share the same values in the specified columns.

#### Basic Grouping

```wvlet
val data(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [1, "A", 150],
  [2, "B", 50],
  [3, "C", 300]
]

from data
group by id, category;

┌─────┬──────────┬───────┐
│ id  │ category │ value │
│ int │  string  │  int  │
├─────┼──────────┼───────┤
│   1 │ A        │   100 │
│   2 │ B        │   200 │
│   3 │ C        │   300 │
├─────┴──────────┴───────┤
│ 3 rows                 │
└────────────────────────┘
```

:::note
In SQL, you need to specify aggregation operators such as `count`, `sum`, and `avg` to generate output from `GROUP BY`.
In Wvlet, the default aggregation operator `arbitrary (any)` is used, which returns an arbitrary value from each group.
:::

#### Referencing Grouping Keys

After grouping, you can reference grouping keys by their column names directly:

```wvlet
val data(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [1, "A", 150],
  [2, "B", 50]
]

from data
group by id, category
select id, category;

┌─────┬──────────┐
│ id  │ category │
│ int │  string  │
├─────┼──────────┤
│   1 │ A        │
│   2 │ B        │
├─────┴──────────┤
│ 2 rows         │
└────────────────┘
```

:::tip
While you can also reference grouping keys using `_1`, `_2`, and so on, in the order they appear in the `group by` clause, it's recommended to use column names for better readability and maintainability.
:::

### agg

The `agg` operator adds aggregation expressions. It is typically used after a `group by` clause to aggregate data within groups, but can also be used without `group by` to aggregate all rows in the input.

#### Basic Aggregations

```wvlet
val data(id, category, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [1, "A", 150],
  [2, "B", 50],
  [3, "C", 300]
]

from data
group by category
agg
  _.count as item_count,
  value.sum as total_value,
  value.avg as avg_value;

┌──────────┬────────────┬─────────────┬───────────────┐
│ category │ item_count │ total_value │  avg_value    │
│  string  │    long    │     int     │ decimal(17,4) │
├──────────┼────────────┼─────────────┼───────────────┤
│ A        │          2 │         250 │      125.0000 │
│ B        │          2 │         250 │      125.0000 │
│ C        │          1 │         300 │      300.0000 │
├──────────┴────────────┴─────────────┴───────────────┤
│ 3 rows                                              │
└─────────────────────────────────────────────────────┘
```

#### Available Aggregation Functions

The underscore `_` represents the group of rows and supports various aggregation functions:

```wvlet
val sales(store_id, amount, product) = [
  [1, 10, "A"],
  [2, 20, "B"],
  [1, 30, "C"],
  [2, 40, "D"],
  [1, 50, "E"]
]

from sales
group by store_id
agg 
  _.count as transaction_count,
  amount.sum as total_sales,
  amount.avg as avg_sale,
  amount.min as min_sale,
  amount.max as max_sale,
  product.count_distinct as unique_products,
  product.max_by(amount) as best_product,
  product.min_by(amount) as worst_product;

┌──────────┬───────────────────┬─────────────┬───────────────┬──────────┬──────────┬─────────────────┬──────────────┬───────────────┐
│ store_id │ transaction_count │ total_sales │   avg_sale    │ min_sale │ max_sale │ unique_products │ best_product │ worst_product │
│   int    │       long        │     int     │ decimal(17,4) │   int    │   int    │      long       │    string    │    string     │
├──────────┼───────────────────┼─────────────┼───────────────┼──────────┼──────────┼─────────────────┼──────────────┼───────────────┤
│        1 │                 3 │          90 │       30.0000 │       10 │       50 │               3 │ E            │ A             │
│        2 │                 2 │          60 │       30.0000 │       20 │       40 │               2 │ D            │ B             │
├──────────┴───────────────────┴─────────────┴───────────────┴──────────┴──────────┴─────────────────┴──────────────┴───────────────┤
│ 2 rows                                                                                                                            │
└───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

#### Filtering Groups (HAVING clause)

You can filter groups after aggregation using a `where` clause after `agg`:

```wvlet
val orders(id, category, amount) = [
  [1, "Electronics", 1000],
  [2, "Books", 50],
  [3, "Electronics", 2000],
  [4, "Books", 75],
  [5, "Toys", 500],
  [6, "Electronics", 1500]
]

from orders
group by category
agg 
  _.count as order_count,
  amount.sum as total_amount
where total_amount > 1000
order by total_amount desc;

┌─────────────┬─────────────┬──────────────┐
│  category   │ order_count │ total_amount │
│   string    │    long     │     int      │
├─────────────┼─────────────┼──────────────┤
│ Electronics │           3 │         4500 │
├─────────────┴─────────────┴──────────────┤
│ 1 rows                                   │
└──────────────────────────────────────────┘
```

#### Multiple Grouping with Complex Aggregations

```wvlet
val sales(date, store, category, amount) = [
  ["2024-01-01", "A", "Electronics", 100],
  ["2024-01-01", "B", "Books", 50],
  ["2024-01-02", "A", "Electronics", 200],
  ["2024-01-02", "A", "Books", 75],
  ["2024-01-03", "B", "Electronics", 150]
]

from sales
group by date, store
agg 
  _.count as transactions,
  amount.sum as daily_total,
  category.to_array as categories_sold,
  amount.to_array as amounts;

┌────────────┬───────┬──────────────┬─────────────┬───────────────────────┬───────────────┐
│    date    │ store │ transactions │ daily_total │   categories_sold     │    amounts    │
│   string   │ string│     long     │     int     │     array(string)     │   array(int)  │
├────────────┼───────┼──────────────┼─────────────┼───────────────────────┼───────────────┤
│ 2024-01-01 │ A     │            1 │         100 │ [Electronics]         │ [100]         │
│ 2024-01-01 │ B     │            1 │          50 │ [Books]               │ [50]          │
│ 2024-01-02 │ A     │            2 │         275 │ [Electronics, Books]  │ [200, 75]     │
│ 2024-01-03 │ B     │            1 │         150 │ [Electronics]         │ [150]         │
├────────────┴───────┴──────────────┴─────────────┴───────────────────────┴───────────────┤
│ 4 rows                                                                                  │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

#### Using Aggregations Without group by

You can use aggregations directly without `group by` to aggregate all rows:

```wvlet
val data(id, value) = [
  [1, 100],
  [2, 200],
  [3, 300],
  [4, 400],
  [5, 500]
]

from data
agg 
  _.count as total_rows,
  value.sum as sum_all,
  value.avg as average;

┌────────────┬─────────┬───────────────┐
│ total_rows │ sum_all │    average    │
│    long    │   int   │ decimal(17,4) │
├────────────┼─────────┼───────────────┤
│          5 │    1500 │      300.0000 │
├────────────┴─────────┴───────────────┤
│ 1 rows                               │
└──────────────────────────────────────┘
```

#### Practical Example: Sales Analysis

Here's a practical example analyzing sales data:

```wvlet
val sales(month, region, product, quantity, unit_price) = [
  ["2024-01", "North", "Laptop", 5, 1200],
  ["2024-01", "North", "Phone", 10, 800],
  ["2024-01", "South", "Laptop", 3, 1200],
  ["2024-01", "South", "Tablet", 7, 600],
  ["2024-02", "North", "Laptop", 8, 1200],
  ["2024-02", "North", "Tablet", 5, 600],
  ["2024-02", "South", "Phone", 12, 800],
  ["2024-02", "South", "Laptop", 4, 1200]
]

from sales
group by month, region
agg 
  _.count as num_orders,
  quantity.sum as total_units_sold,
  (quantity * unit_price).sum as total_revenue,
  product.count_distinct as unique_products
where total_revenue > 10000
order by month, total_revenue desc;

┌─────────┬────────┬────────────┬──────────────────┬───────────────┬─────────────────┐
│  month  │ region │ num_orders │ total_units_sold │ total_revenue │ unique_products │
│ string  │ string │    long    │       int        │      int      │      long       │
├─────────┼────────┼────────────┼──────────────────┼───────────────┼─────────────────┤
│ 2024-01 │ North  │          2 │               15 │         14000 │               2 │
│ 2024-02 │ South  │          2 │               16 │         14400 │               2 │
│ 2024-02 │ North  │          2 │               13 │         12600 │               2 │
├─────────┴────────┴────────────┴──────────────────┴───────────────┴─────────────────┤
│ 3 rows                                                                             │
└────────────────────────────────────────────────────────────────────────────────────┘
```

:::tip
The `_` underscore in aggregations represents the group of rows, as in `_.count`. To aggregate a column, call the function on the column itself: `amount.sum`, `amount.avg`, `amount.max`, `amount.min`, `product.count_distinct`, `product.to_array`, `product.max_by(amount)`, and `product.min_by(amount)`. SQL aggregate functions such as `count(distinct product)` also work.
:::

:::note
The `where` clause after `agg` is equivalent to SQL's `HAVING` clause - it filters groups based on aggregated values, not individual rows.
:::

### limit

Limit the number of output rows:

```wvlet run
from nation
limit 10
```

The row count can also be a constant expression: a `val`, a model argument, a `def` parameter, or arithmetic over them. It is folded to an integer literal at compile time, so the generated SQL always has `LIMIT <integer>`:

```wvlet run
def top(n: int) = order by n_nationkey desc | limit n

from nation
apply top(3)
```

A value that is not a constant non-negative integer, such as a column, is a compile error.

### order by

Sort the output rows by the given column:

```wvlet run
from nation
order by n_name
limit 5
```

The `order by` statement can follow `asc`, `desc` ordering specifier as in SQL.
You can add `nulls first` or `nulls last` to specify the order of null values.

### join

The `join` operator combines rows from two or more tables based on a related column between them. Wvlet supports various types of joins similar to SQL, but with a more intuitive flow-style syntax.

#### Basic Join (Inner Join)

The basic `join` returns rows when there is a match in both tables:

```wvlet
val fruit(id, name, price) = [
  [1, "apple", 50],
  [2, "banana", 10],
  [3, "cherry", 70]
]

val fruit_order(order_id, fruit_id, qty) = [
  ["o1", 1, 10],
  ["o2", 2, 5]
]

from fruit
join fruit_order
on fruit.id = fruit_order.fruit_id
select fruit.name, fruit_order.qty, fruit.price * fruit_order.qty as total_price;

┌────────┬─────┬─────────────┐
│  name  │ qty │ total_price │
│ string │ int │     int     │
├────────┼─────┼─────────────┤
│ apple  │  10 │         500 │
│ banana │   5 │          50 │
├────────┴─────┴─────────────┤
│ 2 rows                     │
└────────────────────────────┘
```

#### Left Join

A `left join` returns all rows from the left table, and matched rows from the right table. If no match, NULL values are returned for right table columns:

```wvlet
val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

val orders(user_id, order_id) = [
  [1, "order1"],
  [1, "order2"],
  [3, "order3"]
]

from users
left join orders
on users.id = orders.user_id
select users.name, orders.order_id;

┌─────────┬──────────┐
│  name   │ order_id │
│ string  │  string  │
├─────────┼──────────┤
│ Alice   │ order1   │
│ Alice   │ order2   │
│ Bob     │ null     │
│ Charlie │ order3   │
├─────────┴──────────┤
│ 4 rows             │
└────────────────────┘
```

#### Right Join

A `right join` returns all rows from the right table, and matched rows from the left table:

```wvlet
val orders(user_id, order_id) = [
  [1, "order1"],
  [1, "order2"],
  [3, "order3"],
  [4, "order4"]
]

val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

from orders
right join users
on orders.user_id = users.id
select users.name, orders.order_id;

┌─────────┬──────────┐
│  name   │ order_id │
│ string  │  string  │
├─────────┼──────────┤
│ Alice   │ order1   │
│ Alice   │ order2   │
│ Bob     │ null     │
│ Charlie │ order3   │
├─────────┴──────────┤
│ 4 rows             │
└────────────────────┘
```

#### Cross Join

A `cross join` produces the Cartesian product of two tables, combining each row from the first table with every row from the second table:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"]
]

val t2(letter) = [
  ["X"],
  ["Y"],
  ["Z"]
]

from t1
cross join t2
select t1.val, t2.letter;

┌────────┬────────┐
│  val   │ letter │
│ string │ string │
├────────┼────────┤
│ A      │ X      │
│ A      │ Y      │
│ A      │ Z      │
│ B      │ X      │
│ B      │ Y      │
│ B      │ Z      │
├────────┴────────┤
│ 6 rows          │
└─────────────────┘
```

#### Join with Multiple Conditions

You can specify multiple conditions in the `on` clause using `and`/`or` operators:

```wvlet
val t1(id, code, value) = [
  [1, "A", 100],
  [2, "B", 200],
  [3, "C", 300]
]

val t2(id, code, qty) = [
  [1, "A", 10],
  [2, "B", 20],
  [3, "D", 30]
]

from t1
join t2
on t1.id = t2.id and t1.code = t2.code
select t1.id, t1.code, t1.value, t2.qty;

┌─────┬────────┬───────┬─────┐
│ id  │  code  │ value │ qty │
│ int │ string │  int  │ int │
├─────┼────────┼───────┼─────┤
│   1 │ A      │   100 │  10 │
│   2 │ B      │   200 │  20 │
├─────┴────────┴───────┴─────┤
│ 2 rows                     │
└────────────────────────────┘
```

#### Combining Joins with Other Operators

Joins combine with other Wvlet operators in a flow-style query:

```wvlet
val categories(id, name, budget) = [
  [1, "Electronics", 1000],
  [2, "Books", 500],
  [3, "Clothing", 750]
]

val products(category_id, name, price) = [
  [1, "Laptop", 800],
  [1, "Phone", 600],
  [2, "Novel", 20],
  [4, "Unknown", 100]
]

from categories
left join products
on categories.id = products.category_id
where products.price != null
group by categories.name
agg 
  _.count as product_count,
  products.price.sum as total_price
order by product_count desc;

┌─────────────┬───────────────┬─────────────┐
│    name     │ product_count │ total_price │
│   string    │     long      │     int     │
├─────────────┼───────────────┼─────────────┤
│ Electronics │             2 │        1400 │
│ Books       │             1 │          20 │
├─────────────┴───────────────┴─────────────┤
│ 2 rows                                    │
└───────────────────────────────────────────┘
```

#### Multiple Joins

You can chain multiple join operations to combine data from several tables:

```wvlet
val users(id, name) = [
  [1, "Alice"],
  [2, "Bob"],
  [3, "Charlie"]
]

val accounts(user_id, account_id) = [
  [1, 101],
  [2, 102],
  [3, 103]
]

val balances(account_id, amount) = [
  [101, 1000],
  [102, 2000],
  [103, 1500]
]

from users
join accounts
on users.id = accounts.user_id
join balances
on accounts.account_id = balances.account_id
select users.name, accounts.account_id, balances.amount;

┌─────────┬────────────┬────────┐
│  name   │ account_id │ amount │
│ string  │    int     │  int   │
├─────────┼────────────┼────────┤
│ Alice   │        101 │   1000 │
│ Bob     │        102 │   2000 │
│ Charlie │        103 │   1500 │
├─────────┴────────────┴────────┤
│ 3 rows                        │
└───────────────────────────────┘
```

#### Self Join

A table can be joined with itself (self join) by using aliases. The `with` statement helps avoid duplicating the data:

```wvlet
val employees(id, name, manager_id) = [
  [1, "Alice", 2],
  [2, "Bob", 3],
  [3, "Charlie", null]
]

from employees as emp
left join employees as mgr
  on emp.manager_id = mgr.id
select emp.name as employee, mgr.name as manager;

┌──────────┬─────────┐
│ employee │ manager │
│  string  │ string  │
├──────────┼─────────┤
│ Alice    │ Bob     │
│ Bob      │ Charlie │
│ Charlie  │ null    │
├──────────┴─────────┤
│ 3 rows             │
└────────────────────┘
```

#### Column Names Both Inputs Have

When both inputs of a join have a column of the same name, qualify it with the input's name (`emp.name`, `mgr.name`). Reading the name alone is an error, as it could mean either column. On the Wvlet engine, one exception applies: a key that the `on` condition of a `join`, `left join`, or `asof join` makes equal, such as `id` after `on a.id = b.id`, reads as one column with the left input's value.

:::tip
Unlike SQL where you write `SELECT ... FROM table1 JOIN table2`, Wvlet's flow-style syntax starts with `from` and then adds `join` as a subsequent operation. This makes it easier to build queries incrementally and matches the logical flow of data processing.
:::

:::note
For time-based joins, Wvlet also supports [AsOf Join](asof-join.md), which is useful for joining tables based on the most recent value at a specific time.
:::

### concat

The concat operator concatenates rows from multiple subqueries. This is similar to the UNION ALL operator in SQL.

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"]
]

val t2(id, val) = [
  [3, "C"],
  [4, "D"]
]

from t1
concat {
  from t2
}
order by id;

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   2 │ B      │
│   3 │ C      │
│   4 │ D      │
├─────┴────────┤
│ 4 rows       │
└──────────────┘
```

The ordering of rows is not guaranteed in the `concat` operator. If you need to sort the output, use the `order by` operator after the `concat` operator.

You can concatenate multiple subqueries:

```wvlet run
from nation
where n_regionkey = 0
concat {
  from nation
  where n_regionkey = 1
}
concat {
  from nation
  where n_regionkey = 2
}
select n_name, n_regionkey
order by n_regionkey, n_name
```

### dedup

The `dedup` operator removes duplicated rows from the input rows. This is equivalent to `select distinct *` in SQL.

```wvlet
val data(id, val) = [
  [1, "A"],
  [2, "B"],
  [1, "A"],
  [3, "C"],
  [2, "B"]
]

from data
dedup;

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 3 rows       │
└──────────────┘
```

### intersect

The `intersect` operator returns the intersection of the input rows from multiple subqueries. By default, set semantics are used (duplicates removed).

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [3, "C"],
  [4, "D"]
]

val t2(id, val) = [
  [2, "B"],
  [3, "C"],
  [5, "E"]
]

from t1
intersect {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 2 rows       │
└──────────────┘
```

With `all` keyword, bag semantics are used (duplicates preserved):

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [2, "B"],
  [3, "C"]
]

val t2(id, val) = [
  [2, "B"],
  [2, "B"],
  [3, "C"],
  [3, "C"]
]

from t1
intersect all {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   2 │ B      │
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 3 rows       │
└──────────────┘
```

### except

The `except` operator returns the difference of the input rows from multiple subqueries (rows in the first query but not in the second). By default, set semantics are used.

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [3, "C"],
  [4, "D"]
]

val t2(id, val) = [
  [2, "B"],
  [4, "D"]
]

from t1
except {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   3 │ C      │
├─────┴────────┤
│ 2 rows       │
└──────────────┘
```

With `all` keyword, bag semantics are used:

```wvlet
val t1(id, val) = [
  [1, "A"],
  [2, "B"],
  [2, "B"],
  [3, "C"]
]

val t2(id, val) = [
  [2, "B"]
]

from t1
except all {
  from t2
};

┌─────┬────────┐
│ id  │  val   │
│ int │ string │
├─────┼────────┤
│   1 │ A      │
│   2 │ B      │
│   3 │ C      │
├─────┴────────┤
│ 3 rows       │
└──────────────┘
```

### pivot

The `pivot` operator expands the column values as horizontal columns. In `pivot`, you need to specify grouping columns (`group by`) and aggregation expressions (`agg`) in the subsequent operators.

Example:
```wvlet
from orders
pivot on o_orderpriority
group by o_orderstatus
agg _.count;

┌───────────────┬──────────┬────────┬──────────┬─────────────────┬───────┐
│ o_orderstatus │ 1-URGENT │ 2-HIGH │ 3-MEDIUM │ 4-NOT SPECIFIED │ 5-LOW │
│    string     │   long   │  long  │   long   │      long       │ long  │
├───────────────┼──────────┼────────┼──────────┼─────────────────┼───────┤
│ F             │     1468 │   1483 │     1445 │            1465 │  1443 │
│ O             │     1488 │   1506 │     1421 │            1482 │  1436 │
│ P             │       64 │     76 │       75 │              77 │    71 │
├───────────────┴──────────┴────────┴──────────┴─────────────────┴───────┤
│ 3 rows                                                                 │
└────────────────────────────────────────────────────────────────────────┘
```

To specify the column values to expand, use `in` clause:
```wvlet
from orders
pivot on o_orderpriority in ('1-URGENT', '2-HIGH')
group by o_orderstatus
agg _.count;

┌───────────────┬──────────┬────────┐
│ o_orderstatus │ 1-URGENT │ 2-HIGH │
│    string     │   long   │  long  │
├───────────────┼──────────┼────────┤
│ F             │     1468 │   1483 │
│ O             │     1488 │   1506 │
│ P             │       64 │     76 │
├───────────────┴──────────┴────────┤
│ 3 rows                            │
└───────────────────────────────────┘
```

### unpivot

The `unpivot` operator turns columns into rows, which changes a wide table into a long one. `unpivot sales for month in (jan, feb, ...)` gives one row for each input row and listed column. `month` holds the column name and `sales` its value. Without a value column name (`unpivot for month in (...)`), the value column is `value`:

```wvlet
val monthly(id, dept, jan, feb, mar, apr, may, jun) = [
  [1, 'electronics', 1, 2, 3, 4, 5, 6],
  [2, 'clothes', 10, 20, 30, 40, 50, 60],
  [3, 'cars', 100, 200, 300, 400, 500, 600]
]

from monthly
unpivot
  sales for month in (jan, feb, mar, apr, may, jun)

┌─────┬─────────────┬────────┬───────┐
│ id  │    dept     │ month  │ sales │
│ int │   string    │ string │  int  │
├─────┼─────────────┼────────┼───────┤
│   1 │ electronics │ jan    │     1 │
│   2 │ clothes     │ jan    │    10 │
│   3 │ cars        │ jan    │   100 │
│   1 │ electronics │ feb    │     2 │
│   2 │ clothes     │ feb    │    20 │
│   3 │ cars        │ feb    │   200 │
│   1 │ electronics │ mar    │     3 │
│   2 │ clothes     │ mar    │    30 │
│   3 │ cars        │ mar    │   300 │
│   1 │ electronics │ apr    │     4 │
│   2 │ clothes     │ apr    │    40 │
│   3 │ cars        │ apr    │   400 │
│   1 │ electronics │ may    │     5 │
│   2 │ clothes     │ may    │    50 │
│   3 │ cars        │ may    │   500 │
│   1 │ electronics │ jun    │     6 │
│   2 │ clothes     │ jun    │    60 │
│   3 │ cars        │ jun    │   600 │
├─────┴─────────────┴────────┴───────┤
│ 18 rows                            │
└────────────────────────────────────┘
```

The rows come in no fixed order. Add `order by` when the order matters. `unpivot` runs on the Wvlet engine and DuckDB. The SQL that Wvlet generates for it uses DuckDB's `UNPIVOT` syntax, which Trino and Snowflake reject.

### sample

The `sample` operator randomly samples rows from the input data. You can specify either a fixed number of rows or a percentage.

Sample a fixed number of rows:
```wvlet
val numbers(n) = [
  [1], [2], [3], [4], [5],
  [6], [7], [8], [9], [10]
]

from numbers
sample 5;

┌─────┐
│  n  │
│ int │
├─────┤
│   2 │
│   4 │
│   7 │
│   8 │
│  10 │
├─────┤
│ 5 … │
└─────┘
```

Sample a percentage of rows:
```wvlet
val numbers(n) = [
  [1], [2], [3], [4], [5],
  [6], [7], [8], [9], [10]
]

from numbers
sample 30%;

┌─────┐
│  n  │
│ int │
├─────┤
│   3 │
│   6 │
│   9 │
├─────┤
│ 3 … │
└─────┘
```

You can specify the sampling method - `reservoir` (default), `system`, or `bernoulli`:

```wvlet
-- Reservoir sampling (default) - good for getting exact sample size
from large_table
sample reservoir (1000)

-- System sampling - approximate; DuckDB and Trino sample blocks of data
from large_table  
sample system (10%)

-- Bernoulli sampling - samples individual rows with given probability
from large_table
sample bernoulli (10%)
```

:::tip
Reservoir sampling of a number of rows returns exactly that many rows (if available). A percentage returns approximately that share of the rows with `system` and `bernoulli`, and on the Wvlet engine with every method.
:::

On the Wvlet engine, a sample of a number of rows:

- draws the rows uniformly from the whole input, for every sampling method. Use `limit` for the first rows.
- keeps them in input order.
- uses a fixed seed: a rerun returns the same rows as long as the input's rows come in the same order. The order of a parallel aggregation's groups can change between runs, and other file layouts, platforms, or wvlet versions may give other rows.
- reads its whole input, except that over an unfiltered Parquet table it reads only the row groups holding sampled rows.

On the Wvlet engine, a sample of a percentage:

- keeps each row independently with that probability, for every sampling method, so the count is approximate. A percentage outside 0 to 100 is an error.
- keeps the rows in input order, and draws separately for each `sample` in a query, except that samples at the same text position of two model files draw alike.
- uses a fixed seed, as a sample of a number of rows does: a rerun returns the same rows as long as each part of the input has the same rows in the same order.
- gives every reader of a model in a query the same rows under the same condition. It may not hold over an aggregation, a union, or a join that spills to disk; use a `with` definition there, which is computed once when it is read several times.
- reads its whole input.

Trino's `TABLESAMPLE` has only `bernoulli` and `system`, and takes only a percentage. In the SQL generated for Trino:

- a sample of a number of rows, with any method, becomes `order by random() limit n`, which reads the whole input.
- a `reservoir` percentage, the default for `sample 10%`, becomes `tablesample bernoulli`.

#### Rendezvous sampling

`sample rendezvous (p%) by key, ...` keeps a row when the hash of its keys falls under the rate `p%`. The sample depends only on the key values, so every relation sampled by the same keys, rate, and seed keeps the same key values, and all rows of a key are kept or dropped together. Use it to sample by a privacy unit, such as a user id, for differentially private queries, or to sample both sides of a join consistently:

```wvlet
-- Orders and users sampled by the user id still join: each sampled order finds its user
from orders
sample rendezvous (10%) by user_id
join {
  from users
  sample rendezvous (10%) by id
} as u on user_id = u.id

-- A seed draws a different sample; several keys hash together
from page_views
sample rendezvous (1%, seed = 42) by user_id, session_id
```

- Rows with a null key are never sampled.
- The Wvlet engine and DuckDB both use DuckDB's `hash(seed, keys...)`, so they keep the same rows. Trino uses `xxhash64` over the keys' text, so its sample differs. Other databases don't support rendezvous sampling yet.
- The hash is not cryptographic: for differential privacy, choose a random seed per release and keep it secret, since an adversary who knows the seed knows which keys are sampled.

#### At most k rows per key

`sample rendezvous (k) by key, ...` keeps at most `k` rows of each key value: the `k` rows whose seeded hash of all their columns is the smallest. Differentially private aggregations use it to bound user contribution: after grouping by the privacy unit and the group keys, it keeps at most `k` groups per user, so one user changes at most `k` groups of the result:

```wvlet
from access_logs
group by uid, browser_agent
agg _.count as n
-- Each user contributes to at most 3 browser_agent groups
sample rendezvous (3, seed = 42) by uid
group by browser_agent
agg uid.count_distinct as users
```

The choice depends only on the row values and the seed, so running the query again keeps the same rows. Rows with a null key are never kept. This form runs only on the Wvlet engine.

### with

To define a local subquery definition, use the `with` expression:

```wvlet run
with t1 as {
  from nation
  where n_regionkey = 1
}
from t1
```

You can define multiple subqueries: 
```wvlet run
with t1 as {
  from nation
  where n_regionkey = 1
}
with t2 as {
  from t1
  limit 10
}
from t2
```

:::tip
The `with` expression is similar to the common-table expression (CTE) in SQL, but for each subquery, you need to use a separate `with` clause. This is for convenience of adding multiple sub queries in separate line blocks without concatenating them with commas (,).
:::

## Common Query Patterns

### Filter → Group → Aggregate

A common pattern for analyzing data:

```wvlet
from sales
where date >= '2024-01-01':date
group by product_category
agg 
  _.count as num_sales,
  revenue.sum as total_revenue
order by total_revenue desc
limit 10
```

### Join → Filter → Select

Combining data from multiple tables:

```wvlet
from customers
join {
  from orders
  where status = 'completed'
}
on customers.id = orders.customer_id
select 
  customers.name,
  orders.total,
  orders.created_at
order by orders.created_at desc
```

### Pivot → Aggregate

Creating cross-tab reports:

```wvlet
from sales_data
pivot on month
group by product
agg revenue.sum
```

### Multiple CTEs → Complex Analysis

Using CTEs for complex queries:

```wvlet
with active_users as {
  from users
  where last_login >= current_date() - '30 days':duration
}
with user_orders as {
  from orders
  where created_at >= current_date() - '30 days':duration
}
from active_users
left join user_orders
  on active_users.id = user_orders.user_id
group by active_users.segment
agg
  _.count as user_count,
  user_orders.total.sum as revenue
```

### Duration Queries → Filter by Time Ranges

Durations are useful for filtering data by time ranges. In Wvlet, a duration is a string literal typed with `:duration`:

#### Basic Duration Filtering

```wvlet
from events
where timestamp >= current_date() - '7 days':duration
```

This query returns events from the last 7 days. The `:duration` syntax turns a string into a duration (a length of time) that can be added to or subtracted from a date or timestamp.

#### Duration Syntax

Supported duration units include:
- **Day units**: `'1 day'`, `'7 days'`, `'30 days'`
- **Hour units**: `'1 hour'`, `'24 hours'`
- **Minute/Second units**: `'30 minutes'`, `'45 seconds'`
- **Month/Year units**: `'1 month'`, `'3 months'`, `'1 year'`, `'2 years'`

#### Common Duration Filtering Patterns

**Last N days:**
```wvlet
from transactions
where created_at >= current_date() - '30 days':duration
select customer_id, amount
order by created_at desc
```

**Last N hours:**
```wvlet
from logs
where timestamp >= current_timestamp() - '6 hours':duration
where level = 'ERROR'
```

**Date range with durations:**
```wvlet
from sales
where sale_date >= current_date() - '90 days':duration
where sale_date < current_date()
group by product_id
agg revenue.sum as total_revenue
order by total_revenue desc
```

**Time window aggregation:**
```wvlet run
val orders(id, order_date, amount) = [
  [1, "2025-10-25", 100],
  [2, "2025-10-24", 150],
  [3, "2025-10-23", 200],
  [4, "2025-10-20", 75],
  [5, "2025-10-18", 125]
]

from orders
where order_date >= current_date() - '7 days':duration
group by order_date
agg
  _.count as order_count,
  amount.sum as daily_revenue
order by order_date desc
```

:::tip
The `current_date()` returns today's date, while `current_timestamp()` returns the current date and time. Use `current_timestamp()` when you need to filter by specific time ranges within a day.
:::

:::note
SQL calls a length of time an `interval` (`interval '30' day`); Wvlet calls it a `duration` and writes `'30 days':duration`. Generated SQL uses `INTERVAL` for every engine, and SQL `INTERVAL` columns show up as type `duration`.
:::

This reference guide provides a comprehensive overview of Wvlet's query syntax. For hands-on examples and tutorials, check out the [Quick Start](./quick-start.md) guide.

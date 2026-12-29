---
description: "Name and reuse Wvlet queries: val for values and inline tables, with for subqueries, select as for queries of a session, .wv files, data models with parameters, functions and query fragments, and models pinned to a connector."
sidebar_label: Naming and Reusing Queries
---

import MovedAnchors from '@site/src/components/MovedAnchors';
import {dataModelsAnchors} from '@site/src/components/MovedAnchors/syntaxAnchors';

<MovedAnchors to="/docs/syntax/types" anchors={dataModelsAnchors} />

# Naming and reusing queries

Once a query works, you will want to use its result again: in the next line of the same query, in the next query of a session, or in another file. Wvlet has one construct for each of these scopes. Each one gives a name to a value, a query, or a step, and code refers to it by that name.

| To reuse | Write | Visible in |
| --- | --- | --- |
| a value or a few rows | `val name = ...` | the rest of the file or session |
| a subquery | `with name as { ... }` | the query that follows |
| the query you just wrote | `select as name` | the rest of the session |
| a query | a `.wv` file, read with `from 'file.wv'` | any query in the working folder |
| a query, with parameters | `model name(params) = { ... }` | every file in the working folder |
| an expression or a few steps | `def name(params) = ...` | every file in the working folder |

This page goes through them from the smallest scope to the largest.

## Name a value or a table with val {#name-a-value-or-a-table-with-val}

`val` names a value. Wvlet evaluates it once, before running the query:

```wvlet
-- Define a new variable
val name = 'wvlet'

-- Variable is evaluated once before running the query
select s"Hello ${name}!" as msg
-- Returns [['Hello wvlet!']]
```

Every use reads the same value, also in later statements and in models, even when the expression would return another value the next time, such as `random()`, `current_timestamp`, or a query in parentheses:

```wvlet
val started_at = current_timestamp
val last_id = (from orders | agg id.max as id)
```

[`wvlet compile`](../usage/cli.md) doesn't run anything, so the SQL it prints has the expression at each use. A `val` that holds a map or a struct is also computed at each use, with a warning.

`val` with column names names a table of constant rows. Use it for tests, small lookup tables, and sample data:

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

You can give the columns types:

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

Each value is converted to the type of its column, so `'10'` in an `int` column becomes `10`. A value that can't be converted without a loss, such as `'ten'` or `1.5` in an `int` column, is a compile error. `decimal` alone means `decimal[18,3]`. Values of other types, such as `json`, stay as written.

A `val` is visible in the statements after it, so a [`for` loop](./statements.md#for-loops) can iterate over a `val` that holds an array.

## Name a subquery with with {#name-a-subquery-with-with}

`with name as { query }` names a subquery for the query that follows, like a common table expression (CTE) in SQL:

```wvlet run
with t1 as {
  from nation
  where n_regionkey = 1
}
from t1
```

Each subquery gets its own `with`, and a later one can read an earlier one:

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
SQL separates CTEs with commas. Wvlet uses a separate `with` for each subquery, so you can add, remove, or reorder subqueries one block at a time.
:::

Named subqueries keep a long query readable. Here, two subqueries pick recent users and orders, and the main query joins them:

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

On the Wvlet engine, a `with` subquery that a query reads several times is computed once.

## Name a query with select as {#name-a-result-with-select-as}

`select as name` at the end of a query names the query, and later queries in the session read it like a table:

```wvlet run
from tpch.tiny.customer
where c_nationkey = 1
select as domestic_customer;

from domestic_customer
limit 5
```

The name stands for the query, as the name of a [model](#define-a-model) does. The query runs again each time you read the name, so it returns the current rows of its tables, and `random()` returns a new number. Unlike SQL views, which are registered in the system catalog, the name is available only in the current scope, such as the current `wvlet` shell session. To keep the rows of a result, save it as a table; see [Managing Tables and Schemas](./table-management.md).

To correct a query or a model in a session, define its name again. Later queries read the newest definition:

- The new query can read the earlier one of the same name: `from a where x > 1 select as a` narrows `a`.
- Models that read the name use its new definition from then on. A query named with `select as` keeps the definitions it was written with.
- If the new definition doesn't compile, the earlier one stays.

## Save a query in a .wv file {#save-a-query-in-a-wv-file}

To reuse a query in other sessions or share it with others, save it in a file with the `.wv` extension:

```wvlet title="my_query.wv"
from tpch.tiny.customer
where c_nationkey = 1
```

`from` reads the file's query like a table:

```wvlet
-- Load the query written in my_query.wv file
from 'my_query.wv'
where c_mktsegment = 'BUILDING'
```

The `wvlet` shell reads `.wv` files from the current folder. To read them from another folder, set the working folder with the `-w` option. To run a query file from the command line, use `wvlet run --file my_query.wv`.

## Define a model

A model is a named query that every file in the working folder can read. Wrap a query in `model name = { ... }`:

```wvlet
model my_model = {
  -- Write your query here
  from ...
  ...
}
```

Read a model the same way as a table:

```wvlet
from my_model
limit 10
```

A model body can read other models, so you can build larger models from smaller ones. Wvlet finds models and functions defined in `.wv` files in the working folder (`-w`), so a model defined in one file can be read from another. Use `package` and `import` to organize them into namespaces; see [Managing Queries As A Reusable Module](../why-wvlet.md#manage-queries-as-a-module).

### Document a model

A comment that starts with `---` and ends with `---` is a documentation comment. It supports Markdown, and Wvlet uses it to generate documentation for the model that follows:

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

Use documentation comments to describe what a model is for and how to use it, to give examples, and to record the business logic behind its steps for your team.

### Materialize a model

Models are often the units that you save as tables in a database. If several queries read a model, saving its result as a table, called materializing, avoids computing it again for each query, which reduces the cost and often speeds the queries up. To save models as tables or views and build them in dependency order, add a `with { materialized: 'table' }` config and run `wvlet build`. See [Model Pipelines](model-pipelines.md).

## Model parameters

A model can take parameters, which work like function arguments. Pass them by name or by position when you read the model. A parameter is visible only in the model that declares it, so pass it on as an argument to use it in another model:

```wvlet
model customers_in(nation: long) = {
  from tpch.tiny.customer
  where c_nationkey = nation
}

from customers_in(nation = 1)
select c_custkey, c_name, c_mktsegment
limit 3

┌───────────┬────────────────────┬──────────────┐
│ c_custkey │       c_name       │ c_mktsegment │
│   long    │       string       │    string    │
├───────────┼────────────────────┼──────────────┤
│        60 │ Customer#000000060 │ BUILDING     │
│        98 │ Customer#000000098 │ BUILDING     │
│       117 │ Customer#000000117 │ FURNITURE    │
├───────────┴────────────────────┴──────────────┤
│ 3 rows                                        │
└───────────────────────────────────────────────┘
```

`from customers_in(1)` passes the same argument by position. A parameter can't share its name with a column of the rows the model reads: `model m(status: string) = { from orders where status = status }` fails to compile, so rename the parameter (`status_arg`). Over rows of unknown columns, such as `from sql"..."`, the name is the parameter.

A parameter's type can have type arguments, such as `array[double]`, `array[array[int]]`, or `decimal[10, 2]`. An argument that can't be of the declared type, such as `['a']` for `array[double]`, is reported as a warning, or as an error with `--strict`.

## Functions and query fragments

`def` defines a function. A function whose body is an expression returns a value and can be used wherever an expression is allowed. A function whose body is a relational operator, such as `where`, `select`, or `order by`, is a query fragment: apply it to the rows so far with `apply name` or `apply name(args)`. Both can take parameters:

```wvlet
-- A scalar function
def balance_band(bal: double): string = if bal >= 5000 then 'high' else 'low'
-- A query fragment with a parameter
def in_segment(segment: string) = where c_mktsegment = segment

from customers_in(nation = 1)
apply in_segment('HOUSEHOLD')
add balance_band(c_acctbal) as band
group by band
agg _.count as customers

┌────────┬───────────┐
│  band  │ customers │
│ string │   long    │
├────────┼───────────┤
│ low    │         6 │
│ high   │         4 │
├────────┴───────────┤
│ 2 rows             │
└────────────────────┘
```

- Functions are inlined into the query at compile time, so they run on the Wvlet engine and in the generated SQL alike.
- A declared return type converts the result: `def f(...): int = expr` returns `expr::int`. `def half(n: int): int = n / 2` returns `4` for `7`, because `7 / 2` is `3.5` and a cast to `int` rounds it. PostgreSQL, Redshift, SQLite, and SQL Server divide integers as integers and give `3`. Without a return type, the result keeps the body's type. A body written as `sql"..."` returns whatever the SQL gives, and its declared type only tells the compiler what to expect.
- A query fragment applies to any input that has the columns it uses, so `in_segment` works on `tpch.tiny.customer` and on any model built from it.
- Built-in operators such as [`reachable`](reachable.md) and [`interval_depth`](intervals.md) are applied the same way: `apply reachable(manager, employee)`.
- `apply` is optional: a fragment's name alone on a line, or after `|`, applies it too.
- Fragments chain with other operators: `def high_balance = where c_acctbal >= 5000 | select c_name` is one fragment of two operators.
- To give a function or a query fragment a different implementation per SQL engine, write a variant with `in <engine>`, as the [standard library](stdlib.md) does: with `def tag = add 'generic' as t` and `def tag in trino = add 'trino' as t`, Trino gets the second and every other engine the first.

In a function call, `x = v` names an argument only when the called `def` declares a parameter `x`. Otherwise it is a comparison, as in SQL: `count_if(status = 'F')` counts the rows whose `status` is `'F'`. Functions of the target database have no argument names, except for table functions such as `from read_csv('a.csv', header = true)`. Parenthesize a comparison to keep it one whatever the parameters are: `f((x = v))`. `x => v` and `x := v` always name an argument, which is how to pass the named arguments of the target database's functions and macros: `my_macro(1, b => 5)`.

To write a function in Java, Python, or another language, see [User-Defined Functions](./user-defined-functions.md).

## Run a model on a connector

On the JVM CLI, a profile may hold several connectors (see [Connectors](../usage/connectors.md)). By default the planner decides where each part of a query runs. `in <connector>` decides it yourself:

```wvlet
-- The body runs on td as one query, compiled for Trino
model daily_pv in td = {
  from www_access
  group by td_time_string(time, 'd!') as day
  agg _.count as pv
}

-- Raw SQL sent to td unparsed, joined with a local table on the Wvlet engine
from sql"select user_id, count(*) as n from www_access tablesample bernoulli (1) group by 1" in td as s
join labels on s.user_id = labels.user_id
```

- `model <name> in <connector> = { ... }` runs the model's body on that connector as one query. Unqualified tables in the body are the connector's tables, and functions use the connector's variants (`def ... in trino`), so dialect-specific functions work there. A query reads the model like any other, and `wvlet build` materializes it on that connector.
- A pinned model may read inputs from elsewhere (an imported L-Store table or a local file when the model's connector sets `"acceptLocalRows": true`, or another connector's table when that connector sets `"shipRows": true`): the Wvlet engine reads each one and writes its rows into the model's query as `VALUES`. An input over the connector's inline limits (1,000 rows and 256 KB of SQL unless its `shipMaxRows` and `shipMaxBytes` properties say otherwise) is copied into a temporary table on the connector instead, which the model's query reads and which is dropped when the statement ends, also when it fails or is cancelled. DuckDB connectors always take copies; Trino and Snowflake connectors take them when their `properties` name a schema Wvlet may create tables in (`"stagingSchema": "<catalog>.<schema>"`). A copy holds at most 1,000,000 rows (`copyMaxRows`). When an input fits neither, the statement fails with an error that names it, its row count, and the limits, and says to set `stagingSchema`; filter the input, or read it from the connector. See [Connectors](../usage/connectors.md).
- `from sql"..." in <connector>` and `join sql"..." in <connector>` send raw SQL to that connector without parsing it, for features Wvlet can't express. Its column types come from the connector's result, and it can be joined with tables of other connectors.
- Only raw SQL and models can be pinned. A stored table already runs on its own connector, so `from duck.t in td` is an error, and there is no inline `{ ... } in <connector>` form: define a model.
- `in trino` on a `def` names a dialect, while `in td` on a model or raw SQL names a connector of the profile.

## Declare the types of stored tables

Models describe queries. To describe the columns of a table that already exists, so queries that read it can be type-checked without connecting to the database, write a `table` declaration. [Declaring Types](./types.md) covers `table`, `trait`, and `type` declarations.

---
description: "Read tables and files with from, filter rows with where, and change columns with select, add, exclude, rename, and shift; then sort, limit, deduplicate, and sample the rows."
sidebar_label: Rows and Columns
---

# Rows and columns

Most queries read a table, keep some of its rows, and change some of its columns. This page covers the operators that do that: `from` reads the data, `where` keeps rows, and `select`, `add`, `exclude`, `rename`, and `shift` change columns. Then `order by`, `limit`, `dedup`, and `sample` decide which rows come out, and in what order.

```wvlet run
from nation
where n_regionkey = 1
add n_name.length as name_len
exclude n_comment
order by name_len desc
limit 3
```

Each operator works on the result of the line above, as [How a Wvlet query works](./how-queries-work.md) explains.

## Read data with from

`from` starts every query. It reads a table by its name:

```wvlet run
from nation
```

A table name can include its schema and catalog, as in `from tpch.tiny.customer`. `show tables`, `show schemas`, and `show catalogs` list the names you can use; see [Statements and Scripts](./statements.md#list-tables-schemas-and-catalogs).

### Read files

`from` also reads a file by its path. The extension sets the format:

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

A file needs no table definition, because Wvlet reads the column names and types from the file itself. [Reading file schemas](#reading-file-schemas) explains how. [Tables and Files](../engines/wvlet-engine-tables.md) covers folders, globs, Iceberg tables, and saving results, and the [file format reference](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) lists every format.

A `.wv` file holds a saved query, and `from 'my_query.wv'` reads its result. See [Naming and Reusing Queries](./data-models.md#save-a-query-in-a-wv-file).

### Keep the text of codes in a CSV file

Wvlet infers the type of each CSV column from its values, so a zip code such as `007` can become the number 7. Cast the column to `string` to read the text in the file:

```wvlet
from 'stores.csv'
select name, zip::string as zip   -- 007, not 7
```

The column's other uses, such as `zip + 1`, still read the number. The cast also works after steps that keep the column as it is, such as `where`, `order by`, `rename`, and `join`, and through a model that isn't materialized. After `group by zip`, `dedup`, or `concat`, and in a table that `wvlet build` saved, only the number is left, so cast before that step. In `.sql` files, `cast(zip as varchar)` converts the value.

### Read inline rows

To try an operator without a table, write the rows in the query. An array of arrays is a table, and `as t(...)` names its columns:

```wvlet run
from [[1, 'a'], [2, 'b']] as t(id, name)
```

To use the same rows in several queries, name them with `val`; see [Naming and Reusing Queries](./data-models.md#name-a-value-or-a-table-with-val).

### Read the result of raw SQL

To use a SQL statement inside a query, write it with the `sql` string interpolation:

```wvlet run
from sql"select * from nation"
```

On the Wvlet engine, Wvlet parses the SQL and runs it, with DuckDB's function names. On a database connector, Wvlet sends the SQL to the database. To send raw SQL to one connector of a profile, use `from sql"..." in <connector>`; see [Run a model on a connector](./data-models.md#run-a-model-on-a-connector).

:::warning
On a database connector, Wvlet runs an extra query on the database to learn the column types of the SQL result. This query adds time, and it can make the operators that follow the SQL fail.
:::

## Keep rows with where

`where` keeps the rows for which a condition is true:

```wvlet run
from nation
where n_regionkey = 1
```

Unlike SQL, a query can have several `where` lines. Each one filters the result of the line above, so two `where` lines keep the rows that match both:

```wvlet run
from nation
where n_regionkey = 1
where n_name like 'U%'
```

This also helps when a program writes the query. To add a condition, it appends a line. In SQL, it would have to parse the `WHERE` clause and join the new condition with `AND`.

[Expressions and Types](./expressions.md#conditions) lists the conditions you can write, such as `in`, `between`, `like`, and `exists`.

## Change columns without listing them all

In SQL, changing one column means listing every column you keep in `SELECT`. Wvlet has one operator for each change, and the other columns pass through unchanged:

| Operator | What it does |
| --- | --- |
| `add expr as name` | adds a column on the right, or replaces the column `name` |
| `add to left expr as name` | adds a column on the left |
| `exclude col, ...` | removes columns |
| `rename old as new` | renames a column |
| `shift col, ...` | moves columns to the left |
| `shift to right col, ...` | moves columns to the right |
| `select expr, ...` | keeps only the listed columns |

Each operator names only the column it changes, so a reader sees what each line does, and a column added to the table later passes through without an edit to the query.

### add

`add` appends a column, so you don't need to list every existing column in a `select`:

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

If the table already has a column of that name, the new column takes its place, and the lines after it read the new values. Names are compared ignoring case. An expression in the same `add` still reads the old value:

```wvlet
from [[1, 10], [2, 20]] as t(id, price)
add price * 2 as price, price as old_price;

┌─────┬───────┬───────────┐
│ id  │ price │ old_price │
│ int │  int  │    int    │
├─────┼───────┼───────────┤
│   1 │    20 │        10 │
│   2 │    40 │        20 │
├─────┴───────┴───────────┤
│ 2 rows                  │
└─────────────────────────┘
```

After a join where both inputs have the column, the new column replaces both.

`add` places new columns on the right by default, and `add to right` says so explicitly. `add to left` places them on the left:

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

### exclude, rename, and shift

`exclude` removes columns, which helps when you want to drop certain columns from the output:

```wvlet run
from nation
exclude n_regionkey
```

`rename` changes a column's name. Lines after it use the new name:

```wvlet run
from nation
rename n_name as nation_name
```

`shift` moves columns to the left, or to the right with `shift to right`:

```wvlet run
from nation
shift n_name
```

```wvlet run
from nation
shift to right n_comment
```

After a join, two columns can have the same name. `rename` and `shift` need to know which one you mean, so `rename id as x` is an error if both `a` and `b` have an `id`. Name the table too:

```wvlet run
from [[1, 'x']] as a(id, name)
join [[2, 'y']] as b(id, item)
  on a.id < b.id
rename b.id as item_id
shift item_id
```

These operators combine freely. A `where` after `rename` uses the new name:

```wvlet run
from nation
add n_name.length as name_len
exclude n_comment
rename n_regionkey as region
where region = 1
```

### select

`select` keeps only the columns it lists, in that order:

```wvlet run
from nation
select n_name, n_regionkey
```

As in SQL, a `select` item can be any expression. Name an output column with `expr as name`, or put the name first with `name = expr`:

```wvlet run
from nation
select n_name as nation_name, region = n_regionkey
```

`select *` keeps every column, and `select distinct` keeps one row per distinct combination of the listed columns:

```wvlet run
from nation
select distinct n_regionkey
```

Unlike SQL, Wvlet has no implicit aliases: `select n_name nation_name` is a compile error that suggests `as`. An identifier after a column list applies a query fragment (`def name = where ...`, see [Functions and query fragments](./data-models.md#functions-and-query-fragments)), and a missing comma would otherwise silently rename a column. The same applies to `add` and `agg`.

You often don't need `select` at all. Use `add`, `exclude`, `rename`, and `shift` to change a few columns, and `select` at the end when you want to fix the output's columns.

## Sort and limit rows

`order by` sorts the rows by one or more columns:

```wvlet run
from nation
order by n_name
limit 5
```

- Add `asc` (the default) or `desc` after a column, as in SQL.
- Add `nulls first` or `nulls last` to place null values.
- A number refers to a column by its position, starting at 1: `order by 1` sorts by the first column.

`limit` keeps the first rows:

```wvlet run
from nation
limit 10
```

Rows have no order unless a query sorts them, so put `order by` before `limit` when you want particular rows. The row count of `limit` can be a constant expression: a `val`, a model argument, a `def` parameter, or arithmetic over them. Wvlet folds it into an integer when it compiles the query, so the generated SQL always has `LIMIT <integer>`:

```wvlet run
def top(n: int) = order by n_nationkey desc | limit n

from nation
apply top(3)
```

A value that is not a constant non-negative integer, such as a column, is a compile error.

## Remove duplicate rows with dedup

`dedup` removes duplicate rows, the same as `select distinct *` in SQL:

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

## Sample rows

`sample` picks rows at random, by count or by percentage. Use it to look at a large table quickly, or to run a query on part of the data:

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

A percentage keeps about that share of the rows:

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

`limit` and `sample` differ: `limit 5` returns the first rows the query produces, and `sample 5` draws rows from the whole input. To sample the same users in two tables, so that the samples still join, sample by a key with `sample rendezvous`. The [sample reference](#sample-reference) covers sampling methods, how each engine samples, and sampling by key.

## Reference

### Reading file schemas

Wvlet reads a file's column names and types when it compiles the query. It reads the footer of a Parquet file, scans the values of a CSV file, and reads the first 20,480 records of a JSON file. A JSON field that first appears after those records is not in the schema. Wvlet keeps the schema until the file changes, so compiling the query again doesn't read the file again.

:::note
With the [DuckDB connector](../engines/duckdb.md), DuckDB reads the file, so DuckDB's formats and URLs apply. For example, it also reads zstd-compressed files such as `users.csv.zst`, and URLs with a query string, such as S3 presigned URLs. The Wvlet engine doesn't read those yet.
:::

### Column operators without a known schema

`rename`, `exclude`, and `shift` need the input columns. When the compiler doesn't know them, as with `wvlet compile` for a table with no catalog schema, they compile to star modifiers such as `select * exclude (n_comment)` and `select * rename (n_name as nation_name)` on DuckDB and Snowflake (BigQuery has `* except` but no rename). Other SQL engines, such as Trino and Hive, report an error naming the operator and the table; give the table a schema or select the columns explicitly.

### Sample reference {#sample-reference}

| Form | What it keeps | SQL equivalent |
| --- | --- | --- |
| `sample n` | n random rows | `TABLESAMPLE` |
| `sample n%` | about n% of the rows | `TABLESAMPLE n PERCENT` |
| `sample rendezvous(n%) by keys` | the rows of n% of the key values, consistently across relations | `WHERE hash(seed, keys) < ...` |
| `sample rendezvous(k) by keys` | at most k rows per key value (user-contribution bounding) | `row_number() OVER (PARTITION BY keys ...) <= k` |

You can specify the sampling method: `reservoir` (default), `system`, or `bernoulli`:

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

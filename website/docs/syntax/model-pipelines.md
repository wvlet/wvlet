---
description: "Build Wvlet models like a dbt project: mark models as view, table, incremental, or snapshot, and wvlet build persists them in dependency order, refreshes incremental models with only the changed rows, and deploys projects to a server."
sidebar_label: Model Pipelines
title: Model Pipelines
---

# Model Pipelines

A folder of `.wv` files can work like a [dbt](https://www.getdbt.com/) project. You define [models](data-models.md), mark the ones to persist, and `wvlet build` writes them as tables or views in dependency order. Use it when you want query results kept for dashboards and other tools, or refreshed without recomputing everything. Wvlet works out the dependency graph from model references, so you don't need `ref()` calls or a separate DAG file.

## Start a project {#start-a-project}

`wvlet init` creates a small project that builds as is, with no profile and no database to set up:

```bash
wvlet init shop
cd shop
wvlet build
```

```
build (run: ...) in target/lstore:
  main.stg_orders     6 rows  317ms
  main.daily_revenue  3 rows   63ms
Built 2 models in 1.59s. Tests: 5 passed
```

Each line has the table, its rows, and the time it took to build. The row count is left out where the engine doesn't know it without a scan, such as on Trino.

The project has raw data in `data/orders.csv` and two models. `models/staging/stg_orders.wv` cleans the raw rows, and `models/marts/daily_revenue.wv` sums them by day:

```wvlet
type order_key = {
  order_id: int primary key
}

model stg_orders extends order_key with { materialized: 'table' } = {
  from 'data/orders.csv'
  select
    id as order_id,
    customer,
    status.lower as status,
    ordered_at::date as ordered_on,
    amount::decimal[10,2] as amount
}
```

```wvlet
type day_key = {
  ordered_on: date primary key
}

model daily_revenue extends day_key with { materialized: 'table' } = {
  from stg_orders
  where status != 'cancelled'
  group by ordered_on
  agg _.count as orders, amount.sum as revenue
}
```

`daily_revenue` reads `stg_orders`, so the build writes `stg_orders` first. The build then [tests the rows](#data-tests): each `primary key` must be unique and not null, and the query in `tests/orders.wv` must return no rows. To see the result, query the model:

```bash
wvlet run "from daily_revenue"
```

```
┌────────────┬────────┬───────────────┐
│ ordered_on │ orders │    revenue    │
│    date    │  long  │ decimal(38,2) │
├────────────┼────────┼───────────────┤
│ 2026-01-05 │      2 │        155.50 │
│ 2026-01-06 │      1 │         64.25 │
│ 2026-01-07 │      2 │        228.90 │
├────────────┴────────┴───────────────┤
│ 3 rows                              │
└─────────────────────────────────────┘
```

To make the project yours, replace `data/orders.csv`, or read a table instead of the file, and add a `.wv` file in `models/` for each new model. A model can read models defined in other `.wv` files of the project folder.

This page explains how to choose what each model persists, how the build orders and selects models, how incremental models refresh, and how to organize, deploy, and migrate a project. The [Reference](#reference) at the end lists every config key and option.

## Mark the models to persist {#materializing-models}

Add a `with { }` config to a [model](data-models.md) to choose how `wvlet build` persists it. `materialized:` is the main choice:

| `materialized:` | `wvlet build` writes | Referencing the model |
|-----------------|-------------------------|-----------------------|
| `ephemeral` (default) | Nothing | Inlines the model's query, as plain models always do |
| `view` | `create or replace view` (like `save as view`) | Reads the view during a build |
| `table` | `create or replace table ... as` (like `save to`) | Reads the table during a build |
| `incremental` | A table, rebuilt only when its sources changed (see [Incremental models](#incremental-models)) | Reads the table during a build |
| `snapshot` | A table with the history of the model's rows, which builds add to and never replace (see [Snapshots](#snapshots)) | Reads the history during a build |

Use `table` for results that are expensive to compute or that other tools read, `view` for thin layers that should always reflect their sources, `incremental` for large tables whose sources mostly grow, and `snapshot` to keep what a source overwrites. Leave helper models `ephemeral`. The default wvlet engine has no views, so it inlines `view` models into the models that read them and prints `-- View models inlined into the models that read them`; build with `-t duckdb` to create views (see [Storage](#storage)).

`schema:` and `alias:` choose where the model is written, and `engine:` the connector it is built on; see [Config keys](#config-keys). Configs are checked at compile time, so a typo in a key or a materialization is an error before anything runs.

### Models keep their static type {#static-types-inlined-outside-a-build}

A model reference keeps the model's static type wherever it appears. Wvlet never looks the persisted relation up in the live database to type-check it. A joined model's columns can be qualified by the model's name (`stg_orders.customer_id`), whatever its `materialized:`, `schema:`, or `alias:`. What a reference reads depends on the command:

- During `wvlet build`, a model that reads a materialized model reads its persisted table or view, as dbt's `ref()` does. This also applies when the read goes through ephemeral models without parameters.
- A model can also read another model's relation by its table name, such as `from main.orders` in a model with `schema: 'marts'`. The build still runs it after that model, and `-s +m` selects it.
- `wvlet run` and the REPL read the tables that `wvlet build` wrote; see [Query what you built](#query-built-models).
- Everywhere else (`wvlet compile`, flows, spec tests), models are inlined.

### Query what you built {#query-built-models}

After `wvlet build`, `wvlet run` and the REPL read built models from their tables, and find the same source tables as the build did, with no import or profile:

```bash
wvlet run "from daily_revenue"
```

A line on stderr says which tables the query read and when they were built, so `--format csv` output stays clean:

```
Read built table daily_revenue (built 3 min ago)
```

- **A model that isn't built** runs from its definition, over the built tables of the models it reads. A query therefore never fails because a model has no table yet.
- **A model you edited after its build** also runs from its definition, and the line says so: `Ran daily_revenue from the definition changed since the build`. On the wvlet engine, a build records each model's definition, so formatting isn't an edit. Where [the definition isn't known](#preview), a changed column or a file saved after the build counts as an edit: the model's own file, a file of a model inlined into it, `wvlet.json`, or a file that defines functions, types, or values. The line then says `definition unknown`, since such a check can miss an edit.
- **Built tables can be older than their sources.** New source rows show up after the next build. When an upstream model was edited, the line says `before stg_orders changed`.
- **After a failed build** on the wvlet engine, the tables are still those of the last build that passed. To see the new rows that failed a test, pass `--inline`.
- **To ignore the built tables,** pass `--inline`. Every model then runs from its definition. A run with `--var` does this too, since the tables were built with other values.
- **Queries don't change the build's tables.** In the default `target/lstore`, `save to` in a query writes a table in memory that lasts until the command or the REPL ends, and `delete` or `drop` of a built table is an error. A profile that sets its own storage can still write there.
- **On DuckDB**, this works for a profile whose connector sets a database `path`. The file doesn't tell when each table was built, so the line says `build time unknown, definition unknown`, and an edit is noticed only if it is later than the last write to the file. On Trino, Snowflake, and other engines, models are inlined; read a built table by its qualified name.

### Source columns are checked before a build {#source-columns}

`wvlet build` looks up the columns of the tables and files that models read, on the wvlet engine, DuckDB, and Trino. Methods such as `email.lower` therefore work on source columns, and a misspelled column stops the build, or a `--dry-run`, before anything runs:

```
model stg_customers: Column not found: emial (available: id, email, country)
```

- Only the selected models and the models inlined into them are checked.
- A misspelled column is also found when a method is called on it, as in `emial.lower`. A misspelled struct column, as in `adress.city`, is found only when the model runs.
- A source that isn't there yet, one of another connector, a remote file, the tables that `prepareTPCH` generates in DuckDB, and a relation that the same project builds, when read by its table name, are read without this check. A wrong column then fails when the model runs.

## Build all or part of a project {#building-models}

`wvlet build` builds every materialized model in dependency order. A model builds only after every selected model it reads. The build order lists models by dependency level, in definition order within a level, and models that don't depend on each other build in parallel.

To build part of a project, select models with `-s`:

```bash
# Build every materialized model in dependency order
wvlet build

# Show what a build would change, without building anything
wvlet build --dry-run

# Rebuild incremental models even when their sources are unchanged
wvlet build --full-refresh

# Build one model, its downstream models, or its upstream models
wvlet build -s daily_revenue
wvlet build -s stg_orders+
wvlet build -s +daily_revenue

# Several selectors, comma-separated
wvlet build -s stg_orders,daily_revenue
```

`-s m` builds only `m`, so the materialized models it reads must already be built. If a selection reads a materialized model that has never been built, the build stops before running anything and names the models to build first. `+m` builds them too. See [Selectors](#selectors) for every form.

Materialized models must not form a dependency cycle. That includes a model that reads itself, directly or through ephemeral models. `wvlet build` reports such a cycle as a path (for example `Cyclic model dependency: a -> b -> a`) and builds nothing, even when the selection avoids the cycle.

### Preview the effect of an edit {#preview}

After editing a model, `wvlet build --dry-run` compares the project with the tables of the last build, and writes nothing:

```
Compared with the last build:
  stg_orders (table): columns changed
    + with_tax: decimal(4,2)
    - status: string
  open_orders (table): fails to build, downstream of stg_orders
    Column not found: status (available: order_id, customer_id, amount, with_tax) at open_orders.wv:3:9
  customer_totals (incremental): definition unchanged, downstream of stg_orders
    build: full (stg_orders was rebuilt)
```

- `+`, `-`, and `~` are columns that the build adds, removes, and retypes. The engine plans the edited queries to find them, with the edited upstream models in place of their tables. It reads the columns of tables and files, not their rows. On DuckDB and Trino, it also tells when the order of the columns changes. The wvlet engine adds new and retyped columns last, whatever their place in the query.
- Every model and test that reads a missing column is listed, and the command fails as the build would. With `-s`, the models downstream of the selection are listed too, since they stay as they are and may break at their next build.
- On the wvlet engine, a build records the definition of each model with its table, so an edited filter shows as `definition changed` and other models are `definition unchanged`. Formatting, or moving a model in its file, isn't a change. `same columns` means that the definition isn't known, so the query may differ: on DuckDB and Trino, for a table that an earlier version of Wvlet built or something else has written since, and for a model that calls a script function.
- A [snapshot](#snapshots) whose query no longer has the columns of its history fails here too, as in the build.
- `--sql` also prints the SQL of each model, in build order.

Add `--rows` to compare rows too, for example to see what an edited filter does:

```
$ wvlet build --dry-run --rows
Compared with the last build:
  stg_orders (table): same columns
    rows: 6 -> 6: 1 changed, 0 added, 0 removed
      compared by order_id; read data/orders.csv, stg_orders
      ~ order_id = 6: status placed -> open
  daily_revenue (table): same columns
    rows: 3 -> 2: 1 changed, 0 added, 1 removed
      compared by ordered_on; read data/orders.csv, daily_revenue
      ~ ordered_on = 2026-01-07: orders 2 -> 1, revenue 228.90 -> 18.90
      - ordered_on = 2026-01-06, orders = 1, revenue = 64.25
```

- Rows are matched by the `primary key` of the declaration that the model [extends](#data-tests). Without a key, whole rows are compared, so a changed row counts as one removed and one added.
- `--rows` runs the query of each selected model that is already built, and reads its table. This can cost as much as a build, so select models with `-s`. When rows differ, the query runs once more for the examples.
- Only columns with the same name and type on both sides are compared, and the preview names those whose type changed. The differences include new rows in the sources since the last build, not only the effect of your edit.
- Rows of [snapshots](#snapshots) aren't compared, since their tables are histories.

- The comparison works on the wvlet engine, DuckDB, and Trino. On other connectors, and for a model that reads one built on another engine, the preview says that it can't compare.

### Test the built rows {#data-tests}

`wvlet build` tests each model right after building it, as `dbt build` does. A failed test skips the models built on the tested rows, and the build fails. There are three ways to write a test:

```wvlet
-- 1. Constraints on a declaration that the model extends
type order_row = {
  order_id: int primary key
  code: string unique
  status: string not null
}

model stg_orders extends order_row with { materialized: 'table' } = {
  from raw.orders
  select order_id, code, status, customer_id
  -- 2. Tests at the end of the model's body
  test _.columns should contain 'customer_id'
}
```

```wvlet
-- 3. Queries on models, in any file of the project, such as tests/orders.wv
from stg_orders
where status not in ('new', 'paid', 'shipped')
test _.size should be 0

from stg_orders as o
left join stg_customers as c on o.customer_id = c.customer_id
where c.customer_id is null
test _.size should be 0
```

```
build (run: 01manw6pjbacrsh30b8bmyc9p3) in target/lstore:
  main.stg_orders  7 rows  313ms
  skipped: daily_revenue
  test stg_orders: order_id primary key: failed: 1 was not equal to 0 (first row: order_id = 6, rows_with_this_value = 2)
    See the rows: wvlet run --inline "from stg_orders where order_id is not null group by order_id agg _.count as rows_with_this_value where rows_with_this_value > 1"
Build failed: 1 of 2 models built in 1.67s. Tests: 2 passed, 1 failed, 2 skipped
Nothing was published: the tables are those of the last successful build
```

Copy the command under a failed test to see all its rows. It has `--inline` when the failed build didn't publish the tested table, so it runs the models again.

- `primary key` checks that the columns are unique together and that none is null. `unique` ignores nulls. In a [snapshot](#snapshots), both look only at the current versions.
- A test query counts as a data test when it names a model of the project and writes nothing. See [Test syntax](test-syntax.md) for what `test` can check.
- `-s` runs the tests that name a selected model. A test that also reads a model that has never been built is skipped with a warning.
- A test that reads several models runs after all of them, and stops only the models that are downstream of all of them.
- `with { test_severity: 'warn' }` on a model turns its failed tests into warnings: the build goes on and succeeds. A query on several models only warns when all of them have it.
- To make a single query warn, or to test a source table, write the query as the body of a model of its own, with the `test` line at its end. A full build tests such a model even when no other model reads it, and stores no table for it:

  ```wvlet
  model orders_without_customer with { test_severity: 'warn' } = {
    from stg_orders as o
    left join stg_customers as c on o.customer_id = c.customer_id
    where c.customer_id is null
    select o.order_id, o.customer_id
    test _.size should be 0
  }

  model duplicated_raw_orders = {
    from raw.orders
    group by order_id
    agg _.count as orders
    where orders > 1
    test _.size should be 0
  }
  ```

- `wvlet build --skip-tests` builds without running the tests, and `--dry-run` lists them.

On the wvlet engine, a failed test leaves the tables of the last successful build in place, because a build [publishes its tables together at the end](#when-a-build-fails). On DuckDB, Trino, and other SQL engines each model is written when it is built, so the tables that fail a test stay there until the next build.

### Set values with variables {#variables}

Declare the values that change between builds, such as a start date or a threshold, in `vars` of the project's [`wvlet.json`](#projects), each with its default:

```json
{
  "vars": {
    "start_date": "2026-01-01",
    "min_amount": 10,
    "region": "eu"
  }
}
```

Read them as `var.<name>` in any model, query, test, or function of the project, and give another value for one command with `--var`:

```wvlet
model recent_orders with { materialized: 'table' } = {
  from s`orders_${var.region}`
  where ordered_on >= var.start_date.to_date
  where amount > var.min_amount
}
```

```bash
wvlet build
wvlet build --var start_date=2026-06-01 --var min_amount=100
```

- `build`, `run`, and `compile` take `--var`. The REPL, flows, and servers use the defaults.
- The default sets the type: a string, an integer, a number, or a boolean. A value of another type is an error, and so is a name that `vars` doesn't declare.
- JSON has no dates: write a string, and convert it with `to_date` or `to_timestamp`.
- A changed value changes the model's definition, so an incremental model that reads it is rebuilt.
- In a project with `vars`, don't use `var` as the alias of a table.

### Where built tables live

Builds run on the in-process [wvlet engine](../engines/wvlet-engine.md) by default. The built tables persist in [L-Store databases](../engines/wvlet-engine-tables.md#lstore-databases) in the project's `target/lstore` folder, one per schema: `target/lstore/main` for the default schema, and `target/lstore/marts` for models with `schema: 'marts'`. Later builds of a selection find their upstream models there. `--schema dev` builds the default schema's models into `target/lstore/dev`.

Later builds, `wvlet run`, and the REPL [read the built tables](#query-built-models). To build on another engine, pass `-t duckdb` or a profile; see [Storage](#storage) for the other storage settings.

:::warning
`target/` is disposable. Models whose history can't be rebuilt, such as [snapshots](#snapshots) and `append to` models, need explicit storage: set `lstore` or `lstoreSchemas` on the profile's `wvlet` connector. `-t duckdb` builds into an in-memory database that is gone when the command ends, so persist DuckDB builds with a profile that sets a database `path`.
:::

### When a build fails

A build commits the tables it writes together at its end, as one version of each database it wrote, so a failed build publishes none of them. A failed [data test](#data-tests) fails the build in the same way, and so does cancelling it with `wvlet flow session cancel <run id>`. On the JVM CLI:

- A failed model is retried as its config says (`retries:` and the other [retry keys](#config-keys)).
- Models downstream of a failure are skipped, and the command exits with a non-zero code.
- Runs are recorded, so `wvlet flow session list` and `wvlet flow session show <run id>` show past builds.

To recover from a failure, fix the model and run `wvlet build` again, or rerun only the failed part with a selector such as `wvlet build -s failed_model+`.

## Incremental models

An `incremental` model is a table that `wvlet build` keeps up to date by applying only what changed in its sources since its last build, and skips when nothing changed. You write only the model's query, with no watermark columns or `is_incremental()` filters:

```wvlet
model daily_sales with { materialized: 'incremental' } = {
  from orders
  group by order_date
  agg amount.sum as total
}
```

The rule to remember: after each build, the table equals the model's query over its sources as that build read them. The result is always the same as a full rebuild; incremental refreshes only make it cheaper. The build result shows what each incremental model did:

```
build (run: ...) in target/lstore:
  main.orders       1,200 rows  95ms
  main.daily_sales     31 rows   4ms  no data
Built 2 models (1 unchanged) in 1.21s
```

| Action | Meaning |
|--------|---------|
| `no data` | The model's definition and its source tables are unchanged, so the build doesn't run it |
| `incremental (N changes)` | A source changed, and the build applied the model's change to its table: N rows inserted or deleted |
| `full (<reason>)` | The build rebuilds the model, for example `first build`, `definition changed`, `orders changed, aggregation has no delta rule`, or `--full-refresh` |

Changing only the formatting of a model doesn't rebuild it. How a model is refreshed depends on the shape of its query, as the next sections show.

### Filters and projections

A model whose query only scans, filters, and projects its sources, or concatenates such queries with `concat`, is refreshed incrementally:

```wvlet
model paid_orders with { materialized: 'incremental' } = {
  from orders
  where status = 'paid'
  select order_id, customer_id, amount
}
```

When rows are appended to `orders`, the build runs the query over the new rows only and appends the result. When rows are deleted or updated, it deletes the same number of matching copies from the model's table, comparing whole rows. Compacting a source's files changes nothing. An incremental model reading another incremental model built in the same build receives that model's changes directly.

### Inner joins

Inner joins are refreshed incrementally too, including joins of several tables and a table joined with itself:

```wvlet
model order_details with { materialized: 'incremental' } = {
  from orders
  join customers on orders.customer_id = customers.customer_id
  where orders.status = 'paid'
  select orders.order_id, customers.name, orders.amount
}
```

The build joins the changed rows of `orders` with the current `customers`, and the changed rows of `customers` with `orders` as the last build read it, from the source's [version history](../engines/wvlet-engine-lstore.md). Reading that older version costs a scan of the table, so when both sides of a join change, a large left side can make a full rebuild cheaper (see [When a model rebuilds](#when-a-model-rebuilds)).

### Keyed models

A model can name its key by extending a declaration with `primary key` columns:

```wvlet
type user_key = {
  id: int primary key
}

model active_users extends user_key with { materialized: 'incremental' } = {
  from users
  where status = 'active'
  select id, name, last_login
}
```

Its changes are then applied by key: a changed row replaces the stored row of its key, and only files whose statistics may hold a changed key are rewritten.

- The model must have every column of the declarations it extends, with a compatible type, or it fails to compile. A column declared as `any` matches any type, which `wvlet import dbt` uses for a dbt `unique_key`.
- A build fails without changing the table when the change inserts a key the table already holds or deletes a key it doesn't hold; `--full-refresh` rebuilds it.
- A full build fails the same way when the query returns two rows with the same key, so fix the query or the declared key before building again.

### Aggregations

Aggregations and `distinct` are refreshed by group. The group keys are the model's key, so you don't declare one:

```wvlet
model sales_by_day with { materialized: 'incremental' } = {
  from orders
  group by order_date
  agg _.count as orders, amount.sum as revenue, amount.max as largest
}
```

- When rows are only appended to the sources, the build aggregates the new rows and merges them into the stored rows of their groups, without reading the sources again. This applies to `count`, `count_if`, `sum`, `min`, and `max`. Sums of `double` values are not merged, because the order of addition changes the result, and neither are `min` and `max` of `double` and `string` values.
- For other changes and other aggregates, such as `avg`, `count(distinct ...)`, or `median`, the build recomputes only the groups whose input rows changed, from the current sources, and replaces their rows. Rows of other groups stay as they are.
- A filter on the aggregated rows (`having`, or `where` after `agg`) and a projection that keeps the group keys work the same way.
- A model reading an aggregation model in the same build receives only the changed groups.

### Window functions

Window functions with `partition by` are refreshed by partition:

```wvlet
model latest_orders with { materialized: 'incremental' } = {
  from orders
  select customer_id, order_id, amount,
    row_number() over (partition by customer_id order by order_date desc, order_id) as pos
  where pos = 1
}
```

The build recomputes the partitions whose rows changed and leaves the others as they are. Keep the `partition by` columns in the output. When windows have different partitions, keep a column they all share. Add a unique column to `order by`, as above: rows that tie can come out in any order, in an incremental build as in a full one.

### Time windows

A build reads `current_date`, `current_timestamp`, and `now()` as the time it started, and records that time with the model. In one filter, they define a time window that moves with each build:

```wvlet
model recent_orders with { materialized: 'incremental' } = {
  from orders
  where order_date > current_date - '7 days':duration
}
```

When the window moves, for example on the next day, the build deletes the rows that left the window and inserts the rows that entered it, along with any change to the sources, without rebuilding the model. A build on the same day finds nothing to do (`no data`) when the sources didn't change. The filter can come before an aggregation, so a model can count the orders of the last 7 days by day or by customer; only the groups whose rows entered or left the window change. A model that uses these functions in more than one filter, outside a filter (for example `add current_date as built_on`), in a filter after an aggregation, or on the right side of a left join is rebuilt on every build.

### When a model rebuilds

Right and full joins, window functions without `partition by` or over the result of another window function, nested aggregations, subqueries, `order by`, and `limit` rebuild the model when a source changes, with the reason shown, for example `full (orders changed, full join has no delta rule)`. To avoid a rebuild for nested aggregations, split them into one incremental model per aggregation.

A model written with [`with` clauses](./data-models.md#name-a-subquery-with-with) refreshes as if each subquery were written where it is read. The last subquery can end in an aggregation, but an aggregation that another subquery or a join reads is a nested one. The reason names the subquery, for example `full (orders changed, aggregation in the CTE totals has no delta rule)`: make that one an incremental model of its own.

A model also rebuilds:

- When an upstream `table` model was rebuilt in the same build. An upstream incremental model that has to rebuild passes on only the rows that differ from its previous result, so the models reading it still refresh incrementally, unless its table is large (over 32 MiB), its definition changed, or the build uses `--full-refresh`.
- When a refresh would read more than half as much data as a rebuild (`too many changes`).
- When a source changed and the model then went more than 7 days without a build. Until then, the sources keep the versions the model needs, whatever their retention. For a source in another schema, the build keeps a subscription in that schema's database, named `model-...`, which `show subscriptions` lists; dropping the model drops it.
- After a build that rebuilt a `table` model of another schema: a model reading it rebuilds once more when you build it alone (`full (the last build's write to <table> is unconfirmed)`), because the two schemas commit separately.
- When its table was written outside its builds, for example by `append to` (`full (table changed since its build)`).

Some models are rebuilt on every build, with the reason shown:

- Models built on Iceberg tables, in-memory tables, or a SQL engine such as DuckDB or Trino (`no change feed on <target>`): skipping needs the change history of [L-Store](../engines/wvlet-engine-lstore.md), the default storage of builds.
- Models reading a file, or a table outside the build's storage, such as a database added with `import database` or a table of another connector. Tables of other schemas are followed like the model's own: each schema is a separate L-Store database under `target/lstore`.
- Models calling a function whose result changes between builds, such as `random()` or `uuid()`, and models using `current_date`, `current_timestamp`, or `now()` anywhere other than in one filter (see [time windows](#time-windows)).

`wvlet build --full-refresh` rebuilds every selected incremental model anyway. `wvlet build --dry-run` prints each incremental model's action. A failed build commits nothing, so every model keeps its previous data and state, and running `wvlet build` again is always safe.

## Snapshots

A `snapshot` model keeps the history of a source whose rows are updated or deleted in place, like a dbt snapshot. Each build compares the model's rows with the last ones it saw, and records what changed:

```wvlet
type customer_key = {
  id: int primary key
}

model customer_history extends customer_key with {
  materialized: 'snapshot',
  updated_at: updated_at
} = {
  from raw_customers
  select id, name, country, updated_at
}
```

The table has the model's columns and two more. `valid_from` is when a version of a row started, and `valid_to` when it ended, or NULL for the current version. After customer 1 moved from the US to Canada:

| id | name | country | updated_at | valid_from | valid_to |
|----|------|---------|------------|------------|----------|
| 1 | Ann | US | 2026-01-01 00:00:00 | 2026-01-01 00:00:00 | 2026-02-05 08:30:00 |
| 1 | Ann | CA | 2026-02-05 08:30:00 | 2026-02-05 08:30:00 | |

Other models of the build read it by name:

```wvlet
-- The customers as they are now
model current_customers with { materialized: 'table' } = {
  from customer_history
  where valid_to is null
}

-- Each order with the country its customer had at the time
model orders_by_country with { materialized: 'table' } = {
  from orders
  join customer_history
    on customer_id = id
    and ordered_at >= valid_from
    and (ordered_at < valid_to or valid_to is null)
  group by country
  agg _.count as orders
}
```

A snapshot needs a key to follow each row: `extends` a declaration with `primary key` columns, as [keyed models](#keyed-models) do. Choose how a build finds the changed rows:

- With `updated_at: <column>`, a row has changed when that column is later than in its current version. The new version starts at that time. Use it when the source updates the column with every change.
- Without `updated_at`, a build compares the columns, and a new version starts at the time of the build. `compare: [name, country]` compares only those columns. By default, all columns outside the key are compared.

A row that is gone from the source gets the time of the build as its `valid_to`. If it returns later, a new version starts, and the time between stays a gap. With `deleted_rows: 'ignore'`, missing rows stay current. Use that when the query returns only a part of the source, such as the last few days.

What to expect from builds:

- A build sees only the state of the source at that time, so a row that changes twice between two builds gets one new version.
- A build that finds no change writes nothing, and a failed build adds nothing, so running `wvlet build` again is always safe.
- `--full-refresh` doesn't rebuild a snapshot, because its history exists nowhere else. To start over, drop the table.
- A build fails without changing the history when two rows have the same key, a key is NULL, or the `updated_at` column of a row is NULL.
- A build also fails when the model's columns or their types differ from those of the history. Keep the same columns, or change the table with `alter table` first.
- `valid_from` and `valid_to` are timestamps without a time zone, in UTC. An `updated_at` with a time zone is converted.

:::warning
Set a place for the history before you rely on it: `wvlet build` warns when it goes to the default `target/lstore`, which is disposable, or to an in-memory DuckDB database. Set `lstore` or `lstoreSchemas` on the profile's `wvlet` connector, or a database `path` on a `duckdb` connector.
:::

Snapshots work on the wvlet engine and DuckDB. On Trino, Snowflake, and other engines, a snapshot model fails with an error that says so. `wvlet run "from customer_history"` [reads the history](#query-built-models) once it is built; with `--inline`, it returns only the current rows of the source.

## Check that sources are fresh {#source-freshness}

A build succeeds even when the job that loads a source has stopped, and then your tables quietly show old data. To catch this, compare the newest load time in the source with the current time in a [test](test-syntax.md), for example in `freshness/orders.wv`:

```wvlet
-- Orders arrive every hour
from raw.orders
agg updated_at.max as last_loaded_at
select last_loaded_at > now() - '6 hours':duration as is_fresh
test _.rows should be [[true]]
```

Run it before the build, so that a stale source stops the job:

```bash
wvlet run -f freshness/orders.wv && wvlet build
```

The test also fails when the source is empty. `now()` is in UTC, so compare it with a column in UTC. To run the check on a schedule, or to send an alert when it fails, call both commands from your scheduler.

## Projects and `wvlet.json` {#projects}

A `wvlet.json` file marks the root of a project and sets where its models and flows write, like dbt's target schema. It is JSONC: comments and trailing commas are allowed.

```jsonc
{
  "name": "finance_etl",
  // The default catalog and schema of wvlet build and wvlet flow
  "target": { "catalog": "prod", "schema": "finance" }
}
```

- `wvlet build` and `wvlet flow` find the project from any subfolder: without `-w` (or with `-w .`), they use the nearest folder at or above the current folder that holds a `wvlet.json`, and put `target/` there. `-w <folder>` names the project folder directly.
- `target` is not the engine that `-t, --target` picks. It changes the default catalog and schema of the profile: `--catalog` and `--schema` override it, and a model's own `schema:` config still applies to that model. On the wvlet engine, `"schema": "finance"` builds the default schema's models into `target/lstore/finance`.
- Without a `wvlet.json`, the folder is a project without a name, and the commands work as they did before.
- `wvlet run` and the REPL read the models of `-w`, by default the current folder, and use `target` to find the [built tables](#query-built-models). `wvlet compile` ignores `target`.

- With a `wvlet.json`, every command that reads the folder, such as `wvlet build`, `flow`, `run`, and `compile`, finds the `.wv` and `.sql` files of all its subfolders at any depth, so dbt's `models/staging` and `models/marts` layout works as is. `spec/`, `target/`, hidden folders, `node_modules`, and nested folders with a `wvlet.json` of their own are skipped.
- Without one, a subfolder is searched only when the folder above it has a source file, so that starting Wvlet in a large folder stays fast. `models/` is searched too when it holds a `.wv` file and the work folder has no source file itself.

See [`wvlet.json` keys](#wvletjson-keys) for every key.

### Deploy a project to a server {#deploy}

`wvlet deploy` uploads a project to a [wvlet server](../usage/remote-server.md) as a new revision, usually from CI after the project's tests pass. The server keeps every revision, so a bad deploy is undone by making an older revision active again.

```bash
# In CI, on the server host: the token is read from WVLET_SERVER_TOKEN
wvlet deploy --server http://localhost:9090 -m "Add daily revenue"
# Deployed finance_etl revision 7 (commit 1a2b3c4d5e6f): 12 files, active

wvlet project revisions --server http://localhost:9090
wvlet project run daily --server http://localhost:9090
# Started finance_etl revision 7: daily run 01JF...
wvlet project rollback 6 --server http://localhost:9090
```

- The project needs a `name` in its `wvlet.json`. `wvlet deploy` finds the project like `wvlet build` does.
- It uploads `wvlet.json` and the project's `.wv` and `.sql` files (a module can be a `.sql` file), skipping `spec/`, `target/`, hidden folders such as `.git`, `node_modules`, and nested projects. Data files are not uploaded: read data from catalogs or object stores.
- A revision records the Git commit (`--commit`, else `GITHUB_SHA` or `CI_COMMIT_SHA`, else `git rev-parse HEAD`) and the deployer (`--deployer`, else `GITHUB_ACTOR`, `GITLAB_USER_LOGIN`, or `USER`). The server never reads Git itself. On a server with [users](../usage/remote-server.md#users-and-sign-in), the deployer is the signed-in user; with the static token, it is what the client reports.
- On a server with an [access policy](../usage/remote-server.md#access-control), a new project needs `create` on your org and makes you its owner; later deploys and rollbacks need `deploy` on the project, and changing `runAs` needs `ownership`.
- Revisions are numbered from 1 per project and never change. A deploy makes its revision active unless `--no-activate` is given; `wvlet project rollback <n>` makes revision `n` active. A later deploy gets the next number.
- The server does not compile a revision. Run `wvlet compile` or `wvlet build --dry-run` in CI before deploying.
- The server answers only `localhost` today, so run `wvlet deploy` on the server host or through a tunnel that keeps the `Host: localhost` header.

The server runs a project's flows from its active revision:

- Flows with a `schedule:` run on the server from the moment their revision becomes active. A deploy or `wvlet project rollback` switches the schedules to the new active revision at once. If the active revision doesn't compile, the project's flows are not scheduled until a revision that compiles becomes active.
- `wvlet project run <flow>` starts one run of a flow of the active revision. Pass arguments as a flow call: `wvlet project run "daily(segment = 'a')"`. The command returns once the run has started; follow it in the server's web UI.
- Each run records its project and revision. Resuming a failed run reruns the revision it ran, even after a newer deploy or a rollback.
- Runs write into the `target` catalog and schema of the revision's `wvlet.json`, which win over the server's `--catalog` and `--schema`. Tables of the in-process wvlet engine without their own storage go to an L-Store database of the project in the server's `projectsDir`, so projects don't share tables by accident.
- With an access policy, each run of a project's flow runs as the active revision's `runAs`, else the user who deployed that revision, in the deployer's org. A change of the project's owner doesn't change who runs. Set `runAs` when several users deploy a project, so that its runs keep one identity; anyone with `deploy` on it then runs code as that user. Every stage, `wait until` sensor, `save`/`append`, and activation is checked against that user's grants when it runs, and the run needs `run_job` on the org. A denied stage fails with `PERMISSION_DENIED` in the run's history, so revoking a grant stops the next run. Without a policy, flows run as the server.
- With an access policy, starting, resuming, or cancelling a run needs `trigger` on the project or an admin of the org that deployed it, and its runs are shown to users with any grant on it (`usage` included), to admins of that org, and to server admins. Runs always execute as that same user, whoever starts them. If the project's `runAs` has changed since a run, resuming it needs the same rights as changing `runAs` back.
- The server doesn't apply `keep_runs:` to project runs yet, and runs of different projects don't satisfy each other's `depends on`.

## Extract models from your queries {#extracting-models}

Dashboards and query logs often scan and aggregate the same tables again and again, each time with a different filter or measure. `wvlet model extract` finds that repeated work and proposes models that compute it once:

```bash
wvlet model extract queries/ -o models/
```

```sql title='queries/paid.sql'
select ss_item_sk, sum(ss_net_paid) as paid
from store_sales where ss_quantity between 1 and 20 group by ss_item_sk
```

```wvlet title='queries/large.wv'
from store_sales
where ss_quantity > 40
group by ss_item_sk
agg _.count as orders
```

Both queries group `store_sales` by `ss_item_sk`, so they share one model that reads the table once. Each aggregate counts only the rows of its own query, and `rows_q1` keeps the items that only the first query's filter selects:

```wvlet
model store_sales_by_ss_item_sk = {
  from store_sales
  where (ss_quantity between 1 and 20 or ss_quantity > 40)
  group by ss_item_sk
  select
    ss_item_sk,
    sum(if ss_quantity between 1 and 20 then ss_net_paid else null) as paid,
    count_if(ss_quantity between 1 and 20) as rows_q1,
    count_if(ss_quantity > 40) as orders
}
```

The queries become reads of the model, and return the same rows as before:

```wvlet
from store_sales_by_ss_item_sk
where rows_q1 > 0
select ss_item_sk, paid
```

- Queries that group the same tables by the same keys share an aggregated model. Queries over the same joined tables share a model of the joined rows, with an `in_q<n>` column per query for its filter.
- It reads `.wv` and `.sql` files, so a folder of SQL from a query log works as input. It needs no connection: tables are matched by name.
- `--verify` runs every query and its rewrite on your profile and compares the rows. Run it before replacing queries in production.
- A query is left out, with the reason, when it uses an outer join, a subquery in its `from`, a self join, `random()` or another volatile function, or an aggregate the model would change, such as `array_agg` under a different filter.

:::warning
A model of joined rows holds every row that any of its queries reads. When one query has no filter, the report warns that the model holds every joined row: [materialize](#materializing-models) it only if that size is acceptable.
:::

## Migrating from dbt

`wvlet import dbt` turns a dbt project into a folder of Wvlet models that `wvlet build` builds in the same order dbt does. dbt doesn't need to be installed:

```bash
wvlet import dbt ~/jaffle_shop -o jaffle_wv
```

```
Converted dbt project jaffle_shop to jaffle_wv: 7 models, 3 seeds, 15 data tests
1 TODO(s) need a manual fix:
  models/order_columns.wv (models/marts/order_columns.sql): line 2: `adapter` is not supported
See jaffle_wv/dbt-import-report.md
```

The folder holds:

- `models/<name>.wv`: one model per dbt model, with its materialization from `config()`, `schema.yml`, or the `+materialized` folders of `dbt_project.yml` (dbt's default is `view`). The SQL is converted to flow style as [`wvlet to_wvlet`](coming-from-sql.md#convert-a-query-to-flow-style) does.
- `seeds/<name>.wv`: each seed CSV as a `table` model with its rows inlined as values and the column types inferred (integer, double, boolean, date, timestamp, or string; `column_types` overrides them). Seeds over 1,000 rows read a copy of the CSV file instead.
- `tests/<model>.wv`: the `unique`, `not_null`, `accepted_values`, and `relationships` tests that `schema.yml` declares for models, seeds, and sources, and the singular tests of `tests/*.sql`, as queries that return the failing rows followed by `test _.size should be 0`. A test with `severity: warn`, or of a source, is written as [a model of its own](#data-tests).
- `snapshots/<name>.wv`: each dbt snapshot as a [`snapshot` model](#snapshots). The `timestamp` strategy becomes `updated_at:`, the `check` strategy `compare:`, and `deleted_rows: 'ignore'` keeps dbt's default for deleted rows. Models that read a snapshot get `valid_from` and `valid_to` in place of `dbt_valid_from` and `dbt_valid_to`. A model that reads another `dbt_` column of a snapshot, such as `dbt_scd_id`, stays a TODO. See [Keep the history of dbt snapshots](#dbt-snapshot-history).
- `dbt-import-report.md`: what needs a manual fix, what changed meaning, and what was left out, such as descriptions, tags, hooks, source freshness, exposures, and packages.

For example, this dbt model:

```sql
{{ config(materialized='incremental', unique_key='order_id') }}

select order_id, customer_id, order_date, amount
from {{ ref('orders') }}
where status in ('completed', 'shipped')
{% if is_incremental() %}
  and order_date > (select max(order_date) from {{ this }})
{% endif %}
```

becomes:

```wvlet
type completed_order_totals_key = {
  order_id: any primary key
}

model completed_order_totals extends completed_order_totals_key with { materialized: 'incremental' } = {
  from orders
  where status in ('completed', 'shipped')
  select order_id, customer_id, order_date, amount
}
```

The import renders the Jinja that dbt models commonly use: `ref()`, `source()` (as the table's `schema.identifier`), `var()` (see below), `config()`, `{% if %}`, `{% for %}`, `{% set %}`, and the macros of the project's `macros/` folder. It removes `{% if is_incremental() %}` blocks, because a Wvlet incremental model applies only the changed rows without a filter (see [Incremental models](#incremental-models)). The `unique_key` of an incremental model becomes the model's key: a declaration with `any primary key` columns that the model `extends`.

A dbt variable that is a whole value of a query, such as `amount > {{ var('min_amount') }}` or `day >= '{{ var("start_date") }}'`, becomes a [variable](#variables), `var.min_amount`, with its default in the `wvlet.json` of the converted project. Elsewhere, such as in a list, a decimal number, a part of a string, or an `{% if %}`, the import writes the value itself and names the variable in the report, since `--var` doesn't change it there.

:::warning
Anything else, such as `adapter`, `run_query()`, `env_var()`, or macros of packages like `dbt_utils`, is not guessed. The model stays in its file as a commented-out `TODO(dbt)` with the original code, the model definition to write, and the models it reads, and the report lists it. Models that read a TODO model fail to compile until you rewrite it in Wvlet. An AI agent can do the rewrite: `wvlet skill show dbt-migration` prints the guide it follows, with dbt-to-Wvlet mappings for macros and `dbt_utils`.
:::

SQL's `a || b` isn't converted either, because it differs from Wvlet's `+`: `||` returns NULL when either side is NULL, and [`+` counts NULL as an empty string](expressions.md#concatenate-strings). Write `a + b`, or `if a is null or b is null then null else a + b` where a side can be NULL and the result must be too.

After fixing the TODOs, build and test the project:

```bash
wvlet build -w jaffle_wv               # view models are inlined; -t duckdb creates them as views
```

The build also runs the converted [data tests](#data-tests) in `tests/` on the built rows. The import refuses to write into a folder that isn't empty; `--force` overwrites the files it writes.

Wvlet doesn't add a text-template layer like Jinja. Templates would lose compile-time type checking, and with it the ability to compile one model to several SQL engines. [Feature parity with dbt](#feature-parity-with-dbt) maps each dbt feature to its Wvlet counterpart.

### Keep the history of dbt snapshots {#dbt-snapshot-history}

A converted snapshot starts with an empty history. To continue the one that dbt recorded, copy its table before the first build, with the names of Wvlet's validity columns:

```wvlet
from dbt_history.customers_snapshot
rename dbt_valid_from as valid_from, dbt_valid_to as valid_to
exclude dbt_scd_id, dbt_updated_at
save to customers_snapshot
```

Save it under the model's name, with its `schema` when it has one. The copy must have the columns and types of the model's query, and `timestamp` columns without a time zone, in UTC, for the validity. Otherwise the build says what differs and changes nothing.

## Reference

### Config keys

| Key | Description |
|-----|-------------|
| `materialized` | `ephemeral` (default), `view`, `table`, `incremental`, or `snapshot`; see [Mark the models to persist](#materializing-models) |
| `schema` | Target schema. Defaults to the profile's current schema |
| `alias` | Target relation name. Defaults to the model name |
| `engine` | Profile connector to build the model on. Defaults to the default engine |
| `test_severity` | `error` (default), or `warn` to only warn about the model's failed [data tests](#data-tests) |
| `updated_at` | [Snapshots](#snapshots): the column with the time a row was last updated. By default, columns are compared |
| `compare` | [Snapshots](#snapshots): the columns to compare, as a name or a list of names. Defaults to all columns outside the key |
| `deleted_rows` | [Snapshots](#snapshots): `'close'` (default) ends the current version of a row that is gone from the source, and `'ignore'` keeps it |
| `retries`, `timeout`, `retry_delay`, `backoff`, `max_retry_delay` | Retry and timeout settings for the model's build step, with the same meaning as [stage configuration](flow.md#stage-configuration) |

- Configs are checked at compile time. An unknown key or materialization is an error, and so is a value of another type, such as `timeout: '5m'` instead of `timeout: 5m`.
- Materializing a model with parameters is an error, because such a model has no single result to persist.
- Two materialized models on one engine can't persist to the same relation, for example the same `schema` and `alias`.

### Selectors

| Selector | Selects |
|----------|---------|
| `m` | Model `m` only. The materialized models it reads must already be built |
| `m+` | `m` and every model downstream of it |
| `+m` | `m` and every model upstream of it |
| `+m+` | Both directions |

Separate several selectors with commas. A selector that names no model (for example `-s ""`) is an error.

### wvlet build options

`wvlet build` finds its project folder as [Projects](#projects) describes, and takes `-w <folder>`, `-t <engine>`, `-p, --profile`, `--catalog`, `--schema`, `-s`, `--dry-run`, `--full-refresh`, and, on the JVM CLI, `--run-store`, as [`wvlet flow`](flow.md#wvlet-flow-cli) does. See the [CLI reference](../usage/cli-reference.md) for every command.

### Storage

- By default, a build writes one L-Store database per schema under the project's `target/lstore`, and commits the tables it writes together at its end, as one version of each database it wrote.
- A `wvlet` connector of a profile can set its own `lstore` (one database, whose schemas commit together) or `lstoreSchemas` folder instead, or a `warehouse` folder to keep Iceberg tables.
- A project folder holds a `wvlet.json`, a `.wv` file, or a `.wv` file in `models/`. For any other work folder, the storage is `~/.cache/wvlet/target/lstore`, which all such folders share.
- Earlier versions used that shared folder also for a project without a `.wv` file directly in its root. After upgrading, such a project's first build builds every model again, and its flow runs and a server's queued tasks recorded in `~/.cache/wvlet/target` are no longer listed: finish them before you upgrade.
- The wvlet engine keeps views only until a session ends, so its builds inline `view` models (built on the default engine) into the models that read them, as ephemeral models are: the results are the same, but no view is created for other tools to query. To create views, build on DuckDB with `wvlet build -t duckdb` or another connector.
- Builds before L-Store became the default kept Iceberg tables in `target/warehouse`. Builds no longer read them, so the first build after upgrading builds every materialized model again, and a selection whose upstream models exist only in `target/warehouse` fails until they are built. To keep using those tables, set `"warehouse": "target/warehouse"` on the profile's `wvlet` connector.

### JVM, npm, and Native CLIs

On the JVM CLI, a build runs on the flow executor as a flow named `build`, with one stage per model and data test, as [When a build fails](#when-a-build-fails) describes. The npm and Native `wvlet` build the same models into the same `target/lstore`, and print the same result, with these differences. Where the Homebrew `wvlet` [runs natively](../usage/cli-reference.md#native-commands), it uses the JVM for a project with a `timeout`, `--run-store`, another `engine:`, or a connector to another system:

- Models build one at a time, in build order.
- `retries`, `retry_delay`, `backoff`, and `max_retry_delay` apply, but `timeout` is not enforced (a warning says so), so a slow attempt isn't stopped or retried.
- The Native `wvlet` records its runs in the default run store, so `wvlet flow session` of the JVM CLI lists them, and `wvlet flow session cancel` stops a build once its current model or test ends, where the JVM CLI stops that model too. The npm `wvlet` records none. `--run-store` is an error on both.
- A model can't read a model built on another `engine:`; the JVM CLI copies such tables between engines.
- Engines are the wvlet engine, DuckDB, and Trino; Snowflake and other JDBC connectors need the JVM CLI.

### `wvlet.json` keys {#wvletjson-keys}

| Key | Description |
|-----|-------------|
| `name` | The project name: a letter or `_`, then letters, digits, and `_`. Optional for local use; required by `wvlet deploy` |
| `target.catalog`, `target.schema` | The catalog and schema that models and flows write into by default, like dbt's target schema. Both are optional |
| `vars` | The project's [variables](#variables): the name and default value of each |
| `runAs` | The principal a server runs the project's flows as, by default the user who deployed the revision. Unused by the CLI. Recorded with each [deployed revision](#deploy) |

Unknown keys print a warning, so older `wvlet` releases can read manifests that use newer keys. Malformed JSON or an invalid `name` is an `INVALID_ARGUMENT` error that names the file.

### Feature parity with dbt

| dbt | Wvlet |
|-----|-------|
| `dbt init` | [`wvlet init`](#start-a-project), whose project builds with no profile |
| Models and `ref()` | `model` definitions referenced by name, type-checked at compile time |
| Materializations: view, table, ephemeral | `with { materialized: ... }` |
| Incremental models | [`materialized: 'incremental'`](#incremental-models), skipped while their sources are unchanged and refreshed with only the changed rows for scan, filter, projection, inner and left join, aggregation, `distinct`, and partitioned window queries, with no `is_incremental()` filters to write. Rows deleted from a source leave the model too, which dbt needs a hook or `--full-refresh` for. Right and full joins, and joins with an aggregated CTE, are rebuilt for now: make such a CTE a model of its own to refresh them incrementally. Keyed upserts with [`append to t on keys`](table-management.md#keyed-append-insert-or-update) |
| `dbt build --select` | `wvlet build -s` |
| `dbt ls --select state:modified+` with a saved manifest | [`wvlet build --dry-run`](#preview) compares with the built tables, column changes included, and `--rows` compares rows. Without `--rows`, an edit that keeps the columns shows only for incremental models |
| Sources | [`table` declarations](types.md#declaring-table-schemas) bound to `catalog.schema`. [Check freshness](#source-freshness) with a test over the newest load time, in place of `freshness:` and `loaded_at_field` |
| Seeds | `from 'file.csv'` with [`save to t if not exists`](table-management.md#seeding-a-table-once) |
| Snapshots (SCD2) | [`materialized: 'snapshot'`](#snapshots) on a model with a key: `updated_at:` is the timestamp strategy, `compare:` the check strategy, and `deleted_rows:` is `hard_deletes`, with `invalidate` as the default. On the wvlet engine and DuckDB |
| Singular data tests | [`test` queries](#data-tests) on the built rows, run by `wvlet build` |
| Generic tests (unique, not_null, relationships, accepted_values) | [`primary key`, `unique`, and `not null`](#data-tests) on a declaration that the model extends. Relationships and accepted values are [`test` queries](#data-tests), which `wvlet import dbt` writes |
| Test `severity` | [`test_severity: 'warn'`](#data-tests) on a model, or on a small model that holds a single test |
| Jinja macros | Type-checked building blocks: reusable query fragments (`def is_adult = where age >= 18`) and scalar functions (`def double(x: int): int = x * 2`), parameterized models, [`for` loops](statements.md#for-loops), interpolated table names (``s`name_${x}` ``), and `import` |
| `adapter.dispatch` | Engine-specific standard library and `trait ... in <dialect>` |
| `var()` and `--vars` | [`var.<name>`](#variables) with typed defaults in `wvlet.json`, and `--var name=value` |
| `env_var()` | [`--var name="$NAME"`](#variables) on the command line, and `${NAME}` in [profiles](../usage/connectors.md) |
| Pre- and post-hooks | `execute` statements in flows. Model hooks are planned |
| Docs and lineage | `---` doc comments. Generated docs and lineage are planned |
| Targets and profiles | [Profiles](../usage/connectors.md) |

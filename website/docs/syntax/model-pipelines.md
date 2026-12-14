---
sidebar_position: 3
---

# Model Pipelines

A folder of `.wv` files can work like a [dbt](https://www.getdbt.com/) project. You define models,
mark the ones to persist, and `wvlet build` builds them in dependency order. Wvlet works out the
dependency graph from model references, so you don't need `ref()` calls or a separate DAG file.

## Materializing Models

Add a `with { }` config to a [model](data-models.md) to choose how `wvlet build` persists it:

```wvlet
-- models/staging.wv
model stg_orders with { materialized: 'view' } = {
  from raw.orders
  where status != 'cancelled'
}

-- models/marts.wv
model customer_totals with { materialized: 'table', schema: 'marts' } = {
  from stg_orders
  group by customer_id
  agg amount.sum as total
}
```

| `materialized:` | `wvlet build` writes | Referencing the model |
|-----------------|-------------------------|-----------------------|
| `ephemeral` (default) | Nothing | Inlines the model's query, as plain models always do |
| `view` | `create or replace view` (like `save as view`) | Reads the view during a build |
| `table` | `create or replace table ... as` (like `save to`) | Reads the table during a build |
| `incremental` | A table, rebuilt only when its sources changed (see [Incremental models](#incremental-models)) | Reads the table during a build |

Other config keys:

| Key | Description |
|-----|-------------|
| `schema` | Target schema. Defaults to the profile's current schema |
| `alias` | Target relation name. Defaults to the model name |
| `engine` | Profile connector to build the model on. Defaults to the default engine |
| `retries`, `timeout`, `retry_delay`, `backoff`, `max_retry_delay` | Retry and timeout settings for the model's build step, with the same meaning as [stage configuration](flow.md#stage-configuration) |

Configs are checked at compile time. An unknown key or materialization is an error. So is
materializing a model with parameters, because such a model has no single result to persist. Two
materialized models on one engine can't persist to the same relation, for example the same `schema` and `alias`.

### Static types, inlined outside a build

A model reference keeps the model's static type wherever it appears. Wvlet never looks the
persisted relation up in the live database to type-check it.

- During `wvlet build`, a model that reads a materialized model reads its persisted table or view,
  as dbt's `ref()` does. This also applies when the read goes through ephemeral models without parameters.
- A model can also read another model's relation by its table name, such as `from main.orders` in a
  model with `schema: 'marts'`. The build still runs it after that model, and `-s +m` selects it.
- Everywhere else (`wvlet run`, the REPL, spec tests), models are inlined as before. Queries
  therefore never fail on a table that has not been built yet, and never read stale results.

## Incremental Models

An `incremental` model is a table that `wvlet build` keeps up to date by applying only what changed in its sources since its last build, and skips when nothing changed. You write only the model's query:

```wvlet
model daily_sales with { materialized: 'incremental' } = {
  from orders
  group by order_date
  agg amount.sum as total
}
```

After each build, the table equals the model's query over its sources as that build read them. The build result shows what each incremental model did:

```
flow build (run: ...):
  stage orders: success (attempts: 1)
  stage daily_sales: success (attempts: 1), no data
```

| Action | Meaning |
|--------|---------|
| `no data` | The model's definition and its source tables are unchanged, so the build doesn't run it |
| `incremental (N changes)` | A source changed, and the build applied the model's change to its table: N rows inserted or deleted |
| `full (<reason>)` | The build rebuilds the model, for example `first build`, `definition changed`, `orders changed, aggregation has no delta rule`, or `--full-refresh` |

Changing only the formatting of a model doesn't rebuild it.

A model whose query only scans, filters, and projects its sources, or concatenates such queries with `concat`, is refreshed incrementally:

```wvlet
model paid_orders with { materialized: 'incremental' } = {
  from orders
  where status = 'paid'
  select order_id, customer_id, amount
}
```

When rows are appended to `orders`, the build runs the query over the new rows only and appends the result. When rows are deleted or updated, it deletes the same number of matching copies from the model's table, comparing whole rows. Compacting a source's files changes nothing. An incremental model reading another incremental model built in the same build receives that model's changes directly. The result is always the same as a full rebuild.

Inner joins are refreshed incrementally too, including joins of several tables and a table joined with itself:

```wvlet
model order_details with { materialized: 'incremental' } = {
  from orders
  join customers on orders.customer_id = customers.customer_id
  where orders.status = 'paid'
  select orders.order_id, customers.name, orders.amount
}
```

The build joins the changed rows of `orders` with the current `customers`, and the changed rows of `customers` with `orders` as the last build read it, from the source's [version history](../engines/wvlet-engine-lstore.md). Reading that older version costs a scan of the table, so when both sides of a join change, a large left side can make a full rebuild cheaper (see below).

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

The model must have every column of the declarations it extends, with a compatible type, or it fails to compile. A column declared as `any` matches any type, which `wvlet import dbt` uses for a dbt `unique_key`. Its changes are then applied by key: a changed row replaces the stored row of its key, and only files whose statistics may hold a changed key are rewritten. A build fails without changing the table when the change inserts a key the table already holds or deletes a key it doesn't hold; `--full-refresh` rebuilds it. A full build fails the same way when the query returns two rows with the same key, so fix the query or the declared key before building again.

Aggregations and `distinct` are refreshed by group. The group keys are the model's key, so you don't declare one:

```wvlet
model sales_by_day with { materialized: 'incremental' } = {
  from orders
  group by order_date
  agg _.count as orders, amount.sum as revenue, amount.max as largest
}
```

When rows are only appended to the sources, the build aggregates the new rows and merges them into the stored rows of their groups, without reading the sources again. This applies to `count`, `count_if`, `sum`, `min`, and `max`; sums of `double` values are not merged, because the order of addition changes the result, and neither are `min` and `max` of `double` and `string` values. For other changes and other aggregates, such as `avg`, `count(distinct ...)`, or `median`, the build recomputes only the groups whose input rows changed, from the current sources, and replaces their rows. Rows of other groups stay as they are. A filter on the aggregated rows (`having`, or `where` after `agg`) and a projection that keeps the group keys work the same way. A model reading an aggregation model in the same build receives only the changed groups.

Outer joins, window functions, nested aggregations, subqueries, `order by`, and `limit` still rebuild the model when a source changes, with the reason shown, for example `full (orders changed, left join has no delta rule)`. A model also rebuilds when an upstream `table` model was rebuilt in the same build, when a refresh would read more than half as much data as a rebuild (`too many changes`), and when its last build is older than the sources' version retention (7 days by default). After a build that rebuilt a `table` model of another schema, a model reading it rebuilds once more when you build it alone (`full (the last build's write to <table> is unconfirmed)`), because the two schemas commit separately.

Some models are rebuilt on every build, with the reason shown:

- Models built on Iceberg tables, in-memory tables, or a SQL engine such as DuckDB or Trino (`no change feed on <target>`): skipping needs the change history of [L-Store](../engines/wvlet-engine-lstore.md), the default storage of builds.
- Models reading a file, or a table outside the build's storage, such as a database added with `import database` or a table of another connector. Tables of other schemas are followed like the model's own: each schema is a separate L-Store database under `target/lstore`.
- Models calling a function whose result changes between builds, such as `random()` or `uuid()`, and models using `current_date`, `current_timestamp`, or `now()` anywhere other than in one filter (see [time windows](#time-windows)).

### Time windows

A build reads `current_date`, `current_timestamp`, and `now()` as the time it started, and records that time with the model. In one filter, they define a time window that moves with each build:

```wvlet
model recent_orders with { materialized: 'incremental' } = {
  from orders
  where order_date > current_date - '7 days':duration
}
```

When the window moves, for example on the next day, the build deletes the rows that left the window and inserts the rows that entered it, along with any change to the sources, without rebuilding the model. A build on the same day finds nothing to do (`no data`) when the sources didn't change. The filter can come before an aggregation, so a model can count the orders of the last 7 days by day or by customer; only the groups whose rows entered or left the window change. A model that uses these functions in more than one filter, outside a filter (for example `add current_date as built_on`), or in a filter after an aggregation is rebuilt on every build.

A model whose table was written outside its builds, for example by `append to`, is rebuilt with `full (table changed since its build)`. `wvlet build --full-refresh` rebuilds every selected incremental model anyway. `wvlet build --dry-run` prints each incremental model's action next to its SQL. A failed build commits nothing, so every model keeps its previous data and state, and running `wvlet build` again is always safe.

## Building Models

```bash
# Build every materialized model in dependency order
wvlet build

# Print the build order, generated SQL, and incremental model actions without running anything
wvlet build --dry-run

# Rebuild incremental models even when their sources are unchanged
wvlet build --full-refresh

# Build one model, its downstream models, or its upstream models
wvlet build -s customer_totals
wvlet build -s stg_orders+
wvlet build -s +customer_totals

# Several selectors, comma-separated
wvlet build -s stg_orders,customer_totals
```

| Selector | Selects |
|----------|---------|
| `m` | Model `m` only. The materialized models it reads must already be built |
| `m+` | `m` and every model downstream of it |
| `+m` | `m` and every model upstream of it |
| `+m+` | Both directions |

A model builds only after every selected model it reads. The build order lists models by
dependency level, in definition order within a level. A selector that names no model (for example
`-s ""`) is an error.

Materialized models must not form a dependency cycle. That includes a model that reads itself,
directly or through ephemeral models. `wvlet build` reports such a cycle as a path (for example
`Cyclic model dependency: a -> b -> a`) and builds nothing, even when the selection avoids the
cycle.

`wvlet build` finds its project folder as [Projects](#projects) describes, and takes `-w <folder>`, `-t <engine>`, `-p, --profile`, `--catalog`, `--schema`, `--full-refresh`, and, on the JVM CLI, `--run-store`, as [`wvlet flow`](flow.md#wvlet-flow-cli) does. Builds run on the
in-process [wvlet engine](../engines/wvlet-engine.md) by default. The built tables persist in
[L-Store databases](../engines/wvlet-engine-tables.md#lstore-databases) in the project's
`target/lstore` folder, one per schema: `target/lstore/main` for the default schema, and
`target/lstore/marts` for models with `schema: 'marts'`. Later builds of a selection find their
upstream models there. A build commits the tables it writes together at its end, as one version of
each database it wrote, so a failed build publishes none of them. `--schema dev` builds the default
schema's models into `target/lstore/dev`. A `wvlet` connector of a profile can set its own `lstore`
(one database, whose schemas commit together) or `lstoreSchemas` folder instead, or a `warehouse` folder to
keep Iceberg tables. When the work folder has no `.wv` file directly in it, the folder is
`~/.cache/wvlet/target/lstore`, which all such work folders share: give a project whose files are
only in subfolders an `lstoreSchemas` of its own. `target/` is disposable: `append to` models whose
history can't be rebuilt need explicit storage.

Builds before L-Store became the default kept Iceberg tables in `target/warehouse`. Builds no longer
read them, so the first build after upgrading builds every materialized model again, and a
selection whose upstream models exist only in `target/warehouse` fails until they are built. To keep
using those tables, set `"warehouse": "target/warehouse"` on the profile's `wvlet` connector. The wvlet engine has no views, so its builds inline `view` models (built on the default engine) into the models that read them, as ephemeral models are: the results are the same, but no view is created for other tools to query. To create views, build on DuckDB with `wvlet build -t duckdb` or another connector.

On the JVM CLI, a build runs on the flow executor as a flow named `build`, with one stage per model:

- Models that don't depend on each other build in parallel.
- A failed model is retried as its config says. Models downstream of a failure are skipped, and the
  command exits with a non-zero code.
- Runs are recorded, so `wvlet flow session list` and `wvlet flow session show <run id>` show past
  builds.
- If a selection reads a materialized model that has never been built, the build stops before
  running anything and names the models to build first.

The npm and Native `wvlet` build the same models into the same `target/lstore`, and print the same result, with these differences:

- Models build one at a time, in build order.
- `retries`, `retry_delay`, `backoff`, and `max_retry_delay` apply, but `timeout` is not enforced (a warning says so), so a slow attempt isn't stopped or retried.
- Runs aren't recorded, and `--run-store` is an error.
- A model can't read a model built on another `engine:`; the JVM CLI copies such tables between engines.
- Engines are the wvlet engine, DuckDB, and Trino; Snowflake and other JDBC connectors need the JVM CLI.

The built tables are read by later builds. To query them with `wvlet run` or the REPL, use a profile whose `wvlet` connector sets `lstoreSchemas` to the build's folder; `-t duckdb` builds into an in-memory database that is gone when the command ends, so persist DuckDB builds with a profile that sets a database `path`.

To recover from a failure, fix the model and run `wvlet build` again, or rerun only the failed part
with a selector such as `wvlet build -s failed_model+`.

## Projects and `wvlet.json` {#projects}

A `wvlet.json` file marks the root of a project and sets where its models and flows write. It is JSONC: comments and trailing commas are allowed.

```jsonc
{
  "name": "finance_etl",
  // The default catalog and schema of wvlet build and wvlet flow
  "target": { "catalog": "prod", "schema": "finance" }
}
```

| Key | Description |
|-----|-------------|
| `name` | The project name: a letter or `_`, then letters, digits, and `_`. Optional for local use |
| `target.catalog`, `target.schema` | The catalog and schema that models and flows write into by default, like dbt's target schema. Both are optional |
| `runAs` | The principal a server runs the project's flows as. Unused by the CLI. Recorded with each [deployed revision](#deploy) |

- `wvlet build` and `wvlet flow` find the project from any subfolder: without `-w` (or with `-w .`), they use the nearest folder at or above the current folder that holds a `wvlet.json`, and put `target/` there. `-w <folder>` names the project folder directly.
- `target` is not the engine that `-t, --target` picks. It changes the default catalog and schema of the profile: `--catalog` and `--schema` override it, and a model's own `schema:` config still applies to that model. On the wvlet engine, `"schema": "finance"` builds the default schema's models into `target/lstore/finance`.
- Without a `wvlet.json`, the folder is a project without a name, and the commands work as they did before.
- `wvlet run`, `wvlet compile`, and the REPL don't read `wvlet.json`; they use `-w`, by default the current folder.
- Unknown keys print a warning, so older `wvlet` releases can read manifests that use newer keys. Malformed JSON or an invalid `name` is an `INVALID_ARGUMENT` error that names the file.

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
- It uploads `wvlet.json` and the project's `.wv` and `.sql` files (a module can be a `.sql` file), skipping `spec/`, `target/`, and hidden folders such as `.git`. Data files are not uploaded: read data from catalogs or object stores.
- A revision records the Git commit (`--commit`, else `GITHUB_SHA` or `CI_COMMIT_SHA`, else `git rev-parse HEAD`) and the deployer (`--deployer`, else `GITHUB_ACTOR`, `GITLAB_USER_LOGIN`, or `USER`). The server never reads Git itself. On a server with [users](../usage/remote-server.md#users-and-sign-in), the deployer is the signed-in user; with the static token, it is what the client reports.
- On a server with an [access policy](../usage/remote-server.md#access-control), a new project needs `create` on your org and makes you its owner; later deploys and rollbacks need `deploy` on the project, and changing `runAs` needs `ownership`.
- Revisions are numbered from 1 per project and never change. A deploy makes its revision active unless `--no-activate` is given; `wvlet project rollback <n>` makes revision `n` active. A later deploy gets the next number.
- The server does not compile a revision. Run `wvlet compile` or `wvlet build --dry-run` in CI before deploying.
- The server answers only `localhost` today, so run `wvlet deploy` on the server host or through a tunnel that keeps the `Host: localhost` header.

The server runs a project's flows from its active revision:

- Flows with a `schedule:` run on the server from the moment their revision becomes active. A deploy or `wvlet project rollback` switches the schedules to the new active revision at once. If the active revision doesn't compile, the project's flows are not scheduled until a revision that compiles becomes active.
- `wvlet project run <flow>` starts one run of a flow of the active revision. Pass arguments as a flow call: `wvlet project run "daily(segment = 'a')"`. The command returns once the run has started; follow it in the server's web UI.
- Each run records its project and revision. Resuming a failed run reruns the revision it ran, even after a newer deploy or a rollback.
- Runs write into the `target` catalog and schema of the revision's `wvlet.json`, which win over the server's `--catalog` and `--schema`. Tables of the in-process wvlet engine without their own storage go to an L-Store database of the project under the server's `--projects-dir`, so projects don't share tables by accident.
- Flows run as the server for now; `runAs` is recorded but not applied until the server authenticates users.
- The server doesn't apply `keep_runs:` to project runs yet, and runs of different projects don't satisfy each other's `depends on`.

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
- `tests/<model>.wv`: the `unique`, `not_null`, `accepted_values`, and `relationships` tests of `schema.yml`, and the singular tests of `tests/*.sql`, as queries that return the failing rows followed by `test _.size should be 0`.
- `dbt-import-report.md`: what needs a manual fix, and what changed meaning.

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

The import renders the Jinja that dbt models commonly use: `ref()`, `source()` (as the table's `schema.identifier`), `var()` with the `vars` of `dbt_project.yml`, `config()`, `{% if %}`, `{% for %}`, `{% set %}`, and the macros of the project's `macros/` folder. It removes `{% if is_incremental() %}` blocks, because a Wvlet incremental model applies only the changed rows without a filter (see [Incremental models](#incremental-models)). The `unique_key` of an incremental model becomes the model's key: a declaration with `any primary key` columns that the model `extends`.

:::warning
Anything else, such as `adapter`, `run_query()`, `env_var()`, or macros of packages like `dbt_utils`, is not guessed. The model stays in its file as a commented-out `TODO(dbt)` with the original code, the model definition to write, and the models it reads, and the report lists it. Models that read a TODO model fail to compile until you rewrite it in Wvlet. An AI agent can do the rewrite: `wvlet skill show dbt-migration` prints the guide it follows, with dbt-to-Wvlet mappings for macros and `dbt_utils`.
:::

After fixing the TODOs, build and test the project:

```bash
wvlet build -w jaffle_wv               # view models are inlined; -t duckdb creates them as views
wvlet run -w jaffle_wv -f tests/orders.wv
```

Like any `wvlet run`, the data tests run the models from their sources rather than reading the built tables. The import refuses to write into a folder that isn't empty; `--force` overwrites the files it writes.

## Feature Parity with dbt

| dbt | Wvlet |
|-----|-------|
| Models and `ref()` | `model` definitions referenced by name, type-checked at compile time |
| Materializations: view, table, ephemeral | `with { materialized: ... }` |
| Incremental models | [`materialized: 'incremental'`](#incremental-models), skipped while their sources are unchanged and refreshed with only the changed rows for scan, filter, projection, inner join, aggregation, and `distinct` queries, with no `is_incremental()` filters to write. Outer joins and window functions are rebuilt for now. Keyed upserts with [`append to t on keys`](table-management.md#keyed-append-insert-or-update) |
| `dbt build --select` | `wvlet build -s` |
| Sources | [`table` declarations](types.md#declaring-table-schemas) bound to `catalog.schema`. Freshness checks are planned |
| Seeds | `from 'file.csv'` with [`save to t if not exists`](table-management.md#seeding-a-table-once) |
| Snapshots (SCD2) | Planned |
| Singular data tests | [`test` assertions](test-syntax.md) |
| Generic tests (unique, not_null, relationships) | Column constraints on `table` declarations. Running them as data tests is planned |
| Jinja macros | Type-checked building blocks: reusable query fragments (`def is_adult = where age >= 18`) and scalar functions (`def double(x: int): int = x * 2`), parameterized models, [`for` loops](statements.md#for-loops), interpolated table names (``s`name_${x}` ``), and `import` |
| `adapter.dispatch` | Engine-specific standard library and `trait ... in <dialect>` |
| `var()`, `env_var()` | Flow parameters. Model variables are planned |
| Pre- and post-hooks | `execute` statements in flows. Model hooks are planned |
| Docs and lineage | `---` doc comments. Generated docs and lineage are planned |
| Targets and profiles | [Profiles](../usage/connectors.md) |

Wvlet doesn't add a text-template layer like Jinja. Templates would lose compile-time type
checking, and with it the ability to compile one model to several SQL engines.

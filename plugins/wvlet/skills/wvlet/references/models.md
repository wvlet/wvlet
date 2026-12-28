# Models, definitions, and writes

## Models

A `model` is a named, reusable query. Reference it like a table.

```wvlet run
val orders(id, status, amount) = [[1, 'paid', 120], [2, 'paid', 40], [3, 'open', 300]]

---
Paid orders at or above a threshold.
---
model paid_orders(min_amount: int) = {
  from orders
  where status = 'paid'
  where amount >= min_amount
}

from paid_orders(100)
select id
test _.rows should be [[1]]
```

A model without parameters is written `model m = { ... }` and read with `from m`.

## Materialized models and `wvlet build`

A folder of `.wv` files works like a dbt project. `with { materialized: ... }` marks a model
for `wvlet build`, which builds models in dependency order inferred from references.

```wvlet
model stg_orders with { materialized: 'view' } = {
  from raw.orders
  where status != 'cancelled'
}

model customer_totals with { materialized: 'table', schema: 'marts' } = {
  from stg_orders
  group by customer_id
  agg amount.sum as total
}
```

- `materialized:` is `ephemeral` (default, inlined), `view`, `table`, `incremental`, or `snapshot`. Other
  keys: `schema`, `alias`, `engine`, `test_severity`, `retries: 2`, `timeout: 5m` (a
  duration without quotes; `'5m'` is an error).
- The wvlet engine (the default of `wvlet build`) stores no views: it inlines `view` models into the
  models that read them. `-t duckdb` or another connector creates real views.
- `wvlet build` builds all; `-s m` one model, `-s m+` downstream, `-s +m` upstream;
  `--dry-run` builds nothing and shows what an edit changes from the last build: columns per model
  (`+` added, `-` removed, `~` retyped), what is downstream, incremental actions, and every model and
  test that a missing column breaks. Run it after each edit; `--sql` adds the SQL. A model reads
  `definition changed` or `definition unchanged`, or `same columns` where the last build's definition
  isn't known (DuckDB, Trino, a table written by something else). Add `--rows` to run the queries and
  compare rows by the model's `primary key` (or as whole rows without one).
- An `incremental` model is skipped (`no data`) while its definition and its source tables in
  the build's L-Store databases (one per schema under `target/lstore`) are unchanged. When a
  source changed, a model that only scans, filters, projects, `concat`s, and inner- or left-joins
  applies the changed rows (`incremental (N changes)`), and one ending in `group by ... agg`,
  `distinct`, or window functions with `partition by` (keep those columns in the output) updates
  only the changed groups; others are rebuilt (`full (<reason>)`). `with` subqueries count as if
  written where they are read; a join with an aggregated one rebuilds the model, so make that one an
  incremental model of its own (the reason names it).
  `model m extends k with { materialized: 'incremental' }` applies changes by the `primary key`
  columns of declaration `k`; the build fails on a duplicate or missing key. Models
  on Iceberg,
  in-memory tables, or SQL engines, reading files or an imported database, or calling
  `random()` or `uuid()` are always rebuilt. `current_date` and `now()` read the build's start
  time; in one filter (`where d > current_date - '7 days':duration`) they form a time window, and
  a build deletes the rows leaving it and inserts those entering it (anywhere else they rebuild
  the model). `--full-refresh` rebuilds them all.
- A `snapshot` model keeps the history of its rows (SCD2). It needs a key: `model h extends k with {
  materialized: 'snapshot', updated_at: updated_at } = { from src }`, where `k` declares the `primary
  key` columns. The table gets `valid_from` and `valid_to` (NULL for the current version, so read
  the present with `where valid_to is null`). Without `updated_at`, builds compare columns
  (`compare: [a, b]`, default all). `deleted_rows: 'ignore'` keeps rows that left the source
  current. `--full-refresh` never rebuilds a history. Set lasting storage in the profile (`lstore`
  or `lstoreSchemas`, or `path` of a `duckdb` connector): `target/lstore` is disposable. Works on
  the wvlet engine and DuckDB.
- A build types the source tables and files that models read, so `email.lower` works on them, and a
  misspelled source column fails before anything runs (also with `--dry-run`). Qualify the columns
  of joined models by the model names (`stg_orders.customer_id`) or aliases.
- `wvlet build` runs data tests on the built rows after each model: `primary key`, `unique`, and
  `not null` columns of a declaration the model `extends`, `test` lines that end a model's body,
  and queries with `test` that name a model, in any project file such as `tests/orders.wv`. A
  failure skips the downstream models, fails the build, and publishes no L-Store table.
  `test_severity: 'warn'` in `with { }` only warns; `--skip-tests` skips them.
  Under each failed test, `See the rows: wvlet run ...` is a command that shows all its rows: run it.
- Variables: `"vars": {"min_amount": 10, "start": "2026-01-01"}` in `wvlet.json` declares typed
  defaults. Read them as `var.min_amount` or `var.start.to_date`, and set them for one command with
  `--var min_amount=100` on `build`, `run`, or `compile`. An unknown name is an error.
- After `wvlet build`, `wvlet run "from m"` and the REPL read the built table with no import or
  profile, and say so on stderr: `Read built table m (built 3 min ago)`. A model that isn't built, or
  was edited since, runs from its definition over its built upstreams. `definition unknown` in that
  line means that an edit may have been missed; a build on the wvlet engine records it. `--inline` runs every model
  from its definition. `wvlet compile`, flows, and spec tests always inline.
- A dependency cycle among materialized models is an error.
- `wvlet.json` (JSONC, can be `{}`) marks a project root, whose nested folders (`models/staging/`,
  `models/marts/`) are all read; without it only folders with a source file in each parent, and
  `models/`, are: `{"name": "finance_etl", "target": {"catalog":
  "prod", "schema": "finance"}}` (all keys optional; `runAs` is for servers). Without `-w`,
  `wvlet build` and `wvlet flow` use the nearest folder at or above the current one holding it.
  `target` is the default catalog/schema to write into (not the engine of `-t`); `--catalog` /
  `--schema` override it. `wvlet run` and the REPL find the built tables with it. `wvlet deploy` uploads
  a named project to a wvlet server as a revision; the server runs its `schedule:` flows from the
  active revision, `wvlet project run <flow>` starts one, and a rollback switches them (see cli.md).
- `wvlet model extract <query files or folders> [-o <folder>] [--verify]` proposes shared models
  for work that several queries repeat (same tables grouped by the same keys, or the same inner
  joins), rewriting each query as `from <model> | where <flag> | select ...`; run `--verify`
  before adopting them.
- `wvlet import dbt <dbt project> -o <folder>` converts a dbt project: one `model` per dbt model
  with its materialization, `ref()` and `source()` as names, `is_incremental()` blocks removed,
  and `schema.yml` tests as `test _.size should be 0` queries. Rewrite the `TODO(dbt)` items
  listed in `dbt-import-report.md` as [dbt-migration.md](dbt-migration.md) describes.

`model <name> in <connector>` runs the body on that connector of the profile as one query,
compiled for its dialect; `wvlet build` materializes it there. Inputs from elsewhere (L-Store
tables and files when that connector sets `"acceptLocalRows": true`, another connector's tables when
theirs sets `"shipRows": true`; otherwise an error names the setting) are sent into its query as `VALUES` when
they have at most `shipMaxRows` (1,000) rows and `shipMaxBytes` (256 KB) of SQL. A larger input
is copied into a temporary table on the connector, dropped when the statement ends: always on
DuckDB, and on Trino or Snowflake when the connector's `properties` set
`"stagingSchema": "<catalog>.<schema>"` (a copy holds up to `copyMaxRows`, 1,000,000 rows).
Otherwise the statement fails with an error naming the input, its rows, and `stagingSchema`:

```wvlet
model daily_pv in td = {
  from www_access
  group by day
  agg _.count as pv
}
```

## Functions and query fragments

```wvlet run
def double(x: int): int = x * 2
def is_adult = where age >= 18

val people(name, age) = [['ann', 30], ['bob', 12]]

from people
apply is_adult
add double(age) as twice
select name, twice
test _.rows should be [['ann', 60]]
```

A declared return type casts the body: `def half(n: int): int = n / 2` gives `(n / 2)::int`, rounding the double quotient. A `sql"..."` body is not cast.

A script function runs an executable file on the wvlet engine (CLI, JVM or native): `def score(text: string): double = native 'udf/score.py'` (path relative to the `.wv` file), called as `score(text)`; a row return type `(token: string, pos: int)` makes a table function, used as `apply tokens(text)`. The script reads one JSON object per row on stdin (keys are the parameter names) and writes one line per input line: a JSON value, or for a table function a JSON array of row objects. It runs only with `wvlet run --allow-udf-dir udf ...`; it sees only `PATH` and `LANG` unless `--udf-env NAME` passes a variable. A failing function fails the query with `UDF_ERROR`.

A host application can register functions instead, with no `.wv` declaration: Python `conn.create_function("score", score)` and `conn.create_table_function("tokens", Tokens)` (a class whose `eval` yields rows; `kind="arrow"` for `pyarrow` batches), JVM `engine.registerFunction(...)` with `UserFunction.scalarRows` / `tableRows` or Java's `UserFunction.define`, JDBC `conn.unwrap(WvletConnection.class).registerFunction(...)`, C `wvlet_engine_create_function`. User-defined functions run only on the wvlet engine: compiling a call for DuckDB, Trino, or Snowflake fails, and `wvlet server` runs none. Types are `boolean`, `int`, `long`, `double`, `string`, `date`, `timestamp`.

## Table declarations

A `table` declaration gives a stored table a static schema, so queries type-check without a
database connection. Generate them from a live database with `wvlet catalog import`.

```wvlet
table orders in mydb.sales = {
  order_id: bigint
  customer_id: bigint
  status: string
  amount: double
}

from sales.orders
where status = 'paid'
```

`type point = { x: long, y: long }` declares a structural type; `trait t extends string = { def ... }`
attaches methods to a type; `table b like a` copies a shape.

## Loops

A `for` loop repeats statements once per value. Use it for per-date or per-tenant tables, not
for transforming rows.

```wvlet
for d in ['2026_09_01', '2026_09_02'] {
  from s`events_${d}`
  group by user_id
  agg _.count as cnt
  add d as dt
  append to daily_summary
}

for t in (from tenants where active select tenant_id) {
  from s`orders_${t}`
  agg _.count as orders
  add t as tenant_id
  append to order_counts
}

-- Repeat a step until a pass changes nothing, at most 20 times
for i in range(1, 21) until (from passes where pass = i and changed = 0) {
  run flow merge_pass(pass = i)
}
```

## Imports

`import lib.models` brings models and definitions from another module or folder into scope.

## Tables and writes

Writes have a flow form (ending a query) and a block form (leading with the effect):

```wvlet
save to cleansed_orders {
  from orders
  where amount > 0
}

save to calendar if not exists {   -- seed once
  from date_dimension_source
}

append to metrics on date, metric_name {   -- insert or update by key (MERGE)
  from daily_metrics
}

from users
where active = true
save as view active_users

from users
where last_login < current_date() - '1 year':duration
update status = 'dormant', updated_at = now()
```

Table management:

```wvlet
create table users if not exists   -- columns come from a `table users = {...}` declaration
create or replace table users
drop table users if exists
truncate users
rename table users to customers
reshape users {
  add email: string
  rename name as full_name
  exclude age
  cast user_id as long
}
create schema staging if not exists
drop view active_users if exists
import database 'archive.duckdb' as archive -- attach an external database (DuckDB)
```

`save to t` creates or replaces `t`; `append to t` creates `t` if missing (with the declared
shape when a `table` declaration is in scope).

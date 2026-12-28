# Migrating a dbt project

Rewrite a dbt project as a Wvlet project from its files: `dbt_project.yml`, the `.sql` files, and the
`.yml` files next to them. dbt doesn't have to be installed. Aim for the same rows in every table that
people read and the same data tests, not for a line-by-line translation: Wvlet needs no `ref()`, no
`is_incremental()` blocks, no staging CTEs that only rename a relation, and no macros where a function
or a query fragment does the job. The dbt project stays as it is until the new one is accepted.

Read [models.md](models.md) first: it describes `model`, `with { materialized: ... }`, keys, data tests,
snapshots, and variables, which this guide only names.

## Workflow

1. **Take stock.** List every model, seed, snapshot, source, macro, singular test (`tests/*.sql`), and
   generic test (`data_tests:` or `tests:` in the `.yml` files), and count them: the last step checks
   the counts. For each model, resolve its materialization, schema, alias, and `unique_key` (see
   [Read the configs](#read-the-configs)). Look also for what the rows don't show
   (see [What gets lost silently](#what-gets-lost-silently)).
2. **Start the project** in a new folder with a `wvlet.json`: `{"name": "shop", "vars": {...}}`, with the
   dbt `vars` that queries read. Use dbt's folders: `models/staging`, `models/marts`, `snapshots`,
   `seeds`, `tests`, and put the keys and functions that several models share into a file such as `models/definitions.wv`.
   A `wvlet.json` makes Wvlet read all of them at any depth. `wvlet init <folder>`
   creates a small project that builds, to look at in a folder of its own.
3. **Connect the sources.** `source('s', 't')` is the table `<schema>.<identifier>`, where the schema
   defaults to the source's name and the identifier to the table's name. Check that
   `wvlet run -w <folder> "from <schema>.<table> limit 3"` reads it, with the profile that the build will use.
   `wvlet run -w <folder> "describe from <schema>.<table>"` shows the column types. When a source names a table that a
   seed or a model of the project builds, read that model by its name, so that the build runs it first.
4. **Port in dependency order**: seeds, staging models, marts, and snapshots where something reads
   them. Write one dbt model as one Wvlet model with the same name, since readers and tests use the name.
   After each layer, run `wvlet build --dry-run -w <folder>`: it checks columns and types without
   building. Fix an error before you port the layer downstream.
5. **Port the tests** (see [Tests](#tests)).
6. **Build**: `wvlet build -w <folder>`. It runs the data tests too, and a failed one fails the build.
7. **Compare the rows** (see [Compare with dbt](#compare-with-dbt)), and build a second time after the
   sources changed when the project has incremental models or snapshots.
8. **Report** to the user: the counts of step 1 next to those of the new project (`wvlet build` counts a
   `primary key` as two tests, unique and not null, and leaves inlined views out of the models built), each model that
   differs from dbt and why, and everything that was left out.

## Read the configs

A model's config comes from these places. The first one that sets a key wins:

1. `config(...)` in the model's file.
2. `config:` of the model in a `.yml` file.
3. `dbt_project.yml`, under `models: <project>: <folder>: ...`, where the deepest folder wins. Keys may be
   written with or without `+`.
4. dbt's default. **A model without `materialized` is a `view`**, while a Wvlet model without it is
   `ephemeral`, which creates nothing: write `view` out.

- `schema: x` in dbt builds into `<target schema>_x`, unless the project has its own
  `generate_schema_name` macro. In Wvlet, `schema: 'x'` is used as it is.
- Seeds, snapshots, and tests have such settings too: `data_tests:` in `dbt_project.yml` with `+severity: warn`
  applies to every test under it.
- `enabled: false` leaves out a model, seed, snapshot, or test. Don't port it, and say so in the report.
- `materialized_view` and adapter-specific materializations become `table` or `incremental`.
- The wvlet engine stores no views and inlines them into the models that read them. If people query a
  dbt view directly from another tool, make it a `table`, or build with `-t duckdb` or another connector.

## Port a model

- For SQL without Jinja, `wvlet to_wvlet "<sql>"` gives a first version. It refuses `a || b`: write that
  part by hand (see [Mappings](#mappings)). For SQL with Jinja, take
  dbt's own rendering from `target/compiled/<project>/models/...` if the folder exists, and
  replace the full table names in it by model names. The compiled SQL of an incremental model may hold the
  `is_incremental()` filter: remove it. Without compiled SQL, read the Jinja and write the query it stands for.
- Then simplify. A CTE that only selects from a `ref()` disappears. Others can stay as
  `with x as { ... }`, or become a model that several models share. In an `incremental` model, a CTE that aggregates and that a
  join or another CTE reads must become an `incremental` model of its own, or the model is rebuilt in full:
  `wvlet build` shows the reason as `full (<reason>)`. Name such a model after what a row is, such as `visits_per_page`,
  and list it in the report, since dbt has no table of that name.
- Keep the materialization that dbt has. When the rows equal dbt's, a `table` model over large, slowly changing
  sources can become `incremental`: the query stays the same.
- List the output columns of a join with `select`: both sides' columns are there otherwise, and dbt's
  model has a fixed list.
- **Incremental models:** drop the whole `{% if is_incremental() %}` block, and the hooks that
  delete rows missing from the source. The query for a full refresh is the whole model: Wvlet finds
  the changed rows itself, deleted ones included. A `unique_key` becomes a declaration with `primary key` columns that
  the model `extends` (see [Examples](#examples)). An aggregation needs none, because its group keys are the key.
  An incremental model is rebuilt whenever a `table` model that it reads was rebuilt, which is on every build. Where that
  costs too much, make the models upstream of it `incremental` too, or views. It gains nothing when they start from
  files, such as seeds, since a model that reads a file is always rebuilt.
  If dbt's filter leaves out late or deleted rows, dbt's table differs from its own full refresh:
  compare with a `dbt build --full-refresh`, and tell the user which rows the filter missed.
- **Append-only history:** when the filter is there because the source keeps only recent rows, a
  Wvlet incremental model would delete the old ones too. Write a query that ends with `append to <table>`
  instead, and tell the user. A build doesn't run it: run its file with `wvlet run -f` before the build. It needs lasting
  storage in the profile, since a table that a query writes with the default storage is gone when the command ends, and a copy
  of the rows that dbt's table has now.
- **Variables:** `var('x')` becomes `var.x`, with its default in `vars` of `wvlet.json`. A default given
  only in the call, `var('x', 10)`, goes there too. `vars` holds strings, numbers, and booleans: write a list out where
  it is used, or as a `def` that tests it: `def is_european(c: string): boolean = c in ('DE', 'FR')`.
- **Division:** `/` on two integers gives a fraction in Wvlet and DuckDB, but drops it in Postgres,
  Redshift, Trino, and SQL Server. If the dbt project runs there, write `trunc(a / b)::long`.

## Sources, seeds, and snapshots

- **Seeds:** copy the CSV files to `seeds/` and write one model for each in `seeds/<name>.wv`: `from 'seeds/tax_rates.csv'` in a
  `table` model named after the seed. The path is relative to the project folder. Column types are inferred from the
  rows, as integers, doubles, booleans, and strings. **Dates and times stay strings**, while dbt makes them dates
  and timestamps, so cast them in the seed model: `add valid_on::date as valid_on`. Do the same for the seed's `column_types`
  (`rate::decimal[5,4] as rate`). A code such as `007` is read as the number 7, as in dbt. When `column_types` makes it a text, a cast comes too late: write the seed as values,
  `from [['US', '007'], ['JP', '123']] as t(code: string, zip: string)`, or convert the file to Parquet.
- **Snapshots:** a `snapshot` model `extends` a declaration with the `unique_key` as `primary key`:

  | dbt | Wvlet |
  |-----|-------|
  | `strategy='timestamp'`, `updated_at='c'` | `updated_at: c` |
  | `strategy='check'`, `check_cols=['a', 'b']` | `compare: [a, b]` |
  | `check_cols='all'` | nothing: all columns are compared by default |
  | `hard_deletes='invalidate'` or `invalidate_hard_deletes=True` | nothing: the default |
  | `hard_deletes='ignore'`, or neither key | `deleted_rows: 'ignore'` |
  | `dbt_valid_from`, `dbt_valid_to` | `valid_from`, `valid_to` |
  | `dbt_scd_id`, `dbt_updated_at` | not there: use the key and `valid_from` |

- **A snapshot's history starts empty.** It exists nowhere but in dbt's table. To continue it, copy the table
  before the first build, into the schema that the build writes to, with the model's columns:
  `from <dbt schema>.<snapshot>`, `rename dbt_valid_from as valid_from, dbt_valid_to as valid_to`,
  `exclude dbt_scd_id, dbt_updated_at`, `save to <model name>`, one line each. Give the build lasting
  storage first (see [models.md](models.md)): `target/lstore` is disposable.

## Tests

| dbt | Wvlet |
|-----|-------|
| `unique` and `not_null` on the column that identifies a row | `primary key` in a declaration that the model `extends` (see [Examples](#examples)) |
| `unique` and `not_null` on another column | `unique not null` in the declaration, such as `email: string unique not null` |
| `unique` alone, `not_null` alone | `unique`, `not null` in the declaration |
| `accepted_values` | `from m`, `where c is not null and c not in ('a', 'b')`, `test _.size should be 0` |
| `relationships` | `from m as child`, `left join p as parent on child.c = parent.k`, `where child.c is not null and parent.k is null`, `select child.c`, `test _.size should be 0` |
| A singular test, `tests/x.sql` | its query, then `test _.size should be 0` |
| A test macro, `dbt_utils` or `dbt_expectations` test | a query for the failing rows, then `test _.size should be 0` |
| `where:` of a test | a `where` line in the query |
| `severity: warn` | the query with its `test` line as the body of a model of its own: `model x with { test_severity: 'warn' } = { ... }` |
| A test on a source | the query as the body of a model of its own, `model x = { ... }`: a query that names no model isn't run by a build |

- **All `primary key` columns of a model form one key**, also those of several declarations: only the combination is
  tested for duplicates. Never mark two columns that are each unique as `primary key`.
- The declared type must fit the column's: `decimal[38,2]` for the `sum` of a `decimal[16,2]`, or `any` when the type
  doesn't matter. On a `TYPE_ERROR`, cast the column in the model's `select`.
- One declaration can carry the constraints of several columns, and a model can extend several:
  `model m extends page_key, page_owner`. Models with the same key share a declaration.
- Put the queries into `tests/<model>.wv`, one after the other with an empty line between them.
- dbt's `accepted_values` and `relationships` skip NULL, as the queries above do.
- A `unique_key` that became a `primary key` is tested too, so the new project can have more tests than dbt's.
- When a test fails, a build on the wvlet engine publishes no table: readers keep the last good rows, while dbt has already replaced
  the tested table.
- A test that fails in Wvlet and passes in dbt is a finding, not a reason to weaken the test.

## What gets lost silently

A build passes without these, so look for them in step 1 and name each one in the report:

- `pre_hook`, `post_hook`, `on-run-start`, `on-run-end`: grants, index creation, deletes, audit rows. Wvlet has no model hooks.
- `tags`, `meta`, `grants`, `persist_docs`, `partition_by`, `cluster_by`, and other adapter settings.
- `freshness:` of sources (see [Mappings](#mappings)), `exposures`, `metrics`, `analyses`, and model `contract`s.
- `error_if`, `warn_if`, `limit`, `fail_calc`, and `store_failures` of tests. A threshold can be the test itself:
  `test _.size <= 10`.
- `packages.yml`: the models of a package are built with the project too.
- `description:` texts. Put those worth keeping into a doc comment between `---` lines above the model.
- `a || b` returns NULL when a side is NULL, and Wvlet's `a + b` doesn't (see [Mappings](#mappings)).
- Who runs the project: schedules, CI jobs, and `--select tag:...` commands are outside its files. Ask.

## Compare with dbt

Compare every table that people read, on the same source data:

- With dbt's tables within reach, compare each model with its table. Both queries must return no rows:
  `from <dbt schema>.m except all { from m }`, and the same the other way round.
- Without them, export dbt's tables to Parquet files, or run dbt's compiled SQL on the engine that dbt uses, and compare in the
  same way, or as sorted CSV rows of `wvlet run --format csv "from m"`, where NULL is an empty field. With `-t duckdb`,
  ``from sql"""<sql>"""`` passes SQL to DuckDB as it is, `||` included.
- Compare the column names, their order, and their types too: `wvlet run "describe from m"`. A date that is
  still a string looks the same in CSV output.
- A column whose type you change after the first build moves to the end of its table. Build into an empty folder or schema for the
  comparison.
- To see a second build, let the sources change, or change them in a copy of the project folder. A project only reads
  source tables in `target/lstore/<schema>`, so change them from another folder:
  `import database '<copy>/target/lstore/raw' as src`, then `append to src.main.orders on id { ... }` (inserts and updates by
  key) and `from src.main.orders where id = 3 delete`.
- When neither is possible, say so in the report. Check by hand: row counts against the sources, the sums of the
  amounts on both sides of a join, and rows that have a NULL or no match.
- Differences to expect: the time in `valid_to` of a deleted row (the build's, in UTC), the digits of a `double`, and the order of rows without `order by`.
  Types can differ in width: the `sum` of integers is a `long`, and a `HUGEINT` in DuckDB.

## Mappings

| dbt | Wvlet |
|-----|-------|
| A macro returning an expression | `def f(x: <type>): <type> = ...`, called as `f(col)` |
| A macro returning a `where` or other operators | `def frag = where ...`, used with `apply frag` |
| A macro returning a whole query | a `model` with parameters: `model m(p: int) = { ... }`, read as `from m(1)` |
| `dbt_utils.generate_surrogate_key([a, b])` | `md5(concat_ws('-', coalesce(a.to_string, '_dbt_utils_surrogate_key_null_'), ...))` |
| `a \|\| ' ' \|\| b` | `a + ' ' + b`, which counts NULL as an empty string; where a side can be NULL and dbt returns NULL, `if a is null or b is null then null else a + ' ' + b` |
| `interval '{{ var("n") }} minutes'` | `var.n * '1 minute':duration` |
| `sum(case when c then x else 0 end)` | `sum(if c then x else 0)`, or `count_if(c)` for a count |
| `freshness:` with `loaded_at_field: c` on a source | a file such as `freshness/orders.wv`: `from raw.orders`, `agg c.max as last_loaded_at`, `select last_loaded_at > now() - '6 hours':duration as is_fresh`, `test _.rows should be [[true]]`, one line each. Run it with `wvlet run -f` before `wvlet build` |
| `dbt_utils.star(from=x, except=[...])` | `from x` then `exclude c1, c2` |
| `dbt_utils.union_relations([a, b])` | `from a` then `concat { from b }` (columns must line up; add missing ones with `add null as c`) |
| `dbt_utils.pivot(...)` | `pivot on col in (...)` then `group by` / `agg` |
| `adapter.get_columns_in_relation(...)` loops | write the columns out, or use `select *`, `exclude`, `rename`; the compiler knows every model's columns |
| `run_query(...)` to fetch values for SQL | a subquery or join in the model itself; for a fixed list, a `val` |
| `env_var('X')`, `target.name` | a model parameter or a `val`; connection settings go in profiles |
| `{{ this }}` outside `is_incremental()` | the model's own name is not readable from itself; restructure as a separate model |
| Pre- and post-hooks | nothing for one that deletes rows missing from the source: an incremental model removes them by itself. Run the SQL of others before or after `wvlet build` |
| Snapshots with `hard_deletes='new_record'`, `dbt_valid_to_current`, renamed meta columns, or a custom strategy | write the `snapshot` model by hand: the current version has `valid_to` NULL, and a deleted row ends its last version. Rewrite readers of `dbt_is_deleted` and `dbt_scd_id` with the key, `valid_from`, and `valid_to` |
| Python models | not supported; keep them outside Wvlet and read their output table |

## Examples

A key and a `not_null` test become declarations, `type <name> = { ... }`, that models extend. This `fct_shipments` is
incremental in dbt with `unique_key='shipment_id'`, and has a test `not_null` on `weight`:

```wvlet
type shipment_key = {
  shipment_id: int primary key
}

type shipment_weight = {
  weight: decimal[10,3] not null
}

model fct_shipments extends shipment_key, shipment_weight with { materialized: 'incremental' } = {
  from stg_shipments
  where not is_test
  select shipment_id, warehouse_id, weight
}
```

A dbt macro `{% macro grams_to_kg(c) %}({{ c }} / 1000)::decimal(10, 3){% endmacro %}` and a
reusable filter become `def`s:

```wvlet run
def grams_to_kg(c: long): decimal[10,3] = c / 1000
def in_transit = where status = 'in_transit'

val shipments(id, status, weight_g) = [[1, 'in_transit', 1250], [2, 'delivered', 300]]

from shipments
apply in_transit
add grams_to_kg(weight_g) as weight
select id, weight
test _.rows should be [[1, 1.25]]
```

`generate_surrogate_key` and `star(except=...)`:

```wvlet run
val orders(id, customer_id, status) = [[1, 'c1', 'paid'], [2, null, 'open']]

from orders
add md5(concat_ws('-', coalesce(id.to_string, '_dbt_utils_surrogate_key_null_'), coalesce(customer_id, '_dbt_utils_surrogate_key_null_'))) as order_key
exclude status
test _.columns should be ['id', 'customer_id', 'order_key']
```

`union_relations` over two relations whose columns differ:

```wvlet run
val web_orders(id, amount) = [[1, 10]]
val store_orders(id, amount, store_id) = [[2, 20, 's1']]

from web_orders
add null as store_id
concat { from store_orders }
test _.size should be 2
```

## Rules

- Keep the names of models and their columns: dashboards, other models, and tests use them.
- Don't write an `is_incremental()` filter in another form, such as a `where` on the maximum of the
  model's own table. The query for a full refresh is the whole model.
- Don't leave a model half-ported: a reference to a model that isn't there fails the compile of the
  whole folder. Keep a model you can't port out of the folder, with its readers, and report it.
- Don't change a query to make a comparison or a test pass before you know why the rows differ.

# Migrating a dbt project

`wvlet import dbt <dbt project> -o <folder>` does the mechanical part: one `model` per dbt model,
seeds as `table` models with inlined values, `schema.yml` tests as `test` queries, and `ref()`,
`source()`, `var()`, `config()`, `{% if %}`, `{% for %}`, `{% set %}`, and the project's own macros
rendered. A dbt `unique_key` of an incremental model becomes a `type <model>_key` with `any primary
key` columns that the model `extends`.

A dbt snapshot becomes a `snapshot` model in `snapshots/`: `strategy='timestamp'` is `updated_at: c`,
`check_cols` is `compare: [a, b]` (left out for `'all'`), and dbt's default for deleted rows is
`deleted_rows: 'ignore'`. Models that read it use `valid_from` and `valid_to`. Its history starts empty:
to continue dbt's, copy the old table before the first build (rename `dbt_valid_from` and
`dbt_valid_to`, exclude the other `dbt_` columns, `save to` the model's name).

Anything it can't render without guessing stays in the file as a `TODO(dbt)`, and
`dbt-import-report.md` lists it. Finishing the migration means rewriting each TODO in Wvlet.

## Workflow

1. Read `dbt-import-report.md`. Its TODO list names each file and the reason, and its Notes list
   conversions that changed meaning and everything left out:
   configs such as hooks and tags, descriptions, source freshness, exposures, and packages. Tell the
   user which of these the project relied on.
2. For each TODO file, read its header:
   - `-- Rewrite as: model <name> with { ... } = { ... }` is the definition to write, with the
     materialization already resolved from `config()`, `schema.yml`, and `dbt_project.yml`.
   - `-- Reads:` names the Wvlet models, seeds, and tables the dbt code references.
   - The commented-out dbt code below is the logic to port.
3. Write the model under the header, using the mappings below. Keep the header comment; delete the
   commented-out dbt code once the model works.
4. Check the folder compiles: `wvlet compile -w <folder> -f models/<name>.wv`. Models that read a
   TODO model fail to compile until it is rewritten, so start with TODOs that nothing else blocks.
5. Write the TODO tests of `tests/<name>.wv` for the model, as the converted tests of the project
   are written: a query that returns the failing rows, then `test _.size should be 0`. A test with
   `severity: warn`, or of a source table, is the body of a model of its own
   (`model x with { test_severity: 'warn' } = { ... }`), which `wvlet build` tests in step 7.
6. Compare rows with dbt when the warehouse is reachable: run the dbt model's compiled SQL
   (`target/compiled/...`) and `wvlet run --inline -w <folder> "from <name>"` on the same data. Sort both
   before comparing.
7. Build: `wvlet build -w <folder>`. The wvlet engine stores no views, so it inlines `view` models
   into the models that read them; build with `-t duckdb` to create real views. The build also runs
   `tests/` on the built rows and fails when a test does.

## Mappings

| dbt | Wvlet |
|-----|-------|
| A macro returning an expression | `def f(x: <type>): <type> = ...`, called as `f(col)` |
| A macro returning a `where` or other operators | `def frag = where ...`, used with `apply frag` |
| A macro returning a whole query | a `model` with parameters: `model m(p: int) = { ... }`, read as `from m(1)` |
| `dbt_utils.generate_surrogate_key([a, b])` | `md5(concat_ws('-', coalesce(a.to_string, '_dbt_utils_surrogate_key_null_'), ...))` |
| `a \|\| b` | `a + b`, which counts NULL as an empty string; where a side can be NULL and dbt returns NULL, `if a is null or b is null then null else a + b` |
| `freshness:` with `loaded_at_field: c` on a source | a file such as `freshness/orders.wv`: `from raw.orders`, `agg c.max as last_loaded_at`, `select last_loaded_at > now() - '6 hours':duration as is_fresh`, `test _.rows should be [[true]]`, one line each. Run it with `wvlet run -f` before `wvlet build` |
| CTEs in an `incremental` model | a model of its own for each CTE: a model with a `with` clause is rebuilt in full for now |
| A `post_hook` that deletes rows missing from the source | nothing: an incremental model removes them by itself |
| `dbt_utils.star(from=x, except=[...])` | `from x` then `exclude c1, c2` |
| `dbt_utils.union_relations([a, b])` | `from a` then `concat { from b }` (columns must line up; add missing ones with `add null as c`) |
| `dbt_utils.pivot(...)` | `pivot on col in (...)` then `group by` / `agg` |
| `adapter.get_columns_in_relation(...)` loops | write the columns out, or use `select *`, `exclude`, `rename`; the compiler knows every model's columns |
| `run_query(...)` to fetch values for SQL | a subquery or join in the model itself; for a fixed list, a `val` |
| `var('x')` in a TODO model | `var.x`, with its default in `vars` of `wvlet.json`; a list of values has no variable, so write it out |
| `env_var('X')`, `target.name` | a model parameter or a `val`; connection settings go in profiles |
| `{{ this }}` outside `is_incremental()` | the model's own name is not readable from itself; restructure as a separate model |
| Pre- and post-hooks | not converted; run the hook SQL before or after `wvlet build` (model hooks are planned) |
| Snapshots with `hard_deletes='new_record'`, `dbt_valid_to_current`, renamed meta columns, or a custom strategy | write the `snapshot` model by hand: the current version has `valid_to` NULL, and a deleted row ends its last version. Rewrite readers of `dbt_is_deleted` and `dbt_scd_id` with the key, `valid_from`, and `valid_to` |
| Python models | not supported; keep them outside Wvlet and read their output table |

## Examples

A dbt macro `{% macro cents_to_dollars(c) %}({{ c }} / 100)::decimal(16, 2){% endmacro %}` and a
reusable filter become `def`s:

```wvlet run
def cents_to_dollars(c: long): double = c / 100.0
def completed = where status = 'completed'

val payments(id, status, amount_cents) = [[1, 'completed', 1250], [2, 'pending', 300]]

from payments
apply completed
add cents_to_dollars(amount_cents) as amount
select id, amount
test _.rows should be [[1, 12.5]]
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

- Never leave a model half-converted: a file either holds a Wvlet model or its TODO with the
  original code, so the rest of the folder still compiles.
- Don't reintroduce `is_incremental()` filters. A Wvlet incremental model applies only the changed
  rows by itself, so the full-refresh query is the whole model.
- Keep model names: other models and tests reference them by name.

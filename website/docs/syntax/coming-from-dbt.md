---
description: "Coming from dbt: rewrite a dbt project in Wvlet with an AI agent, find the Wvlet counterpart of each dbt feature, and keep the history of your snapshots."
sidebar_label: Coming from dbt
title: Coming from dbt
---

# Coming from dbt

This page is for people who know dbt. It maps each dbt feature to Wvlet, and shows how to move a project. To learn builds from the start, read [Model Pipelines](model-pipelines.md).

A Wvlet project has the same shape as a dbt project: a folder of models, built in dependency order by one command. The models are written in Wvlet's flow syntax instead of SQL with Jinja, and the compiler [checks columns and types](model-pipelines.md#source-columns) before a build runs.

## Feature parity with dbt

| dbt | Wvlet |
|-----|-------|
| `dbt init` | [`wvlet init`](model-pipelines.md#start-a-project), whose project builds with no profile |
| Models and `ref()` | `model` definitions referenced by name, type-checked at compile time |
| Materializations: view, table, ephemeral | `with { materialized: ... }` |
| Incremental models | [`materialized: 'incremental'`](model-pipelines.md#incremental-models), skipped while their sources are unchanged and refreshed with only the changed rows for scan, filter, projection, inner and left join, aggregation, `distinct`, and partitioned window queries, with no `is_incremental()` filters to write. Rows deleted from a source leave the model too, which dbt needs a hook or `--full-refresh` for. Right and full joins, and joins with an aggregated CTE, are rebuilt for now: make such a CTE a model of its own to refresh them incrementally. Keyed upserts with [`append to t on keys`](table-management.md#keyed-append-insert-or-update) |
| `dbt build --select` | `wvlet build -s` |
| `dbt ls --select state:modified+` with a saved manifest | [`wvlet build --dry-run`](model-pipelines.md#preview) compares with the built tables, column changes included, and `--rows` compares rows. On DuckDB and Trino, an edit that keeps the columns shows only with `--rows` |
| Sources | [`table` declarations](types.md#declaring-table-schemas) bound to `catalog.schema`. [Check freshness](model-pipelines.md#source-freshness) with a test over the newest load time, in place of `freshness:` and `loaded_at_field` |
| Seeds | `from 'file.csv'` with [`save to t if not exists`](table-management.md#seeding-a-table-once) |
| Snapshots (SCD2) | [`materialized: 'snapshot'`](model-pipelines.md#snapshots) on a model with a key: `updated_at:` is the timestamp strategy, `compare:` the check strategy, and `deleted_rows:` is `hard_deletes`, with `invalidate` as the default. On the wvlet engine and DuckDB |
| Singular data tests | [`test` queries](model-pipelines.md#data-tests) on the built rows, run by `wvlet build` |
| Generic tests (unique, not_null, relationships, accepted_values) | [`primary key`, `unique`, and `not null`](model-pipelines.md#data-tests) on a declaration that the model extends. Relationships and accepted values are [`test` queries](model-pipelines.md#data-tests) |
| Test `severity` | [`test_severity: 'warn'`](model-pipelines.md#data-tests) on a model, or on a small model that holds a single test |
| Jinja macros | Type-checked building blocks: reusable query fragments (`def is_adult = where age >= 18`) and scalar functions (`def double(x: int): int = x * 2`), parameterized models, [`for` loops](statements.md#for-loops), interpolated table names (``s`name_${x}` ``), and `import` |
| `adapter.dispatch` | Engine-specific standard library and `trait ... in <dialect>` |
| `var()` and `--vars` | [`var.<name>`](model-pipelines.md#variables) with typed defaults in `wvlet.json`, and `--var name=value` |
| `env_var()` | [`--var name="$NAME"`](model-pipelines.md#variables) on the command line, and `${NAME}` in [profiles](../usage/connectors.md) |
| Pre- and post-hooks | `execute` statements in flows. Model hooks are planned |
| Docs and lineage | `---` doc comments. Generated docs and lineage are planned |
| Targets and profiles | [Profiles](../usage/connectors.md) |

## Migrate a project {#migrating-from-dbt}

An AI agent can rewrite a dbt project as a Wvlet project. It needs only the project's files, and dbt doesn't need to be installed. The [skill](../usage/cli-reference.md#wvlet-skill) that comes with `wvlet` has a guide for it: install the skill, and ask your agent to migrate the project.

```bash
wvlet skill install --agent claude   # or codex, pi
```

The guide covers the order of work, dbt's configs, macros, `dbt_utils`, and tests, and how to compare the rows with dbt's tables. `wvlet skill show dbt-migration` prints it, so you can also follow it yourself. Expect these differences from the dbt project:

- **References are names.** `ref('orders')` is `orders`, and `source('raw', 'orders')` is the table `raw.orders`.
- **Incremental models have no filter.** The `{% if is_incremental() %}` block goes away, because a Wvlet [incremental model](model-pipelines.md#incremental-models) finds the changed rows itself. A `unique_key` becomes the `primary key` of a declaration that the model `extends`.
- **`unique` and `not_null` tests become [constraints](model-pipelines.md#data-tests)** on the model's declaration, and other tests become `test` queries.
- **Macros become functions, query fragments, or models with parameters.** Wvlet has no text-template layer like Jinja. Templates would lose compile-time type checking, and with it the ability to compile one model to several SQL engines.
- **Hooks, tags, grants, and exposures have no counterpart.** Ask the agent for a list of what it left out.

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
type order_key = {
  order_id: int primary key
}

model completed_order_totals extends order_key with { materialized: 'incremental' } = {
  from orders
  where status in ('completed', 'shipped')
  select order_id, customer_id, order_date, amount
}
```

## Keep the history of dbt snapshots {#dbt-snapshot-history}

A migrated snapshot starts with an empty history. To continue the one that dbt recorded, copy its table before the first build, with the names of Wvlet's validity columns:

```wvlet
from dbt_history.customers_snapshot
rename dbt_valid_from as valid_from, dbt_valid_to as valid_to
exclude dbt_scd_id, dbt_updated_at
save to customers_snapshot
```

Save it under the model's name, with its `schema` when it has one. The copy must have the columns and types of the model's query, and `timestamp` columns without a time zone, in UTC, for the validity. Otherwise the build says what differs and changes nothing. Run the copy and the build with the same profile, whose connector stores its tables (`lstore`, `lstoreSchemas`, or `warehouse` on the Wvlet engine, or a `path` on DuckDB): without one, the copy is gone when the command ends, and the build starts an empty history.

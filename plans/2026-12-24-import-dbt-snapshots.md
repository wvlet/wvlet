# Import dbt snapshots

## Goals

- `wvlet import dbt` converts dbt snapshots, in SQL blocks and YAML files, to `snapshot` models for both strategies, and the models that read them.
- A config without one clear translation stays a TODO.

## Background

[Snapshot models](2026-12-24-snapshot-models.md) keep a history with `valid_from` and `valid_to`. The importer wrote every dbt snapshot as a TODO.

## Design

| dbt | Wvlet |
| --- | --- |
| `unique_key` | a `type <name>_key` with `any primary key` columns that the model `extends` |
| `strategy: timestamp`, `updated_at` | `updated_at: c` |
| `strategy: check`, `check_cols` | `compare: [a, b]`, left out for `all` |
| `hard_deletes: ignore` (default), `invalidate`, or `invalidate_hard_deletes: true` | `deleted_rows: 'ignore'`, or the default |
| `target_schema`, `schema`, `alias` | `schema`, `alias` |
| `new_record`, `dbt_valid_to_current`, `snapshot_meta_column_names`, custom strategies, Jinja in a YAML config | TODO |

Models and tests that read a snapshot, directly or through other models, get the new names of the validity columns. The other `dbt_` columns have no counterpart, so their readers are TODOs. A reader that selects `*` and also names a column `valid_from` or `valid_to` is a TODO too, since the star now gives a column of that name.

## Alternatives

- Adding `dbt_valid_from` as an alias to each converted snapshot: readers would work unchanged, but the names stay forever.
- Renaming in every model of the project: a source can be another project's snapshot, which keeps dbt's names.

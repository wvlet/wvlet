# Snapshot models

## Goals

- `materialized: 'snapshot'` keeps the history of a source whose rows change, on the wvlet engine and DuckDB, with the results of a dbt snapshot.
- A failed or repeated build adds nothing, and nothing in `wvlet build` drops a history.

Not in scope: Trino and Snowflake (a clear error), adding new source columns to a history, and `wvlet import dbt` (a second PR).

## Background

dbt snapshots record inserted, changed, and deleted rows as versions with a start and an end time. Wvlet has keyed appends, `MERGE` on DuckDB, and models with a primary key from `extends`, which are enough to write one.

## Design

```wvlet
model customer_history extends customer_key with {
  materialized: 'snapshot',
  updated_at: updated_at
} = {
  from raw_customers
}
```

- The table has the query's columns, `valid_from`, and `valid_to` (NULL for the current version).
- `updated_at: c` finds changes by time. Without it, columns are compared: all outside the key, or those in `compare:`.
- `deleted_rows: 'close'` (default) ends rows that left the source; `'ignore'` keeps them current.
- One statement joins the source with the latest version of each key and gives the versions to end and to start. It is applied by (key, `valid_from`), so no state is needed beyond the rows.
- Bad keys, NULL times, and changed columns or types fail the build before it writes.
- A build warns when the history goes to `target/lstore` or an in-memory DuckDB. For lasting DuckDB tables, a `duckdb` connector takes a database `path`.

## Alternatives

- dbt's column names (`dbt_valid_from`, `dbt_scd_id`): not readable for Wvlet users, and the id adds nothing to (key, `valid_from`).
- Ignoring deleted rows by default, as dbt does: a deleted row then looks current forever, without a warning.
- State in table properties: a stored format to keep, for something the rows already tell.

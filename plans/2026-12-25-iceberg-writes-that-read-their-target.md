# Iceberg writes that read their own table

## Goals

- `from t save to t` in an Iceberg warehouse or a hosted catalog never drops rows that another writer committed while its query ran: it keeps them, or fails with `COMMIT_CONFLICT`.
- The same holds when workers write the files, and for keyed appends and merges whose query reads the target.

## Background

- L-Store got this in #3809: `TableWriter` passes the table versions that a query read (`TableRead`) to the warehouse. `IcebergWarehouse` ignores them, and hosted catalogs don't get them.
- uni 2026.12.14 can't assert the snapshot that a write was made from. Its REST commit asserts only the snapshot that its own writer loaded, and a lost race is rebased on the newer snapshot, for local tables too.
- A replace that names its files (`withReplacedFiles`) removes only those, also after a rebase, and fails when one of them is gone.

## Design

Lane: Express, a fix with a clear diagnosis that is pre-approved under the auto-goal run.

- A read of an Iceberg table records the table's uuid, schema, and snapshot from its newest metadata file. A read of a hosted table records its metadata file.
- Before the commit of a write whose query read the target, the table must still be in that state. Otherwise the write fails with `COMMIT_CONFLICT`.
- Such a replace names the files that were read when the table keeps its columns, so an append that lands after the check stays in the table.
- A replace that doesn't read its target still replaces whatever is there, as before.
- Left open: a replace that also changes the columns can lose an append that lands between the check and the commit. Closing that needs an option in uni.

## Alternatives and Why Not?

- An expected snapshot id in uni's writer: closes every case, but needs a uni PR and release, which the user hasn't decided.
- Always failing a replace that reads its target and changes its columns: breaks a common statement for a window of milliseconds.

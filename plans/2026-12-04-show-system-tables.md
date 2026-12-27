# Show an L-Store database's system relations

## Goals

- `show tables in prod.system` returns nothing today, so users can't find the catalog relations (`system.tables`, `system.commits`, …) without reading the docs.
- Make `show` list them, and make `show schemas` show that a `system` schema exists.

## Background

- The `system.*` relations are built only when a query reads them (`WvletEngineSession.onDemand`), at the statement's pinned version, so they are never registered in the engine catalog.
- `show tables` lists registered catalog tables only, so it finds nothing under `system`.
- `system.catalogs` and `system.branches` belong to the session, not to one database: `prod.system.catalogs` doesn't resolve.

## Design

- Lane: Express. A fix with a clear diagnosis, a small non-UI change in `show` output, and no always-gate area.
- `show tables in <alias>.system` lists the relations of `LogSystemTables.schemas` (`columns`, `commits`, `partition_set_stats`, `partition_sets`, `partition_stats`, `partitions`, `snapshots`, `tables`).
- `show tables in system` lists what `system.<name>` resolves to: the current database's relations (after `use`, or the connector's own L-Store), plus the session's `catalogs`, and `branches` when an L-Store database is current.
  - Without any L-Store, only `catalogs` is listed.
- `show schemas` adds a `system` row next to `main` for each imported database, and for the connector's catalog when it is an L-Store.
- A schema the user created named `system` (`create schema system` is allowed) keeps its tables in the `show tables in system` listing, merged with the relations.
- Tests in `LogDatabaseTest` cover an imported database, a connector backed by an L-Store, and a user schema named `system`; the L-Store engine docs page mentions both forms.

## Alternatives and Why Not?

- Register the system relations as catalog tables: they must be read at the statement's pinned version or branch, so they can't be fixed tables.

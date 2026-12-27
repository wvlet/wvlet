# Schemas in L-Store databases

## Goals

- Give an L-Store database a schema level (database → schema → table), the shape Trino, Snowflake, DuckDB, and BigQuery (datasets) have.
- Group tables inside one database and keep what one database gives: one commit per `transaction { … }` block or `wvlet build`, one version sequence, branches, and time travel across all groups.
- Give later work stable targets: per-schema grants for hosted Wvlet (grants stay outside the log; out of scope here), and Iceberg REST namespaces for exports and catalogs like Polaris.
- Land before "Declare L-Store format 1.0", since this changes the format.

## Background

- Today a database has one flat table namespace. `CreateTable` takes only a name. `main` is a label the catalog consumer adds (`prod.main.t` = `prod.t`). `LogWarehouse.createSchema` throws "an L-Store database has no schemas".
- The only grouping today is one database per schema (`lstoreSchemas: <folder>`, `<folder>/<schema>`), the default for `wvlet build`. A build commits once per database, so a build that writes two schemas isn't atomic, and incremental models read each database at its own version.
- The parser already has `create schema [if not exists]`, `drop schema [if exists] [with cascade: true]`, `rename schema a to b` (parsed as `RenameDatabase`), and `show schemas`. The wvlet engine session routes create and drop only to `lstoreSchemas` folders, drops a cascade's tables one commit each, and rejects rename (`NOT_IMPLEMENTED`).
- The format gate (`design/lstore-format.md`): a codec change updates the spec and adds a golden database in the same PR. A change that older builds would misread needs a reader feature. The commit rules are modeled in Lean (`WvletFormal/LogCatalog/Commit.lean`: tables, files, `create`/`drop`/`rename`/`append`) and replayed by `LogCatalogConformanceTest`.

## Design

Lane: Standard. This adds a format feature and user-facing syntax, and it touches a data storage format.

### User flow

- A user with database `prod` runs `create schema prod.sales`, then `create table prod.sales.orders …` or `from … save to prod.sales.orders`.
- `show schemas in prod` lists `main` (or the connector's default schema label) and `sales`. `system.schemas` lists them by id, and `system.tables` shows each table's schema. `prod.t` and `prod.main.t` still name a table in `main`.
- A `transaction { … }` block or `wvlet build` that writes `prod.main.a` and `prod.sales.b` commits one version. Time travel and branches cover every schema.
- `rename schema prod.sales to crm` renames it, and its tables move with it. The syntax exists; routing it to L-Store is new. A 3-part target names a schema of an attached database; a 2-part one keeps today's meaning.
- `drop schema prod.sales` fails while the schema has tables. `with cascade: true` commits its `DropTable`s and the `DropSchema` as one transaction, also inside `transaction { … }` or a build.
- `wvlet catalog check` reports a table in a missing schema or a name taken twice in one schema.
- A database with no schema operation stays readable by older builds. The first `create schema` adds reader feature `schemas` for good: dropping the schema later doesn't remove it, and older builds refuse the database with `UNSUPPORTED_LOG_FORMAT` and name the build to upgrade to (`featureBuilds`). The user docs warn about this.

### Format decisions

- A schema is identified by the id of its `CreateSchema`, as a table is. A rename changes one row and no table.
- `main` is implicit. It has no row and no id: a nil schema means `main`. It can't be dropped or renamed. Existing databases need no migration, and their tables, names, and export paths stay as they are.
- The consumer keeps showing the nil schema under its default label: `main`, or the `lstore` connector's schema name. That label is reserved too.
- New operations: `CreateSchema(name)`, `DropSchema(schema)` (fails while a live table is in it), and `RenameSchema(schema, name)`. Schema names are unique in the database case-insensitively. `main`, `system`, `information_schema`, and `$`-prefixed names are reserved, also case-insensitively. Table names stay exact-match in the format, as today.
- `CreateTable`, `CloneTable`, `RestoreTable`, and `RenameTable` get a trailing optional schema field (nil or absent means `main`). A rename with a schema moves the table there. A table name is unique per schema, not per database. Each of these fails when the schema doesn't exist.
- `RestoreTable`'s schema field wins over the table's schema at `seq`: nil restores into `main`, and the restore fails when the named schema isn't live.
- Reader feature `schemas`: the first commit with a schema operation, or a non-nil schema field, adds it.
- The state hash adds schemas only when some exist, as a third element and as a trailing schema id on tables outside `main`. Existing databases and golden hashes keep their hash.
- Full roots and segments: a new `schemas` relation (schema id ↦ name), a trailing schema id on table rows (absent for `main`), and a `names` key that stays the bare name in `main` and becomes `[schema id, name]` elsewhere. The golden database covers each.
- Snapshot names stay database-wide. Retention's `dropped_days` protects the latest drop per (schema id, lower-case name), so a schema rename keeps the protection and a re-created schema of the same name doesn't inherit it.
- Iceberg export: a table outside `main` exports to `iceberg/<schema>.<table>/`, one folder level like today, so it can't nest inside a `main` table's folder and expiry's listing of `iceberg/` still finds it. `main` keeps `iceberg/<table>/`. An export after a schema rename keeps its folder name, as a following export does after a table rename. The Iceberg namespace is the schema name.
- New golden database `spec/lstore/schemas-1`: create, rename, and drop schemas, move a table across schemas, restore into another schema, and a branch with its own schema.

### Lean model first

- `Commit.lean` gets a schemas relation, a schema per table, per-schema name checks, and the three new operations.
- The existing theorems stay proved: commit equals serial, record validity, appends commute, and read equals replay.
- A new invariant: every visible table's schema is `main` or a visible schema. This is why `DropSchema` must reject a non-empty schema.
- The traces fixture gains schema operations, and `LogCatalogConformanceTest` replays them against `LogCatalog`.

### `lstoreSchemas`

- Recommendation: keep `lstoreSchemas` (one database per schema) unchanged in this chain, and document it as the multi-database layout.
- Moving `wvlet build`'s default to one database with schemas changes where `target/lstore` keeps build state. The next build after the switch is a full rebuild. Proposed as a follow-up item, not part of this chain.

### PR chain

1. Lean model, then the format: operations, feature, state hash, roots and segments, `LogCatalog` API, golden database, and the spec page.
2. The user surface: `LogWarehouse` schemas, `create schema`, `drop schema`, and `rename schema` on an L-Store database, `prod.<schema>.t`, `show schemas`, `system.*`, `catalog check`, website docs, `for-ai-agents.md`, and the bundled skill.
3. Iceberg export per schema and its docs.

## Alternatives and Why Not?

- **Store `schema.table` as the table name.** Renaming a schema would rewrite every table. An empty schema can't exist. Grants would key on strings instead of ids.
- **Keep one database per schema.** This is today's `lstoreSchemas`. It loses atomic commits and a shared version across groups, which is the reason for this work.
- **Make `main` an explicit schema row created at the first schema operation.** Existing tables would need a migration operation or a rewrite, for no gain over a nil schema.
- **Let `drop schema` drop its tables implicitly.** This is risky by default. `cascade` already makes it explicit and commits once.

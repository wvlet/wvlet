# L-Store compaction triggers: `call compact()`, `wvlet catalog compact`, and `system.roots`

## Goals

- Let users compact an L-Store database on demand, from a query (`call compact()`, `call prod.compact()`) and from the shell (`wvlet catalog compact <path>`), in addition to the automatic trigger of #2849.
- Let users see that compaction ran: `system.roots` lists the latest root's partition sets. `system.partitions` and `system.partition_sets` don't change, since a root changes no query result.

## Background

- #2849 adds `LogCatalog.compact()` (writes a root at the latest version, put-if-absent, not a commit), `LogWarehouse.compactIfDue()` (the automatic trigger after a write, behind the `log_catalog_compaction` toggle), and `CatalogRoot`, which maps each table to its root sets (live or history) and the partition sets they absorbed.
- `call <connector>.<tool>(...)` exists today: the parser requires a qualifier, and only the JVM runner (`QueryExecutor.runEmbeddedToolCalls`) runs it, against a profile connector's tools. Its result is one row (connector, tool, status, content).
- `import database` already rejects an alias that names a profile connector, so a name that is both is rare (a connector added to the profile later); the check below still guards it.
- The `wvlet catalog` command group exists only in the JVM CLI (`import`, `diff`); npm and Native have no `catalog` group.
- User decisions (2026-12-04): triggers (a) automatic, (b) CLI, (c) syntax, plus `system.roots`; the syntax is `call [<database>.]compact()` with no `system` prefix; per-table compaction is out of scope.

## Design

Lane: Standard — new query syntax and a new CLI command.

User flow:

- After a bulk load (or before handing a database to readers), a user runs `call compact()` in the REPL or a `.wv` file, or `call prod.compact()` for an imported database `prod`. An operator without a query session runs `wvlet catalog compact ./prod`.
- The call returns one row: status `ok`, and content `{"root": 120, "tables": ["orders", "users"]}`, the root's version and the tables whose root sets differ from the previous root's. Calling it again with no new writes returns the same root and `"tables": []`; an empty database returns `{"root": null, "tables": []}`.
- After `use branch exp`, `call compact()` compacts the current branch, and `system.roots` shows that branch's root (roots are per branch).
- `from system.roots` (or `from prod.system.roots`) shows one row per root set: root, table, path, state (`live`/`history`), files, rows. No root yet means no rows.
- Nothing to back out: a root changes no query result, and reads with or without it are equal (`WvletFormal/LogCatalog/Roots.lean`).

Decisions:

- **Resolution of `call q.name()`**: `q` naming an imported database goes to that database's catalog; otherwise `q` is a connector as today, so every existing `call` keeps its meaning. A name that is both is an error asking the user to rename the database alias. No qualifier means the current database (`use prod`, or the profile's `lstore` database).
- **`CallTool`'s qualifier becomes optional** in the plan and the parser; `WvletGenerator` prints `call compact()` without one.
- **Catalog procedures live in the wvlet engine session** (shared code), so `call compact()` works in the JVM, npm, and Native CLIs alike. The JVM `QueryExecutor` calls it in the same pre-pass that runs connector tools today, before the federation split, so `FederationSplit` doesn't change; npm and Native run it before executing the query.
- **Errors**: an unknown procedure lists the catalog's procedures (`compact`); a call with no qualifier on a DuckDB, Trino, or other non-L-Store engine says the procedure isn't supported by that catalog; `compact` takes no arguments; `call compact()` inside a `transaction` block is rejected (the automatic trigger also skips staged blocks).
- **The toggle doesn't apply** (to confirm): `call compact()` and the CLI compact even with `log_catalog_compaction` off. The toggle keeps controlling only the automatic trigger after writes; an explicit call is the user's request, and reads are equal with or without a root.
- **`system.roots` shows the latest root**, not the root as of a pinned `at version`: a root is an access path of the whole catalog, not part of a version's data.
- **CLI `wvlet catalog compact <database path>`**: a `compact` command in `wvlet-cli-core`, which the JVM `catalog` group mixes in and npm/Native register as their own `catalog` group. It opens an existing database (never creates one), compacts, and prints the root's version, the tables rewritten, and the `system.roots` rows. No profile needed. npm and Native reject `catalog` today as JVM-only; that check moves to the subcommand, so `catalog import` and `catalog diff` stay JVM-only. `./sbt cli/clean` after adding the command (the launcher macro isn't re-expanded incrementally).
- **Docs**: `design/engine.md` (manual triggers, `call` resolution, `system.roots`); the L-Store engine page documents compaction triggers and `system.roots`; `for-ai-agents.md`, the bundled skill, and the CLI usage page add `call compact()` and `wvlet catalog compact`.
- Tests cover the parser (optional qualifier, round-trip through `WvletGenerator`), call resolution (database, connector, ambiguous, unknown procedure, non-L-Store engine, transaction block), `system.roots` before and after compaction, the toggle-off case, a branch, and the CLI command on a temporary database, including npm/Native's JVM-only check.

## Alternatives and Why Not?

- **`compact database [prod]`** (the earlier recommendation): a new statement form and keyword, while `call` already returns a result row and fits catalog-provided procedures.
- **`call prod.system.compact()`** (Spark Iceberg): the `system` namespace adds nothing when the qualifier already selects the catalog.
- **Run catalog procedures in `QueryExecutor`**: JVM-only, so npm and Native would lack `call compact()`.

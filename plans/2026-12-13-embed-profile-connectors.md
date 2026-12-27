# Embedded engine with profile connectors (OLTP tables) and the plan cache

## Goals

- Let an application that embeds Wvlet (`WvletEmbed`, and later the JDBC driver) read and write OLTP tables (`app.accounts` of a `type: oltp` connector) and other profile connectors, with the same statements the CLI and server run.
- Give those statements the CLI's per-call savings: the statement plan cache (#3206) and key-range narrowing of keyed scans (`KeyFilters`).
- Record which path the O1 benchmark driver uses.

## Background

- `WvletEmbed` (shared code: JVM, Scala.js, Native) runs on `PlanExecutor` with one fixed `wvlet` connector. Its compiler sees no other connector, so `from app.accounts` doesn't resolve.
- Everything OLTP needs lives in the JVM `QueryExecutor`: staging keyed tables with `KeyFilters`, keyed `append`/`update`/`delete`, transactions per statement, `touchesOnlyKeyedTables`. Connector catalogs are registered on the compiler inside `WvletScriptRunner`, and the plan cache lives there too.
- `WvletEmbed` has semantics the runner lacks and JDBC relies on: a later definition replaces an earlier one, a failed call keeps no definitions, results spool to disk or stream, `cancel`, and kept models listed as views.
- The O1 driver already runs through the `WvletScriptRunner` path (session `oltp-o1-wvlet-language-bench`).

## Design

Lane: Standard — adds an API entry point (`open` with a profile) and changes which executor an embedded engine uses on the JVM.

User flow:

- An app builds a `Profile` (or loads one with `Profile.getProfile`) holding an `oltp` connector, and calls `WvletEmbed.open(baseDir, profile)`.
- It runs statements as before: `engine.query("from app.accounts where id = 42")`, `append`, `transaction { … }`. Repeated statements that differ only in literals reuse a cached plan.
- `close()` releases the engine and closes the profile's connectors. Errors are `WvletLangException` as today (`TABLE_NOT_FOUND`, `COMMIT_CONFLICT`, …).

Decisions:

- **One new entry point, no new call surface:** `WvletEmbed.open(baseDir, profile)`. `open(baseDir)` is unchanged on every platform. Data still moves only through statements.
- **The embedded engine stays the default engine.** The embed's in-process `wvlet` connector is the profile's default; the profile's connectors are added beside it, reachable as `<connector>.<table>` and with `use <connector>`.
- **On the JVM, a profile engine runs on `QueryExecutor`**, the executor the CLI and server use, so keyed scans, writes, and `KeyFilters` come from the same code. The embed keeps its own compile and definition handling.
- **The plan cache moves out of `WvletScriptRunner`** into a small JVM component that both the runner and the embed use. Same rules: whole statements touching only keyed tables, no access policy; any other non-query statement empties it.
- **Connector catalog registration is shared** between the runner's compiler and the embed's (one helper), so name resolution is the same.
- **Result modes on `QueryExecutor`:** the final query spools as today. Streaming falls back to spooling there, because staged keyed tables are dropped when the query returns. `maxRows` keeps its meaning.
- **JS and Native:** `open(baseDir, profile)` exists there too, on `PlanExecutor` with the profile's connectors (DuckDB etc.), without the plan cache. Connectors stay JVM-only through `ConnectorFactoryProvider`; JS/Native builds don't change.
- **O1 decision:** O1 keeps the `WvletScriptRunner` path it runs today; the language-path plan is updated to say so. The embed path gets the same cache, so results would match.
- **Tests:** an embedded engine with an in-memory `oltp` connector reads, writes, and runs a transaction; a repeated point query hits the cache; a model redefinition and a failed call keep embed semantics.
- **Docs:** `design/embedding.md` and the JVM bindings page gain the profile entry point; `design/oltp.md` mentions the embed path.
- **Follow-up (filed as an item):** a JDBC URL parameter to pick a profile.

## Alternatives and Why Not?

- **Wrap `WvletScriptRunner` inside `WvletEmbed`.** Literally the same path, but loses embed semantics: a redefined model wouldn't replace the old one, failed calls leave definitions, no spooling.
- **Teach `PlanExecutor` keyed tables.** Duplicates `QueryExecutor`'s OLTP code in shared code, which can't reference connector modules anyway.
- **JVM embed always on `QueryExecutor`.** One executor, but risks the JDBC spooling, streaming, and cancel paths for users who don't need connectors.

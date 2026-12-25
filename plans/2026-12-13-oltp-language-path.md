# Wvlet queries on the OLTP engine: keyed reads and writes, transactions, and engine reads

## Goals

- Let a Wvlet program read and write OLTP tables directly: point and range lookups, keyed `append … on`, `update`, `delete`, and `transaction { … }` blocks that commit as one OLTP transaction.
- Let analytic queries on the engine read OLTP tables at a version and join them with L-Store, Parquet, and connector tables, without waiting for the mirror.
- Give the VLDB 2027 paper (challenge C7, experiments O1/O2) its claim: one language lowers to a transactional engine as well as to the analytic ones. Today OLTP data is reachable only through the key-value API, pgwire, and the L-Store mirror.

## Background

- The OLTP engine (`wvlet-oltp`, [design/oltp.md](../design/oltp.md)) has transactions that read a snapshot at a read version, buffer writes (visible to their own reads), record point and range reads, and commit through the sequencer under SI or SSI. A conflict or an expired read version fails with `COMMIT_CONFLICT` / `VERSION_EXPIRED`; both status codes exist.
- Its tables are defined today by `CREATE TABLE` DDL for the PostgreSQL front end (`PgSchema`, `PgTable`): a single-column primary key, optional secondary indexes maintained in the same write set (`IndexedTable`), and a row codec.
- `wvlet-oltp` depends on the engine, so the engine and main code of other modules must never reference it. Connectors register through `ConnectorFactoryProvider` (JVM ServiceLoader, [connectors](../design/connectors.md)); no module depends on `wvlet-oltp` yet.
- The language already has the statements we need:
  - `from t where … ` with filters, `append to t on k` (`AppendTo.keyColumns`, lowered to `MERGE` on SQL engines), `from t where … update c = e` (`UpdateColumns`), `from t where … delete` (`Delete`).
  - `transaction { … }` (`TransactionBlock` → `ExecuteTransaction`), which today runs only on the wvlet engine with one L-Store database: the block's writes are staged and commit at one version, and a conflict re-runs the block up to `TransactionRetries` times.
- `AccessCheck` already checks `AppendTo`, `Delete`, `UpdateColumns`, and table scans by table name.

## Design

Lane: Standard — new user-facing behavior (a connector type, statement semantics on a new store). The user authorized auto-merge for every PR of this work after quick-review (2026-12-13).

### User flow

- A user (or the O1 benchmark driver) adds an OLTP connector to the profile: `type: oltp`, with either `path` (a store folder) or in-memory, and `schema`, a file of `create table`/`create index` statements, the same file `PgServerMain --schema` takes. Both read and write the same row encoding, so data written through one is readable by the other (one process at a time; see Decisions).
- They write ordinary Wvlet against `<connector>.<table>`:
  - `from app.accounts where id = 42` and `from app.accounts where id between 10 and 20` run as a key lookup or a key-range scan on the OLTP engine.
  - `append to app.accounts on id { from [[42, 'alice', 100]] as t(id, name, balance) }` (or `from … append to app.accounts on id`) upserts by primary key; `append to app.accounts { … }` inserts and fails on a duplicate key.
  - `from app.accounts where id = 42 update balance = balance - 10` and `… delete` change rows by key.
  - `transaction { … }` runs several of these as one OLTP transaction.
  - `from app.accounts join lstore.sales.orders on …` runs on the engine, which reads the OLTP table at one version.
- A conflict fails the statement or block with `COMMIT_CONFLICT` and the message says to retry; nothing is half-applied.

### Decisions

- **No new syntax.** Every statement above parses today (see `spec/basic/ddl/update-and-upsert.wv`). What's new is where they run: the runner recognizes a target or scan on an OLTP connector and lowers it there. No new logical plan nodes, so the existing `AccessCheck` cases for scans, `AppendTo`, `UpdateColumns`, and `Delete` apply. The direct OLTP path skips GenSQL, so it calls `AccessCheck.assertScansChecked` itself, and tests cover both.
- **Composite primary keys.** TPC-C (O1) keys `district`, `stock`, `order_line`, and others by several columns, and `PgSchema` rejects them today. PR 1 adds them to the table layer: the row key concatenates the order-preserving encodings of the key columns, with every component but the last self-delimiting (text escaped as `SecondaryIndex.escape` does, since today's text key encoding has no delimiter), so keys can't collide and a filter on a leading prefix of the key is a range scan. It's a table-codec change; commit checks and index rules see opaque keys and don't change. pgwire accepts the same schemas.
- **Connector registration.** `oltp.jvm` gains a dependency on `wvlet-connector` and an `oltp` `ConnectorFactory` (not a SQL engine, `isEngine = false`) in `wvlet-oltp/.jvm`, listed in `META-INF/services`. `wvlet-connector` gets a small, engine-neutral capability on `Connector` for keyed tables: table schemas with their key columns, and a transaction handle (begin, optionally at a version; get; key-range and index scans; put; delete; commit; rollback) with rows as typed column arrays. The runner talks only to that interface; `cli` (and `runner`/`spec` in Test scope) add `oltp.jvm` as a runtime dependency only.
- **Where the runner routes.** Routing lives in the JVM `QueryExecutor` (its save and transaction handling), not in the shared `BasePlanExecutor`. Keyed statements on an OLTP table go to the OLTP connector whichever engine is active. Queries that need the engine read OLTP tables as other connectors' tables are read: on the wvlet engine through a fragment source (below); on DuckDB as a staged copy at the statement's version.
- **One process per store.** The connector opens the store in-process and fails fast when another process (a `PgServerMain` or another CLI) holds the folder; the store gets an exclusive lock file through uni. The REPL and server keep the store open across statements; a one-shot `wvlet run` opens and recovers it per run. Sharing a store across processes goes through `ReplicaClient`, deferred.
- **Catalog and write targets.** The connector's `CatalogProvider` types its tables for the compiler, so `app.accounts` resolves and its columns type-check. Write targets on an OLTP catalog resolve through the keyed capability, not the read-only `ConnectorCatalogAdapter`. Tables live at `<connector>.<table>`. `create table` in Wvlet against an OLTP connector is deferred.
- **Reads, direct lowering.** A query that is a scan of one OLTP table with a conjunction of filters, an optional projection, and an optional limit runs on the OLTP engine without the engine:
  - Equalities on every key column, or `pk in (…)`, become point gets; comparisons and `between` on the key (or on a leading prefix of a composite key) become one key-range scan; an equality on an indexed column becomes an index lookup.
  - Remaining filters and the projection apply to the fetched rows in the runner.
  - Any other query (joins, aggregation, a filter with no key) runs on the engine.
- **Reads, through the engine.** The engine reads an OLTP table through a fragment source registered with `registerTemporary`, bound to an open OLTP transaction: outside a block, one per statement; inside a block, the block's transaction, reused by every statement of the block, so engine reads see the block's own writes and all read the same version. The source streams the scanned columns; it does not copy the table into memory once, as `CatalogFragmentSource` does for source connectors. Key-range pushdown into that scan is a later engine optimization behind an `Optimization` toggle; the first version scans the table, and its reads are recorded as a whole-table read range.
- **Writes.**
  - `append to t on k` requires `k` to be the primary key columns (else an error naming them). It puts each row with its index entries through the same codec as pgwire; `IndexedTable.upsert` reads the old row first (to delete its index entries), so every upsert records a point read and, under SSI, conflicts with a concurrent write of the same row. PR 3 skips that read on tables without secondary indexes, making their upserts blind writes as in FoundationDB.
  - `append to t` (no `on`) reads each key first and fails with a duplicate-key error, as pgwire's `INSERT` does.
  - `update` and `delete` find the rows with the read lowering above (a key filter is a point or range read; any other filter scans the table and records the whole table as read), then write or delete each row with its index entries.
  - The source rows of an `append` (an array literal or any query) are evaluated first: an array literal on the runner, a query on the engine.
- **Transactions.**
  - A statement outside a block is its own OLTP transaction: begin at the latest version, run, commit.
  - `transaction { … }` begins one OLTP transaction when the block starts, at the store's latest version. Every OLTP read in the block, direct or through the engine, reads that version plus the block's own writes. The block commits at its end; an error, a failed `test`, or `rollback` discards it.
  - A conflict or expired read version fails the block with `COMMIT_CONFLICT` / `VERSION_EXPIRED` and is not re-run, so callers (and O1) see and count retries. L-Store blocks keep their automatic re-run.
  - One block writes one store: a block that writes both an OLTP connector and an L-Store database, or two OLTP connectors, fails before commit with an error naming both. Reads from other stores in the block are allowed but are not part of the OLTP commit check.
  - Isolation is the store's configured level (SSI by default), as pgwire uses.
- **Per-call overhead (O1).** Wvlet has no parameter syntax and won't get one here. A statement's plan is cached by its shape: the text with literals replaced by slots, so `where id = 42` and `where id = 43` share a plan and the call binds the literals. The O1 driver submits Wvlet statement text through `WvletScriptRunner`, the path the CLI and server run (decided after PR 5: that path had the plan cache first, and the O1 runs already use it). `WvletEmbed.open(baseDir, profile)` now runs the same `QueryExecutor` and plan cache ([embed plan](2026-12-13-embed-profile-connectors.md)), so an embedded client pays the same per-call cost.
- **Protocol.** The language path uses the existing transaction API, whose recorded reads already decide SSI; it changes no commit check, replica read, or index rule, so no Lean model change is needed. If a PR needs one (say, a new kind of read range), it updates `formal/WvletFormal/Oltp` first per the gate.
- **Platforms.** The path is JVM-only at first, like other connectors (`wvlet-connector` is JVM-only). Native and JS builds stay green and report that OLTP connectors need the JVM CLI. The composite-key and lock-file changes in `wvlet-oltp` build on Native.
- **Mirror.** No change to `wvlet.lang.oltp.mirror` (another session is changing it). O2 compares an engine read of the mirror with an engine read of the OLTP snapshot at the same version, both of which this path provides. Composite keys reach the mirror's keyed rewrite unchanged, as opaque keys.
- **Docs and tests.** Each PR adds `.wv` spec cases run against an in-memory OLTP connector, `AccessCheck` tests, and docs: `website/docs` (a page for OLTP tables), `for-ai-agents.md`, and the bundled skill once the statements run. `design/oltp.md`, `design/connectors.md`, and `design/federation.md` (where OLTP tables run in a mixed query) gain the language path's contracts: the lowering rule, one snapshot per statement or block, and no re-run on conflict.

### PR split

| PR | Scope | Expected merge |
| --- | --- | --- |
| 0 | This design note | 2026-12-14 |
| 1 | Composite primary keys in the table layer and pgwire; store folder lock | 2026-12-18 |
| 2 | `oltp` connector, keyed-table capability, catalog typing, direct read lowering (point, range, index lookups), engine reads through a fragment source | 2026-12-23 |
| 3 | Keyed `append … on`, `append`, `update`, `delete`, one transaction per statement, `COMMIT_CONFLICT` surfaced | 2026-12-30 |
| 4 | `transaction { … }` on OLTP: one transaction at a read version, own-write reads (direct and engine), single-store rule; docs, `for-ai-agents.md`, skill | 2027-01-06 |
| 5 | O1 overhead: plan cache by statement shape with literal binding; key-range pushdown into engine scans behind a toggle | 2027-01-12 |

The O1/O2 benchmark harness (YCSB-A/B, TPC-C NewOrder/Payment in Wvlet vs PostgreSQL 16 on spark1) is a separate work item that starts after PR 4.

### Deferred

- `create table` / `drop table` in Wvlet on an OLTP connector (the schema file defines tables for now).
- Native and JS CLIs.
- Automatic re-run of a conflicting block, and `beginAt(v)` (reads at an older version) in the language.
- Sharing a store across processes (`ReplicaClient` connections), unless O1 needs separate client hosts.

## Report for the paper

- **Surface planned for the paper (O1, §8):** point and key-range lookups (`from t where pk = …`, `between`, `in`, prefixes of composite keys), secondary-index lookups, keyed `append … on pk`, `append`, `update`, `delete`, and multi-statement `transaction { … }` committing as one OLTP transaction at a read version, with conflicts surfaced as `COMMIT_CONFLICT`. Analytic queries on the engine read OLTP tables at one version and join them with other tables (O2's fresh-read side). Composite primary keys, so YCSB and TPC-C NewOrder/Payment use their standard schemas on both the OLTP engine and PostgreSQL. No new syntax: the same statements lower to SQL engines, L-Store, and the OLTP engine.
- **Not in the paper's surface:** DDL in Wvlet, Native/JS, automatic retries, multi-process stores.
- **Expected merge date:** the full surface (PRs 1–4) by 2027-01-06; the per-call overhead work (PR 5) by 2027-01-12. That leaves five days of slack before the 2027-01-17 target and about three weeks before the 2027-02-01 go/no-go.
- **Risk:** O1's Wvlet overhead depends on PR 5's plan cache; without it each transaction pays parsing and typing, which the paper would report separately as the compile cost.

## Alternatives and Why Not?

- **Lower Wvlet to SQL and send it to the pgwire front end:** an extra parse and a network hop per statement, and pgwire's SQL subset would cap the language surface.
- **Read OLTP tables only through the L-Store mirror:** reads lag the mirror and can't see a transaction's own writes.
- **New syntax (`get`, `put`, `oltp transaction`):** a second surface is what C7 argues against; the existing statements already say what users mean.
- **Make the engine depend on `wvlet-oltp`:** a cycle (OLTP depends on the engine for the mirror) and against the connector rule.
- **Re-run conflicting blocks, as L-Store does:** hides contention from the benchmark and from programs that must not repeat side effects; can be an opt-in later.

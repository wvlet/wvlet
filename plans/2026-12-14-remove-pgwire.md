# Remove the PostgreSQL wire front end from wvlet-oltp

## Goals

- Remove pgwire (`PgServer`, `PgServerMain`) from `wvlet-oltp`. Remote clients now use the server's native query protocol (#3279), JDBC `jdbc:wvlet://host` (#3288), and the CLI's `-t wvlet --host` (#3306).
- Make Wvlet the only SQL and network path into the OLTP store (the key-value API stays for in-process callers), so there's one query path to keep correct, fast, and access-checked, not a second SQL dialect with its own parser and executor.
- Keep the OLTP connector (`type: oltp`) and its schema files working as they do today.

## Background

- pgwire came in OLTP M7 ([plan](2026-12-13-oltp-m7-pgwire.md)) to reach the store from psql and Postgres drivers before Wvlet could query it. The language path ([plan](2026-12-13-oltp-language-path.md)) and the native protocol have replaced that role since.
- `wvlet.lang.oltp.pg` is about 3,200 lines. It has two parts:
  - **The wire front end**, about 2,200 lines: `PgServer`, `PgServerMain`, `PgWire`, `PgSession`, `PgExecutor`, `PgSql` (its own SQL subset parser and executor), `PgTransport` with `PgTransportCompat` (java.net sockets on JVM and Native), and `Md5` (password auth). Outside the package, only tests, `PgBench`, and `scripts/pg-host-bench.sh` use it. Its auth is trust, cleartext, or md5 with one user, and it runs no `AccessCheck`.
  - **The table layer the connector uses**: `PgSchema` (parses `create table`/`create index` DDL), `PgTable`/`PgColumn`, `PgType`, `PgCodec` (key and row encoding), and `PgError`/`SqlState`. `OltpConnector` builds on these. `PgSchema` splits DDL into statements with `PgSql.split`, the one piece of `PgSql` the table layer needs.
- Native-protocol design note: "the Postgres wire protocol ... is row-oriented and its clients don't fetch in parallel", about 29× slower than Quack's design at 10M rows. That note had kept pgwire as a later psql compatibility path. This plan drops that path.
- Benchmarks: `PgBench` drives the store over pgwire (`oltp-memory`, `oltp-disk`, `remote`) and host Postgres (`postgres`).
  - O1's main paper table compares the store with PostgreSQL 16 over pgwire only, with the same JDBC driver and the same SQL ([O1 plan](2026-12-13-oltp-o1-o2-host-postgres-bench.md), "paper team, 2026-12-13").
  - `O1Bench` measures compile overhead in process, and that plan keeps it out of any table with PostgreSQL. Removing pgwire leaves that table without an OLTP side, so it can't be rerun at HEAD.

## Design

Lane: **Standard**. It removes a user-facing way into the store: psql and Postgres drivers stop working against it.

- **User flow.** Someone who ran `PgServerMain` to reach a store from psql or a Postgres driver now runs `wvlet server` with a profile that has `type: oltp` (or uses the connector in process), and connects with `jdbc:wvlet://host`, the CLI, or the native protocol. The store's files and schema DDL are unchanged, so the same folder opens as before.
- **PR 1: remove the wire front end.**
  - Move `PgSql.split` (the DDL statement splitter) into `PgSchema`.
  - Delete the wire front end files listed in Background, and their tests (`PgWireTest`, `PgSqlTest`, `PgServerMainTest`, `PgJdbcTest`, `PgPsqlTest`).
  - Delete `PgType.ofOid` and the binary parameter codecs, which only the wire reads.
  - Keep `PgSchemaTest` and `PgCodecTest`.
  - Benchmarks:
    - `PgBench` loses its `oltp-memory`, `oltp-disk`, and `remote` targets, along with their options (`dir`, `schema`), and its default target becomes `postgres`.
    - `PgBenchTest` keeps only cases that need no OLTP server.
    - `scripts/pg-host-bench.sh` loses `server_start` and its `pgwire` and `o1` phases.
  - Docs and comments:
    - `design/oltp.md`: remove the PostgreSQL front end section, and the mentions at the top and in the connector and `LOCK` bullets.
    - `design/platforms.md`: remove the `PgListener` bullet.
    - Remove the pgwire mentions in `ARCHITECTURE.md`, `design/README.md`, and `website/docs/connectors/oltp.md`.
    - Fix the comments in `build.sbt`, `StoreLock`, `OltpConnector`, `O1Workload`, and `O1Bench`.
- **PR 2: move the table layer out of the `pg` package.** These types are now the connector's own, so the Postgres names no longer fit:
  - Rename them under `wvlet.lang.oltp.table` (`TableSchema`, `OltpTable`, `ColumnType`, `KeyCodec`, `OltpSchemaError`).
  - Drop the wire-only fields (type OIDs, `typlen`) and the SQLSTATE codes no caller reads.
  - No change in behaviour or stored bytes. The key encoding is a stored format, so `PgCodecTest`'s byte cases carry over unchanged.
- **Not in scope:** a Postgres-compatible endpoint on `wvlet server`. This reverses the native-protocol note, which planned to move pgwire into the server for psql and BI tools. If those tools become a need, it's a new design over the server's query path, not this code.
- **O1 baseline: frozen.** The published pgwire numbers stay as they are, and nothing at HEAD reruns that table.
  - `PgBench` keeps only its `postgres` target.
  - No Postgres-compatible endpoint on `wvlet server` is planned.

## Alternatives and Why Not?

- **Move pgwire into `wvlet-server`, as the native-protocol note planned.** It would keep a second SQL subset and executor next to Wvlet, with its own types, errors, and access rules to keep in step. Each new store feature would need it too.
- **Leave it in `wvlet-oltp`.** It keeps about 2,200 lines, a Native socket compat layer, and a second way into the store that bypasses access control.
- **One PR for removal and rename.** The rename touches the connector and every kept test. Separately, each diff reads as what it is: a deletion, then a mechanical rename.

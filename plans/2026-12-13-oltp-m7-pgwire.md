# OLTP M7: a PostgreSQL wire front end

## Goals

- Let standard Postgres clients (the PostgreSQL JDBC driver, psql, and agents that speak SQL through them) read and write OLTP tables without a Wvlet client library.
- Map each wire session onto the existing OLTP transactions, so the commit checks, isolation levels, and Lean models (`formal/WvletFormal/Oltp/`) stay as they are.
- Measure point selects and updates over the wire against Postgres, pgbench-style, without targets.

## Background

- The OLTP engine (`wvlet-oltp`, plans/2026-12-12-oltp-engine.md) is a key-value store of `Bytes`. A table is a key prefix (`IndexedTable`) whose secondary indexes are rows of hidden prefixes written in the same write set. It has no catalog of columns or types: the caller encodes keys and rows, as the M3 mirror's `MirrorTable` does.
- `wvlet-oltp` must not depend on wvlet-lang or the engine. The M3 mirror lives in its own module (`wvlet-oltp-mirror`) for the same reason.
- wvlet's `SqlParser` already parses `$1` and `?` parameters, SELECT, INSERT, UPDATE, and DELETE, and it cross-builds for Native.
- uni has no public TCP server: its socket listener and connection (`NativeSocketListener`, `SocketConnection`) are `private[http]` inside its HTTP server.
- A conflict at commit throws `StatusCode.COMMIT_CONFLICT`; Postgres clients retry on SQLSTATE 40001 (serialization failure).

## Design

Lane: Standard, already approved. The user allowed auto-merge and new sessions for the OLTP M1–M7 chain on 2026-12-12; the launch prompt sets this scope.

### User flow

- An application or test embeds the OLTP store and starts the front end on a port with a list of table definitions and an auth mode. For psql and agents, a small launcher (`PgServerMain`) opens a store folder (or an in-memory store), reads the tables and auth from a config file, and listens on a port.
- A client connects with `jdbc:postgresql://host:port/db` or `psql -h host -p port`, logs in (no password, or cleartext or md5 when configured), and runs point reads and writes.
- Statements outside the supported subset fail with SQLSTATE 0A000 and a message that names what is supported; the session stays usable.
- A conflicting commit fails with SQLSTATE 40001, and the client retries the transaction, as it would against Postgres under SERIALIZABLE.

### Module and transport

- New module `wvlet-oltp-pg` (package `wvlet.lang.oltp.pg`), JVM and Native, depending on `wvlet-oltp` and `wvlet-lang` (for `SqlParser` only), not on the engine. (2026-12-13: folded into `wvlet-oltp`, which now depends on the engine.)
- The protocol codec (message framing, startup, simple and extended query messages) is shared code over byte arrays.
- The socket listener sits behind a small trait. Its `java.net` implementation goes in `.jvm-native` (`jvmNativeSharedSources`) if a Native test shows that blocking socket reads don't stall Scala Native's GC; otherwise in `.jvm`, with a posix one in `.native`. The PR notes the uni gap: a public TCP listener in uni would replace it.
- Startup replies AuthenticationOk, the ParameterStatus values drivers check (`server_version`, `client_encoding=UTF8`, `standard_conforming_strings=on`, `DateStyle`, `integer_datetimes`, `TimeZone`), BackendKeyData, and ReadyForQuery. An empty query gets EmptyQueryResponse, which pools' validity checks send.
- One thread per connection with blocking reads. SSL and GSSAPI encryption requests are answered `N` (plain connection); a cancel request closes its connection.

### Tables

- Tables are declared in the front end's config: name, columns with types, one primary-key column, and indexed columns. No DDL over the wire for now: `SqlParser`'s CREATE TABLE has no key constraints and there is no CREATE INDEX.
- Types: `bigint`, `integer`, `double precision`, `boolean`, and `text`. Non-key columns may be NULL.
- Each table maps to an `IndexedTable`: keys use an order-preserving encoding of the primary key, and rows a compact encoding of the other columns. Each index entry holds the indexed value in the same order-preserving encoding.
- Stored layout: a row lives at `0x01 ++ escape(lower-case table name) ++ key(primary key)`, and its index entries under `0x02 ++ escape(table) ++ escape(column)`, with `escape` as `SecondaryIndex` defines it. A row value starts with format byte 1, then each non-key column as a null flag and its value. Tables served this way don't share the store with other keys starting with 0x01 or 0x02.

### Query surface

- `SELECT <columns or *> FROM t` with no WHERE, `WHERE <pk> = x` (point lookup), or `WHERE <indexed column> = x` (index lookup). An optional LIMIT.
- `INSERT INTO t [(columns)] VALUES (...), ...`. The insert reads the key first, so a duplicate already committed fails with 23505, as in Postgres; a concurrent duplicate fails the commit check with 40001 instead.
- `UPDATE t SET c = <expr>, ... WHERE <pk> = x` and `DELETE FROM t WHERE <pk> = x`. SET expressions may use literals, parameters, the row's columns, and `+ - *`, enough for pgbench's `abalance = abalance + $1`.
- `BEGIN` / `START TRANSACTION`, `COMMIT` / `END`, `ROLLBACK`; `SET` is accepted and ignored, so driver startup succeeds.
- Everything else is 0A000. Statements are matched on `SqlParser`'s plan shapes, not run by the engine.
- The front end splits a simple query into statements and handles transaction control and `SET` itself: `SqlParser` reads `BEGIN` only as the start of a whole `BEGIN; …; COMMIT` block, while a wire session sends each part separately.

### Transactions

- Outside BEGIN, each statement runs in its own OLTP transaction and commits before the reply (autocommit).
- Inside BEGIN, statements share one transaction, and COMMIT commits it. A failed statement puts the session in Postgres' failed-transaction state until ROLLBACK or COMMIT (which then rolls back).
- `COMMIT_CONFLICT` becomes 40001, and the transaction is gone, as after a Postgres serialization failure.
- Isolation is the store's configured level (SI or SSI). `SET TRANSACTION ISOLATION LEVEL` is ignored for now.
- No Lean change: a session only begins, reads, writes, commits, and rolls back existing transactions.

### Results and parameters

- Text format for parameters and results; binary for the fixed-width types (`bigint`, `integer`, `double precision`, `boolean`) as well, because the JDBC driver switches to binary for statements it has prepared on the server.
- Parameter types come from the client's Parse, or from the column a parameter is compared with or assigned to.

### Auth

- `none` (trust), `cleartext`, or `md5`, set in the config with a password lookup by user. Off-host listening is the caller's choice; the default binds to localhost.

### PRs

1. Module, codec, startup and auth, table encoding, simple query protocol, transactions, and errors. Tests drive the JDBC driver in simple-query mode and psql when it is installed.
2. Extended protocol (Parse, Bind, Describe, Execute, Sync, Close) with parameter inference and binary formats. Tests drive the JDBC driver in its default mode, including server-prepared statements and a 40001 retry loop.
3. A `PgServerMain` launcher (a store folder or memory, tables and auth from a config file) and a pgbench-style benchmark (point select and `abalance` update) over the wire against Postgres, run on the DGX Sparks under `flock ~/wvlet-bench.lock`, with results in the PR.

## Alternatives and Why Not?

- **Run the statements through the engine**: the engine has no OLTP connector, and a planner on the commit path would dominate the latency of point operations.
- **A hand-written SQL subset parser**: smaller, but `SqlParser` already handles quoting, parameters, and the statement forms, and its errors carry positions.
- **Put the front end in `wvlet-oltp`**: it would pull wvlet-lang into the store, which the OLTP plan keeps dependency-free.
- **CREATE TABLE over the wire now**: needs key constraints and CREATE INDEX in `SqlParser` plus a persisted catalog; config-declared tables cover drivers and agents first.

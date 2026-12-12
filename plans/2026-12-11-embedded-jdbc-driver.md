# Reach BI tools and JDBC clients with an embedded `jdbc:wvlet:` driver

## Goals

- Let JDBC clients run queries on the in-process Wvlet engine, the way `duckdb_jdbc` embeds DuckDB: put one jar on the classpath, open `jdbc:wvlet:<folder>`, and query. No server, no database, no SQL generation.
- Clients in scope:
  - DBeaver and DataGrip (query and browse tables).
  - Spark's JDBC source.
  - Legacy Java apps.
  - Through follow-ups: Metabase, Tableau, and Superset.
- Implement only the part of the JDBC spec that these clients call. The driver translates calls and holds no query logic, as the C and Python bindings do.

## Background

- `WvletEmbed` (#2512, #3020) is already the in-process engine. An engine is one session: it has `query(text)` and `close()`, and data is set up with Wvlet statements. Each JDBC `Connection` maps to one `WvletEmbed`, the same way `wvlet.connect()` does in #3026.
- `wvlet server` is out of scope for now. Remote access is deferred, and nothing here may block adding it later.
- BI tools send their own SQL, not Wvlet. `WvletEmbed.query` compiles only Wvlet (`fromWvletString`). The engine runs SQL units: the TPC-DS SQL suite passes on it.
- A throwaway probe (reverted) ran tool-style SQL on `WvletEmbed` over the `spec/tpch/data` files:
  - These work:
    - `SELECT 1`
    - CTEs, `GROUP BY` / `HAVING`, and `LIMIT`
    - `main.nation`
    - `FROM 'nation.parquet'`
    - Spark's schema probe, `SELECT * FROM (…) SPARK_GEN_SUBQ_0 WHERE 1=0`
    - decimal, date, and timestamp literals
    - `SET x = 3`, accepted as a no-op
    - `SHOW TABLES`
    - `information_schema.tables` and `information_schema.schemata`
  - These fail:
    - `information_schema.columns` does not exist, but every tool needs it to list columns.
    - Models are queryable by name, but `information_schema.tables` lists only saved tables. Tools would not show models.
    - The three-part name `"memory"."main"."nation"` fails, though `information_schema` reports exactly that catalog and schema.
    - `?` parameters: the engine reports `Unsupported expression: NoNameParameter`.
    - `version()` and `current_schema()` are missing.
- `WvletEmbedResult` holds every row in memory, with decimals, dates, and timestamps as strings. That is fine for BI-size results but not for Spark reading a whole table.
- `WvletEmbed` compiles with `sourceFolders = Nil`: the folder only resolves file paths. Models live in the engine's kept definitions on the compiler side, not in the engine catalog that `information_schema` reads.
- On the JVM, `QueryCancel` is a constant `false`; queries are cancelled through their thread. `WvletEmbed.query` holds the engine's lock while it runs.
- `design/embedding.md` fixes the API of every binding to `open`, `query`, and `close`: "Add statements, not API calls".
- Every `v*` tag publishes the JVM modules to `https://repo.wvlet.org/maven2` as `org.wvlet.lang:<module>_3`.
- There are two ways to build the driver:
  - **Apache Calcite Avatica (local mode)** supplies the `Connection`, `Statement`, `ResultSet`, and `DatabaseMetaData` classes. We implement one `Meta` interface: prepare, execute, fetch, and the metadata listings. Calcite's own `jdbc:calcite:` works this way.
    - Avatica 1.29.0 (2026-09) is maintained.
    - It brings jackson, protobuf, and httpclient5. A shaded single jar, `org.apache.calcite.avatica:avatica`, is available.
    - The same driver can later gain `jdbc:wvlet:remote:` through `avatica-server`, H2 style.
  - **A hand-written driver**, as `duckdb_jdbc` does: about 10 classes and roughly 10k lines, with metadata answered by SQL over its own catalog functions.
- Tool reach for an embedded JVM driver:
  - DBeaver and DataGrip: add the jar as a custom driver.
  - Spark and Java apps: put the jar on the classpath.
  - Tableau: "Other Databases (JDBC)", which is best effort.
  - Metabase: needs a driver plugin, like MotherDuck's community DuckDB driver, and works on self-hosted Metabase only.
  - Superset: not JDBC at all. It needs a SQLAlchemy dialect over Python DB-API, which could sit on #3026's `wvlet.connect()`.

## Design

Lane: Standard. This adds a new user-facing artifact, its packaging, and a SQL entry to the embedded API.

- **User flow:**
  - A DBeaver user downloads `wvlet-jdbc-<version>.jar` and adds it as a driver.
  - They connect with `jdbc:wvlet:/path/to/project`.
  - Optionally, the `init=setup.wv` property names a script that runs at connect time, for example to define `model orders = { from 'orders.parquet' }`.
  - If `init` fails, the connection fails with an `SQLException` that carries the script's position, and no engine is left open.
  - Tables and models appear in the navigator. SQL typed in the editor runs on the engine.
  - Errors arrive as `SQLException`s that carry Wvlet's status code and source position.
  - Closing the connection releases the engine.
- **Where models come from:**
  - Only the models that `init` defines, plus saved tables and L-Store tables.
  - The folder's own `.wv` files are not compiled. A project exposes its models by having `init` define or import them.
  - The embedding contract on sources stays unchanged.
- **Driver layer: hand-written, as `duckdb_jdbc` does.**
  - It is a new JVM-only module, `wvlet-jdbc`, that depends on `wvlet-runner`. It adds no dependencies.
  - It implements only what the listed clients call: `Driver`, `Connection`, `Statement`, `PreparedStatement`, `ResultSet`, `ResultSetMetaData`, and `DatabaseMetaData`.
  - Every other method throws `SQLFeatureNotSupportedException`, and transactions are auto-commit only.
  - Each class marshals arguments and results and holds no query logic.
- **One connection is one engine (one session).**
  - Pooled connections each run `init` and each keep their own in-memory tables.
  - Shared data lives in files or L-Store databases under the folder.
  - Statements on one connection are serialized, as `WvletEmbed` already does.
  - `Statement.cancel` needs runner work: the JVM has no cancel flag, and `query` holds the engine's lock. The engine gets a cancel that interrupts its running query without taking the lock and affects only that engine. In the first step, `cancel` may be a no-op.
- **Query language: both, detected per statement text (`language=auto`, the default).**
  - Text that only one parser accepts runs in that language. A text both accept runs as Wvlet, unless the Wvlet parser splits it into more statements. Wvlet text keeps its `model` and `val` definitions for later statements, as in the REPL.
  - Why not plain "SQL first": the Wvlet parser reads lowercase `select a from t where …` as two statements without an error, and it also accepts `spec/sql/tpc-h/q19.sql`. But the SQL parser accepts `select s"id/${x}"` (`spec/basic/ulid.wv`) with another meaning, which the overlap test caught.
  - When both parsers reject a text, the error comes from the parser that its first keyword points to, so a `from …` typo shows the Wvlet error.
  - The whole text of one `execute` is one language; mixing a SQL statement and a Wvlet statement in one call is not supported.
  - `language=sql` and `language=wvlet` force one language. Metadata queries from the driver itself always run as SQL.
- **The language choice changes the embedding contract.** `WvletEmbed` gains a language option (auto, sql, or wvlet). SQL text keeps no definitions. PR 1 revises `design/embedding.md`'s "only `open`, `query`, `close`" rule. Other bindings keep Wvlet as their default and may expose the option later.
- **Metadata from SQL over `information_schema`.**
  - The engine gets an `information_schema.columns` view.
  - Models are listed as `VIEW`s. `WvletEmbed` hands its kept model definitions and their typed schemas to the views.
  - The `memory.main.<t>` three-part names resolve.
  - The driver answers `getDatabaseProductVersion`, `getSchemas`, `getTables`, `getColumns`, and the type info itself. Primary and foreign keys come back empty.
- **Parameters:** for `?` in `PreparedStatement`, the driver first substitutes typed literals before compiling. Engine-side parameters come later, if prepared-plan reuse matters.
- **Types:**
  - Wvlet type names map to `java.sql.Types`.
  - Decimals, dates, and timestamps are parsed from the result's strings into `BigDecimal` and `java.time` / `java.sql` values.
  - Arrays and structs are exposed as Java objects at first.
- **Packaging:**
  - A single jar with `META-INF/services/java.sql.Driver`, holding `wvlet-runner` and its dependencies, attached to each release for drop-in use.
  - `org.wvlet.lang:wvlet-jdbc_3` on `repo.wvlet.org/maven2` with the other JVM modules for apps and Spark, and on Maven Central later.
  - JDK 17 or later.
- **Smallest useful first step (two PRs):**
  1. The engine side, testable without JDBC: the language option on `WvletEmbed`, `information_schema.columns`, models listed as views, and three-part names.
     - An overlap test cross-parses `spec/` with both parsers. Each Wvlet file that SQL accepts must return the same rows in auto mode, and each SQL file must run as SQL.
     - The catalog views add no plan change, so they need no `Optimization` toggle.
     - Three-part names change name binding only for names that fail today. If they move any golden plan, they go behind a toggle.
     - Gates: `runnerJVM/testOnly wvlet.lang.embedded.*`, engine `testOnly wvlet.lang.engine.*`, and the runner JS and Native compiles.
  2. `wvlet-jdbc`: the hand-written driver, with the `init` and `language` properties, `PreparedStatement` with literal substitution, and `DatabaseMetaData`.
     - Tests run plain `java.sql` calls and the Spark schema probe; DBeaver is checked by hand.
     - Its tests are added to the Gates section of `design/embedding.md`.
     - Docs go in `website/docs/bindings/jdbc.md`.
  - Spark in the first step covers queries and filtered reads whose result fits in the heap, since results are held in memory.
- **Follow-ups, not in the first step:**
  - Results larger than the heap, for full-table Spark reads: done by spilling them to disk ([plan](2026-12-11-embedded-result-spill.md)). Opt-in streaming (`stream_results=true`, DuckDB's `jdbc_stream_results` style) reads them from the running query instead ([plan](2026-12-11-embedded-result-streaming.md)).
  - A Metabase driver plugin.
  - A SQLAlchemy dialect over `wvlet.connect()` for Superset.
  - A server URL once a server direction is chosen, H2 style (`jdbc:wvlet://host`), over the same driver classes.

## Alternatives and Why Not?

- **Apache Calcite Avatica in local mode.**
  - Avatica would supply the JDBC classes; we would write one `Meta` over `WvletEmbed`.
  - But it brings jackson, protobuf, and httpclient5 into Spark and Metabase classpaths.
  - Its `Meta` interface is a second spec to learn.
  - A driver limited to what clients call stays small without it.
- **Loading the folder's `.wv` files as models.** It would match `wvlet run`, but it changes the embedding contract (`sourceFolders = Nil`), and a broken file would affect every connection. `init` covers the same need explicitly.
- **Arrow Flight SQL on a server.**
  - Results would be columnar, and the Arrow JDBC, ODBC, and ADBC drivers would come for free.
  - But it needs a server, which is out of scope. It adds grpc, netty, and arrow-memory (about 30 MB) plus `--add-opens`, and `sun.misc.Unsafe` flags on JDK 24 and later.
  - It is not embedded: a Spark job or Java app would need a running service.
- **The PostgreSQL wire protocol.** It has the widest tool reach, but DBeaver, DataGrip, and pgJDBC need a long tail of `pg_catalog` emulation, and each tool version breaks it differently, as QuestDB and Materialize show. It also needs a server.
- **The Trino HTTP protocol.**
  - Metabase, Superset, and Tableau ship Trino connectors, and Wvlet already speaks the protocol as a client (`TrinoSqlConnector`).
  - But it needs a server. The Trino JDBC driver sends passwords only over HTTPS, and it asks for `system.jdbc.*` tables that we would have to emulate.
  - It is the best candidate if the server comes back into scope.
- **Avatica remote mode through the server.** It has the same server dependency as the protocols above, and BI tools treat it as just another custom JDBC driver.

## Preferences learned

- Context: JDBC layer for the embedded driver. Chose: Avatica local mode, so the JDBC spec isn't hand-written. User chose: hand-written driver like duckdb_jdbc. Principle: avoid a dependency and framework when a small driver limited to what clients call does the job.

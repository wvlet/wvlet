# Connectors

This page owns how query execution reaches a database.

## Modules

- `wvlet-connector` holds the `Connector` interface, the ServiceLoader factory registry, and the Trino and Slack connectors.
- `wvlet-connector-duckdb` and `wvlet-connector-snowflake` are optional modules that own their JDBC drivers.
- The JVM CLI ships as one pack, `cli` (`wvlet-cli-<version>.tar.gz`, also the base of the Homebrew formula), without the optional modules. Users opt in by copying a module's jar and its JDBC driver into the pack's `lib/` (the portable pack: the jlink'd runtimes lack `java.rmi` and `jdk.httpserver`, which snowflake-jdbc needs); the modules are [published](releasing.md#maven-artifacts) with every release.
- `type: wvlet` without a host runs the in-process engine (`wvlet-engine`); with a host it is a remote Wvlet server. It is the default for `wvlet run`, the REPL, `wvlet build`, and `wvlet flow`; `wvlet compile` defaults to DuckDB's SQL, since it prints SQL for another engine. A statement the engine can't run fails with its error: nothing is retried on DuckDB. The engine isn't a SQL `DBConnector`, since re-parsing generated SQL into plans loses information: code that runs on both takes a `Connector`, or `FlowStageEngine` for flow stages.

## Rules

- A new connector module registers a `ConnectorFactoryProvider` class in `META-INF/services/wvlet.lang.connector.ConnectorFactoryProvider`.
- Main code outside a connector module must not reference its classes.
- `cli` depends on optional connector modules only in Test scope; never bundle an optional module or its driver in the pack.
- Tests that need DuckDB as an oracle depend on `wvlet-connector-duckdb` (or `duckdb_jdbc`) in Test scope.
- Trino connector tests need JDK 25+.
- The in-process engine types the local Parquet files, folders, globs, Iceberg tables, and CSV and TSV files of `from '<path>'` through `Catalog.findFileSchema`. CSV types come from a pass over the whole file (`CsvTypes.typesOf`), kept by the file's version. `CsvSource` computes its column types with the same function over the same records (uni's `wvlet.uni.text.csv` parser, `CsvSource.withRecords`), so the compiler's types are the run's. The scan is outside the query's cancel token. Remote paths stay untyped: typing them would read footers at compile time, outside the query's cancel token and pinned version, also for files of the work folder that no query uses. A new place that compiles queries for the engine sets a session's catalog, or calls `WvletEngineSession.typeFilesWithEngine`; otherwise methods on those columns don't resolve. `EngineFileSchemaTest` gates it on every platform.
- The `wvlet` connector's `prepareTPCH` / `tpchScaleFactor` properties match the DuckDB connector's names and default (0.01), so a profile runs on either engine. Its TPC-H tables are generated while scanned (`TpchSource`), read-only, and not `dbgen`-identical: tests that compare answers with DuckDB keep reading `dbgen` Parquet. `prepareTPCDS` / `tpcdsScaleFactor` likewise register TPC-DS tables (`TpcdsSource`, up to SF 10; the value lists come from the query literals: never copy dsdgen's distribution file, `tpcds.dst`, which is under the TPC EULA); `TpcdsGenQueriesTest` gates that spec/tpcds queries return rows where they do on `dsdgen`'s tables. Every engine session also resolves `tpch.<schema>.<table>` and `tpcds.<schema>.<table>` (`BenchmarkCatalogs`, schema `tiny` or `sf<n>` as in Trino) after its registered tables; `EngineCatalog.compileCatalog` types them for the compiler through `Catalog.findTable(TableName, defaultSchema)`, which other catalogs leave catalog-blind. PRs skip `TpcdsGenQueriesTest` and `RunnerSpecWvletEngineTPCDSGen`, so run both with `testOnly` after changing `TpcdsGen`.

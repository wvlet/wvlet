# Connectors

This page owns how query execution reaches a database. The module split is recorded in [the optional connector modules ADR](../adr/2026-11-23-optional-connector-modules.md); the `wvlet` connector type is in [the engine connector ADR](../adr/2026-11-21-wvlet-engine-connector.md).

## Modules

- `wvlet-connector` holds the `Connector` interface, the ServiceLoader factory registry, and the Trino and Slack connectors.
- `wvlet-connector-duckdb` and `wvlet-connector-snowflake` are optional modules that own their JDBC drivers.
- The JVM CLI ships as two packs: `cli` (`wvlet-cli-<version>.tar.gz`, the default and the Homebrew formula) without the optional modules, and `cliFull` (`wvlet-cli-full-<version>.tar.gz`) with them. Both are attached to every release.
- `type: wvlet` without a host runs the in-process engine (`wvlet-engine`); with a host it is a remote Wvlet server. It is the default for `wvlet run` and the REPL; see [the engine default ADR](../adr/2026-11-23-wvlet-engine-default.md).

## Rules

- A new connector module registers a `ConnectorFactoryProvider` class in `META-INF/services/wvlet.lang.connector.ConnectorFactoryProvider`.
- Main code outside a connector module must not reference its classes.
- `cli` depends on optional connector modules only in Test scope; bundle a new optional module in `cliFull`, not `cli`.
- Tests that need DuckDB as an oracle depend on `wvlet-connector-duckdb` (or `duckdb_jdbc`) in Test scope.
- Trino connector tests need JDK 25+.
- The in-process engine types the local Parquet files, folders, globs, and Iceberg tables of `from '<path>'` through `Catalog.findFileSchema` ([ADR](../adr/2026-11-29-engine-file-schemas.md)). A new place that compiles queries for the engine sets a session's catalog, or calls `WvletEngineSession.typeFilesWithEngine`; otherwise methods on those columns don't resolve. `EngineFileSchemaTest` gates it on every platform.
- The `wvlet` connector's `prepareTPCH` / `tpchScaleFactor` properties match the DuckDB connector's names and default (0.01), so a profile runs on either engine. Its TPC-H tables are generated while scanned (`TpchSource`), read-only, and not `dbgen`-identical: tests that compare answers with DuckDB keep reading `dbgen` Parquet. `prepareTPCDS` / `tpcdsScaleFactor` likewise register TPC-DS tables (`TpcdsSource`, up to SF 10; see [the TPC-DS generator ADR](../adr/2026-11-26-tpcds-generator.md)); `TpcdsGenQueriesTest` gates that spec/tpcds queries return rows where they do on `dsdgen`'s tables. Every engine session also resolves `tpch.<schema>.<table>` and `tpcds.<schema>.<table>` (`BenchmarkCatalogs`, schema `tiny` or `sf<n>` as in Trino) after its registered tables; `EngineCatalog.compileCatalog` types them for the compiler through `Catalog.findTable(TableName, defaultSchema)`, which other catalogs leave catalog-blind. PRs skip `TpcdsGenQueriesTest` and `RunnerSpecWvletEngineTPCDSGen`, so run both with `testOnly` after changing `TpcdsGen`.

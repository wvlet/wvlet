# Connector drivers: one module, installed on first use

## Goal

DuckDB and Snowflake support should need only their JDBC driver jar, and the JVM CLI should fetch that jar itself the first time a connector needs it, the way DuckDB auto-installs its known extensions.

## PR 1: fold the optional connector modules into `wvlet-connector`

- Move `wvlet-connector-duckdb` and `wvlet-connector-snowflake` sources into `wvlet-connector` (packages unchanged) and delete the two projects.
- `duckdb_jdbc` and `snowflake-jdbc` become `Provided` dependencies of `wvlet-connector`: on its compile classpath, not on dependents' runtime classpath, not in the CLI pack, not transitive for Maven users.
- One provider per driver in `META-INF/services`; each returns its factories only when its driver class loads, so a missing driver keeps the `CONNECTOR_NOT_INSTALLED` error, whose hint becomes "copy `<driver>.jar` into lib/".
- No compile-time reference to driver classes in code that runs without the driver: `DuckDBConnection.duplicate()` goes through reflection.
- Tests that used `connectorDuckDB % Test` depend on `duckdb_jdbc % Test` (and `snowflake-jdbc % Test`) instead.
- Update `design/connectors.md`, `design/releasing.md`, `ARCHITECTURE.md`, `website/docs/usage/install.md`, and the `DuckDBCompat` hint.

## PR 2: download drivers on demand (JVM CLI)

- Generated `JdbcDriverVersions` listing each driver's pinned version and SHA-256 (from `DUCKDB_JDBC_VERSION`, `SNOWFLAKE_JDBC_VERSION`).
- `JdbcDriver` downloads to `~/.wvlet/drivers/<name>/<version>/`, verifies the hash, and exposes one shared `URLClassLoader` (DuckDB's native library can load in only one loader).
- Connectors and `DuckDBCompat` open connections with `Driver.connect` from that loader instead of `DriverManager`, which rejects drivers from loaders the caller can't see.
- `ConnectorFactoryRegistry` installs a missing driver the first time a connector type needs it (profile default, `use connector`, `from <connector>.x`, model `engine`), printing one line with the size. Off switch: the `WVLET_NO_DRIVER_INSTALL` environment variable (one switch for CI and air-gapped machines, instead of a profile option); `wvlet server` is off unless `--allow-driver-install`.
- `wvlet install duckdb|snowflake` for pre-provisioning images and CI; `wvlet install` with no name lists the drivers.
- Add `java.rmi`, `jdk.httpserver`, and `jdk.jfr` (jdeps on both drivers) to the jlink runtime so Snowflake works on the Homebrew CLI.
- Docs: install page, `for-ai-agents.md`, the bundled skill (new CLI command).

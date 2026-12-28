# Run queries on a real Hive

## Goals

- An opt-in `hive` connector runs Wvlet queries and `create table as` on HiveServer2, reads its catalog, cancels a query, and reports its time and tasks.
- The specs of `spec/basic` run on a real Hive, with a list of those that can't and why.

## Background

- Wvlet could only print SQL for Hive, and checked that Hive's parser takes it. No query had run there.
- Later steps compare results across engines and decide which of them can run a query, so both need a real Hive.

## Design

- **Standard lane**, pre-approved in the goal.
- The connector registers through `ConnectorFactoryProvider`. Its driver is downloaded on request, as for DuckDB and Snowflake, with a pinned version and checksum.
- Hive has no name for a catalog, so the connector's catalog exists only in Wvlet and is left out of the SQL.
- Metadata comes from JDBC, and the time and task counters from the log of each statement.
- What Hive would answer wrongly without an error is worked around or refused: tables with a leading `_`, repeated sort keys, and vectorized window functions.
- `HiveBasicSpec` and `HiveConnectorTest` run in the daily tests, not in pull requests.

## Not in this change

- Flows and `show` statements on Hive, and functions that have no Hive version yet.
- Sending parts of a federated query to Hive beyond plain scans.

## Alternatives and Why Not?

- The driver as a dependency: its usable jar is 48 MB and holds Hadoop's classes under their own names.
- Reading the metastore directly: a second protocol and connection for what JDBC already gives.

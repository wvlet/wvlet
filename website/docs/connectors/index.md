---
sidebar_label: Overview
description: "Connect Wvlet to the databases, catalogs, and services that hold your data, switch between them in one session, and join their tables in one query."
---

# Connect Data Sources

A connector gives your queries the tables of one database, catalog, or service. Put several connectors in a [profile](../engines/index.md#keep-your-engines-in-a-profile), and one session can read all of them. To run queries on a single engine, start with [Run Wvlet Anywhere](../engines/index.md) instead.

## Available connectors

Databases that run your query themselves. Wvlet compiles the query to their SQL:

| Connector | Use it when | Select it with |
| --- | --- | --- |
| [DuckDB](../engines/duckdb.md) | You need `execute` statements, `sql"..."` that uses DuckDB's own functions, `.duckdb` files, DuckDB extensions, or table functions such as `read_csv(...)` | `-t duckdb`, or a profile with `"type": "duckdb"` |
| [Trino](../engines/trino.md) | Your tables live in a Trino cluster | A Trino profile: `--profile <name>` |
| [Snowflake](../engines/snowflake.md) | Your tables live in Snowflake | A Snowflake profile: `--profile <name>` |
| [Hive](../engines/hive.md) | Your tables live in Hive | A Hive profile: `--profile <name>` *Not released yet: newer than 2026.12.3.* |

Sources whose tables the [Wvlet engine](../engines/wvlet-engine.md) reads:

| Connector | Use it when | Select it with |
| --- | --- | --- |
| [Iceberg REST catalogs](./iceberg-rest.md) | Your Iceberg tables are in a catalog such as AWS Glue or Polaris | A profile connector with `"type": "iceberg_rest"` |
| [Unity Catalog](./unity-catalog.md) | Your Iceberg or UniForm tables are in a Databricks or open-source Unity Catalog | A profile connector with `"type": "unity"` |
| [OLTP tables](./oltp.md) | An application reads and writes rows by key, in transactions, next to its analytics | A profile connector with `"type": "oltp"` |
| [Slack](../usage/slack.md) | You want to query channels and messages, or post results from a flow | A profile connector with `"type": "slack"` |

Files need no connector. See [Tables and Files](../engines/wvlet-engine-tables.md).

The JVM `wvlet` downloads the DuckDB, Snowflake, and Hive drivers the first time a query uses them. See [Adding DuckDB or Snowflake](../usage/install.md#adding-duckdb-or-snowflake).

## Use several connectors

- One profile can hold several connectors. The `use <connector>` statement switches between them. See [Working with Multiple Connectors](../usage/connectors.md).
- A query can read tables from several connectors. Each connector reads its own tables, and the Wvlet engine joins the results. See [Federated Queries](../usage/federated-queries.md).

## Related tasks

- To see the SQL that a query compiles to, run `wvlet compile`. It prints DuckDB SQL by default. See [Generate SQL Queries](../usage/cli.md).
- To type-check queries against the tables of a database without connecting to it, import its catalog. See [Catalog Import](../usage/catalog-import.md).
- To send queries to a Wvlet server instead of running them in-process, pass `--host`. See [Remote Server](../usage/remote-server.md).

---
sidebar_label: Overview
description: "Wvlet queries run on the in-process Wvlet engine by default. Connect DuckDB, Trino, or Snowflake to run the same queries where your data already lives, or to join tables across them."
---

# Connectors

Wvlet queries run on the in-process [Wvlet engine](../engines/wvlet-engine.md) by default. It reads Parquet, Iceberg, JSON, and CSV files with no database to set up. When your tables already live in a database, add a connector. Wvlet then compiles the same query to the SQL of that database.

| Connector | Use it when | Select it with |
| --- | --- | --- |
| [DuckDB](../engines/duckdb.md) | You need `sql"..."` or `execute` statements, `.duckdb` files, DuckDB extensions, or table functions such as `read_csv(...)` | `-t duckdb`, or a profile with `"type": "duckdb"` |
| [Trino](../engines/trino.md) | Your tables live in a Trino cluster | A Trino profile: `--profile <name>` |
| [Snowflake](../engines/snowflake.md) | Your tables live in Snowflake | A Snowflake profile: `--profile <name>` |
| [OLTP tables](./oltp.md) | An application reads and writes rows by key, in transactions, next to its analytics | A profile connector with `"type": "oltp"` |
| [Iceberg REST catalogs](./iceberg-rest.md) | Your Iceberg tables are in a catalog such as AWS Glue or Polaris | A profile connector with `"type": "iceberg_rest"` |
| [Unity Catalog](./unity-catalog.md) | Your Iceberg or UniForm tables are in a Databricks or open-source Unity Catalog | A profile connector with `"type": "unity"` |

The JVM `wvlet` downloads the DuckDB and Snowflake drivers the first time a query uses them. See [Adding DuckDB or Snowflake](../usage/install.md#adding-duckdb-or-snowflake).

## Use several connectors

- One profile can hold several connectors. The `use <connector>` statement switches between them. See [Working with Multiple Connectors](../usage/connectors.md).
- A query can read tables from several connectors. Each connector reads its own tables, and the Wvlet engine joins the results. See [Federated Queries](../usage/federated-queries.md).

## Related tasks

- To see the SQL that a query compiles to, run `wvlet compile`. It prints DuckDB SQL by default. See [Generate SQL Queries](../usage/cli.md).
- To type-check queries against the functions of a database, import its catalog. See [Catalog Import](../usage/catalog-import.md).
- To send queries to a Wvlet server instead of running them in-process, pass `--host`. See [Remote Server](../usage/remote-server.md).

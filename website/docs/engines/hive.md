---
description: "Connect Wvlet to Hive with a profile in ~/.wvlet/profiles.json, and run Wvlet queries through HiveServer2."
---

# Hive

*Not released yet: newer than 2026.12.3.*

Run Wvlet queries on tables in Hive. Wvlet compiles each query to Hive's SQL and sends it to HiveServer2. The JVM `wvlet` downloads the Hive JDBC driver the first time you use Hive. See [Adding DuckDB, Snowflake, or Hive](../usage/install.md#adding-duckdb-or-snowflake).

## Connecting to Hive

Create a profile in `~/.wvlet/profiles.json`:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "hive",
      "connectors": [
        {
          "name": "hive",
          "type": "hive",
          "host": "hive.example.com",
          "port": 10000,
          "user": "${HIVE_USER}",
          "password": "${HIVE_PASSWORD}",
          "schema": "default",
          "properties": {
            // Options of the JDBC driver
            "jdbc": { "ssl": true },
            // Hive settings of each session
            "session": { "tez.queue.name": "reports" }
          }
        }
      ]
    }
  ]
}
```

Then connect using the profile:

```bash
wvlet repl -p hive
wvlet run -p hive -f report.wv
```

## Configuration Parameters

- **host**, **port**: The address of HiveServer2 (default port: 10000)
- **user**, **password**: (Optional) The login of HiveServer2
- **schema**: The Hive database to start in (default: `default`)
- **catalog**: The name of Hive's tables in Wvlet, as in `from hive.sales.orders` (default: the connector's name). Hive has no catalogs, so the SQL leaves it out
- **properties.jdbc**: (Optional) Options of the [JDBC URL](https://hive.apache.org/docs/latest/user/hiveserver2-clients/), such as `ssl`, `transportMode`, `httpPath`, or `principal`
- **properties.session**: (Optional) Hive settings such as `hive.execution.engine`
- **properties.maxRemoteRows**: (Optional) A limit for queries that join Hive tables with other connectors; see [Federated Queries](../usage/federated-queries-reference.md#connector-properties)

## Saving Tables

`save to` creates a table in the server's default file format. That is plain text unless the server says otherwise, and a text table breaks strings that have line breaks in them. Name a format to be safe:

```wvlet
from orders
where status = 'open'
save to open_orders with
  format: 'parquet'
```

`save to` an existing table drops it first, since Hive can't replace a table in one step. If the query then fails, the old table is gone. A query that reads the table it saves to is an error: save to another table.

## Limits

- `update`, `delete`, and `append to ... on <key>` need a [transactional table](https://hive.apache.org/docs/latest/user/hive-transactions/).
- [Flows](../syntax/flow.md) and tool calls such as `call slack.post_message(...)` don't run on Hive.
- Options that lay out a table, such as `partition_by`, aren't supported in `save to`.
- `show tables` and other `show` commands of the catalog aren't supported. Use `describe` for the columns of a table.
- Some [standard library](../syntax/stdlib.md) functions have no Hive version yet, and fail as unknown functions.
- `pivot` and `unpivot` aren't supported.

## Next steps

- [Run Wvlet Anywhere](./index.md): run the same query on another engine.
- [Federated Queries](../usage/federated-queries.md): join Hive tables with files or other databases.

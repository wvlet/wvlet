---
title: Run Wvlet Anywhere
sidebar_label: Overview
description: "Choose where a Wvlet query runs: the built-in engine on your machine, DuckDB, Trino, Snowflake, your own application, the browser, or a shared server. Commands and setup for each, and how to move a query between them."
---

# Run Wvlet Anywhere

You write a query once, in Wvlet, and choose where it runs. It can run on your laptop with nothing else installed, in the warehouse that already holds your data, inside your application, or in a browser tab.

## Choose where to run

| Your situation | Run it on | How |
| --- | --- | --- |
| You have Parquet, Iceberg, JSON, or CSV files, or you want to try Wvlet | [Wvlet engine](./wvlet-engine.md), built in | `wvlet run -f report.wv` |
| You use DuckDB extensions or DuckDB's own functions | [DuckDB](./duckdb.md) | `wvlet run -t duckdb -f report.wv` |
| Your tables are in Trino | [Trino](./trino.md) | `wvlet run -p <trino profile> -f report.wv` |
| Your tables are in Snowflake | [Snowflake](./snowflake.md) | `wvlet run -p <snowflake profile> -f report.wv` |
| Your tables are in Hive | [Hive](./hive.md) | `wvlet run -p <hive profile> -f report.wv` |
| You run SQL on BigQuery, or through another tool | [Generated SQL](../usage/cli.md) | `wvlet compile -t bigquery -f report.wv` |
| You are writing a Python, Java, Scala, C, or Rust program | [Your application](../bindings/index.md) | `wvlet.connect().query("...")` in Python |
| You want nothing to install | [Your browser](../usage/playground.md) | Open the [playground](pathname:///playground/) |
| A team shares data and credentials | [A Wvlet server](../usage/server-setup.md) | `wvlet run -t wvlet --host <server> -f report.wv` |
| One machine is too slow | [A cluster](./wvlet-engine-cluster.md) or [a GPU](./wvlet-engine-gpu.md) (experimental) | The same query, on a server with workers or a machine with an NVIDIA GPU |

If you aren't sure, start with the Wvlet engine. It is the default of `wvlet run` and `wv`, the interactive shell, and needs no setup.

## Move a query between engines

This query totals the paid orders of each region:

```wvlet title="report.wv"
from 'data/orders.parquet'
where status = 'paid'
group by region
agg
  customer_id.count_approx_distinct as customers,
  amount.sum as revenue
order by revenue desc
```

1. Run it on the built-in engine:

   ```bash
   wvlet run -f report.wv
   ```

2. Run the same file on DuckDB, which reads Parquet files too:

   ```bash
   wvlet run -t duckdb -f report.wv
   ```

3. To run it in a warehouse, name the warehouse's table in the first line, and leave the other lines as they are:

   ```wvlet title="report.wv"
   from orders
   where status = 'paid'
   -- the rest is unchanged
   ```

   ```bash
   wvlet run -p trino -f report.wv
   ```

   `-p` picks a [profile](#keep-your-engines-in-a-profile), which holds the address and credentials of the warehouse.

Wvlet writes the SQL that each engine expects. For example, Trino and DuckDB have different names for the approximate distinct count. To see the SQL without running it, use `wvlet compile`:

```sql title="wvlet compile -t trino -f report.wv"
select region, approx_distinct(customer_id) as customers, sum(amount) as revenue
from orders
where status = 'paid'
group by region
order by revenue desc
```

```sql title="wvlet compile -t duckdb -f report.wv"
select
  region,
  approx_count_distinct(customer_id) as customers,
  sum(amount) as revenue
from orders
where status = 'paid'
group by region
order by revenue desc
```

## Keep your engines in a profile

A profile in `~/.wvlet/profiles.json` names the engines you use and how to connect to them. The [`WVLET_HOME`](../usage/cli-reference.md#environment-variables) environment variable names another folder than `~/.wvlet`. This file has one profile per warehouse:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "trino",
      "connectors": [
        {
          "name": "trino",
          "type": "trino",
          "host": "trino.example.com",
          "user": "${TRINO_USER}",
          "password": "${TRINO_PASSWORD}",
          "catalog": "hive",
          "schema": "sales"
        }
      ]
    },
    {
      "name": "snowflake",
      "connectors": [
        {
          "name": "snowflake",
          "type": "snowflake",
          "host": "myorg-myaccount",
          "user": "${SNOWFLAKE_USER}",
          "catalog": "ANALYTICS",
          "schema": "PUBLIC",
          "properties": { "private_key_file": "/path/to/rsa_key.p8", "warehouse": "COMPUTE_WH" }
        }
      ]
    }
  ]
}
```

- Select a profile with `-p <name>`. It works with `wvlet run`, the shell (`wv -p trino`), `wvlet build`, and `wvlet flow run`. *Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).*
- `${NAME}` reads an environment variable, so passwords stay out of the file.
- One profile can also hold several engines. You can then switch with `use <connector>`, or join their tables in one query. See [Connect Data Sources](../connectors/index.md).

## What can differ between engines

The operators of the [language](../syntax/index.md) mean the same on every engine. Check these when you move a query:

- **Functions.** [Standard library](../syntax/stdlib.md) functions compile to each engine's own function, and the library page lists the engines that each one runs on. A function that belongs to one engine, or a `sql"..."` fragment, works only there.
- **Files.** The Wvlet engine and DuckDB read local files by path. With a Trino or Snowflake profile, a query that reads only local files runs on the Wvlet engine, and a query that joins them with warehouse tables is a [federated query](../usage/federated-queries.md).
- **Graph operators.** `connected_components` and `reachable` don't run on every engine. See the [engine table](../syntax/graphs.md#engines).
- **Full-text search.** [`search`](../syntax/full-text-search.md) runs only on the Wvlet engine.
- **Vector search.** [`nearest`](../syntax/vector-search.md) runs only on the Wvlet engine. The distance functions also run on DuckDB and Trino.

To check a query before you switch, compile it for the other engine with `wvlet compile -t <engine>`.

Wvlet can also choose the engine for you, when several of them read the same tables. See [Which engine runs my query?](./which-engine.md)

## Next steps

- Set up an engine: [Wvlet engine](./wvlet-engine.md), [DuckDB](./duckdb.md), [Trino](./trino.md), [Snowflake](./snowflake.md), or [Hive](./hive.md).
- [Query files and save tables](./wvlet-engine-tables.md) on the Wvlet engine.
- [Join tables across engines](../usage/federated-queries.md) in one query.

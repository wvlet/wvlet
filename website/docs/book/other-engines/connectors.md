---
description: "Run a Wvlet query on DuckDB, print its SQL for Trino, and connect to a database with a profile."
sidebar_label: "16.1 Connectors"
title: "Connectors"
---

# Connectors

A *connector* describes how Wvlet reaches one database. This section first runs a query on two engines on your computer, and then connects to a database on another computer.

## Two Engines on Your Computer

An *engine* is the program that reads the tables and computes the result. Every query in this book has used the *Wvlet engine*, which is a part of the `wvlet` command and of the **Run** buttons. Create a data file and a query:

```csv title="data/orders.csv"
order_id,customer_id,amount
a1,1,120
a2,2,80
a3,1,200
```

```wvlet title="report.wv"
from 'data/orders.csv'
group by customer_id
agg
  order_id.count_approx_distinct as num_orders,
  amount.sum as total
order by total desc
```

`count_approx_distinct` counts the different values of a column. On a large table the count is an estimate, and it needs less memory than an exact count.

```bash
wvlet run -f report.wv
```

```bash
┌─────────────┬────────────┬───────┐
│ customer_id │ num_orders │ total │
│    long     │    long    │ long  │
├─────────────┼────────────┼───────┤
│           1 │          2 │   320 │
│           2 │          1 │    80 │
├─────────────┴────────────┴───────┤
│ 2 rows                           │
└──────────────────────────────────┘
```

[DuckDB](https://duckdb.org/) is another engine that runs on your computer. The option `-t` selects the engine. On the first run, Wvlet downloads a DuckDB driver of about 80 MB. If you installed Wvlet with npm, [install the DuckDB library](../../usage/install.md#npm) first:

```bash
wvlet run -t duckdb -f report.wv
```

```bash
┌─────────────┬────────────┬───────┐
│ customer_id │ num_orders │ total │
│    long     │    long    │ long  │
├─────────────┼────────────┼───────┤
│           1 │          2 │   320 │
│           2 │          1 │    80 │
├─────────────┴────────────┴───────┤
│ 2 rows                           │
└──────────────────────────────────┘
```

The file didn't change, and the result is the same.

## SQL for Each Engine

DuckDB doesn't read Wvlet. Like most databases, it reads SQL, so Wvlet translates the query. `wvlet compile` prints the translation without running it. The data in a company database is in tables and not in files on your computer, so this query reads a table:

```wvlet title="table_report.wv"
from orders
group by customer_id
agg
  order_id.count_approx_distinct as num_orders,
  amount.sum as total
order by total desc
```

```bash
wvlet compile -t duckdb -f table_report.wv
```

```sql
select
  customer_id,
  approx_count_distinct(order_id) as num_orders,
  sum(amount) as total
from orders
group by customer_id
order by total desc
```

[Trino](https://trino.io/) is an engine that runs on many computers. You can print the SQL for Trino without having a Trino server:

```bash
wvlet compile -t trino -f table_report.wv
```

```sql
select
  customer_id,
  approx_distinct(order_id) as num_orders,
  sum(amount) as total
from orders
group by customer_id
order by total desc
```

The two engines have different names for the same function, and Wvlet wrote the right one for each. You only have to know the Wvlet name.

The SQL is also useful when another tool needs it. You can copy it into any program that runs queries on that database.

## Profiles

A *profile* says how to connect to a database. An engine on another computer needs an address and usually a password. Put them in the file `.wvlet/profiles.json` of your home folder. The next profile connects to a Trino server. Replace the host, the catalog, and the schema with those of your server:

```json title="~/.wvlet/profiles.json"
{
  "profiles": [
    {
      "name": "dev",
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
    }
  ]
}
```

`${TRINO_USER}` and `${TRINO_PASSWORD}` stand for *environment variables*, which are values that you set in the terminal, for example with `export TRINO_USER=...`. Leave these two lines as they are and set both variables, so that the password isn't in the file. Each entry in the list `connectors` describes one connector.

Wvlet connects with HTTPS on port 443. If your server uses another port, add a line such as `"port": 8443`. A Trino server on your own computer often uses HTTP on port 8080. For such a server, add `"port": 8080` and `"useHttps": false`, and remove the line `password`, because Wvlet sends a password only with HTTPS.

Suppose the table `orders` on the Trino server has the same three rows as `data/orders.csv`:

| order_id | customer_id | amount |
|---|---|---|
| a1 | 1 | 120 |
| a2 | 2 | 80 |
| a3 | 1 | 200 |

The option `-p` selects the profile. The query then runs on the Trino server and reads its table `orders`:

```bash
wvlet run -p dev -f table_report.wv
```

```bash
┌─────────────┬────────────┬───────┐
│ customer_id │ num_orders │ total │
│    long     │    long    │ long  │
├─────────────┼────────────┼───────┤
│           1 │          2 │   320 │
│           2 │          1 │    80 │
├─────────────┴────────────┴───────┤
│ 2 rows                           │
└──────────────────────────────────┘
```

## Differences Between Engines

An operator means the same on every engine, but some engines can't run every operator. When you move a query, check these points:

- **Table names.** A file path works on the Wvlet engine and on DuckDB. A database has its own table names.
- **Operators.** Some operators, such as the ones for full-text search, run only on the Wvlet engine. [Run Wvlet Anywhere](../../engines/index.md#what-can-differ-between-engines) lists the differences.
- **Functions.** The [Standard Library](../../syntax/stdlib.md) page lists the engines that each function runs on.
- **Order of rows.** Without an `order by`, two engines can return the same rows in a different order.

The tests from [Chapter 12](../writing-tests/logic-and-data.md) help here. Run them on the new engine to check that the facts they state are still true.

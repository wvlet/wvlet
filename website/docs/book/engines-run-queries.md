---
description: "Run one Wvlet query on several engines: the built-in engine, DuckDB, Trino, or Snowflake. See the SQL that Wvlet writes for each one, and what to check when you move a query."
sidebar_label: 16. One Query Runs on Many Engines
title: One Query Runs on Many Engines
---

# One Query Runs on Many Engines

What if your data is already in a database of your company? You don't have to copy it, and you don't have to write the query again. *A query says what the result is, and an engine computes it. You can choose another engine without changing the steps of the query.*

Open a terminal, create an empty folder, and create a folder `data` inside it.

## Run the Same File on Two Engines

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

[DuckDB](https://duckdb.org/) is another engine that runs on your computer. The option `-t` selects the engine. On the first run, Wvlet downloads a DuckDB driver of about 80 MB:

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

## Wvlet Writes the SQL for Each Engine

DuckDB doesn't read Wvlet. Like most databases, it reads SQL, so Wvlet translates the query. `wvlet compile` prints the translation without running it. A database has tables and not files, so this query reads a table:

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

## A Profile Says How to Connect

An engine on another computer needs an address and a password. You put them in a *profile*, in the file `.wvlet/profiles.json` of your home folder. This one connects to a Trino server. The example shows the form, so replace the values with those of your server:

```json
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

`${TRINO_PASSWORD}` reads the password from an environment variable, so the password isn't in the file. A *connector* is one entry in the list, and it describes one database.

The option `-p` selects the profile. The query then runs on the Trino server and reads its table `orders`:

```wvlet
-- wvlet run -p dev -f table_report.wv
from orders
group by customer_id
agg
  order_id.count_approx_distinct as num_orders,
  amount.sum as total
order by total desc
```

## A Query Can Read Two Databases

A profile can list several connectors, and one query can read tables from more than one of them. Suppose the names of your customers are in a CSV file on your computer, and the orders are in Trino. Write the name of the connector before the table:

```wvlet
from trino.orders as o
join 'data/customers.csv' as c on o.customer_id = c.customer_id
group by c.city
agg o.amount.sum as total
```

This is called a *federated query*. Wvlet runs a part of it on each engine and combines the results, and you write it like any other join. The rows from another computer have to travel over the network, so filter large tables first. [Federated Queries](../usage/federated-queries.md) shows how to set one up, and how to see which engine runs which part.

## Check the Differences Between Engines

The operators work the same way on each engine, but the engines differ in what they offer. When you move a query, check these points:

- **Table names.** A file path works on the Wvlet engine and on DuckDB. A database has its own table names.
- **Functions.** The [Standard Library](../syntax/stdlib.md) page lists the engines that each function runs on.
- **Order of rows.** Without an `order by`, two engines can return the same rows in a different order.

The tests from [Chapter 12](./tests-check-one-line.md) help here. Run them on the new engine, and they show whether the results are still right.

## Summary

A query says what the result is, and an engine computes it:

- `wvlet run` uses the Wvlet engine, and `-t duckdb` runs the same file on DuckDB.
- `wvlet compile -t` prints the SQL for an engine without running it.
- A profile holds the address of a database, and `-p` selects the profile.
- A federated query reads tables from more than one engine.

[Run Wvlet Anywhere](../engines/index.md) covers all the engines and their setup.

You have now read about every part of the language that this book covers. In [Chapter 17](./final-project.md), you use them together.

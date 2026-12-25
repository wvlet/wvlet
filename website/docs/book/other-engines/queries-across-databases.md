---
description: "Join a database table with a file on your computer in one Wvlet query."
sidebar_label: "16.2 Queries Across Databases"
title: "Queries Across Databases"
---

# Queries Across Databases

A profile can list several connectors, and one query can read tables from more than one of them. Suppose the orders are in the Trino table `orders` from the previous section, and a file on your computer has the city of each customer:

```csv title="data/customers.csv"
customer_id,city
1,Tokyo
2,Paris
```

Write the name of the connector before the table:

```wvlet title="city_totals.wv"
from trino.orders as o
join 'data/customers.csv' as c on o.customer_id = c.customer_id
group by c.city
agg o.amount.sum as total
order by total desc
```

Run it with the profile that has the connector `trino`:

```bash
wvlet run -p dev -f city_totals.wv
```

```bash
┌────────┬───────┐
│  city  │ total │
│ string │ long  │
├────────┼───────┤
│ Tokyo  │   320 │
│ Paris  │    80 │
├────────┴───────┤
│ 2 rows         │
└────────────────┘
```

This is called a *federated query*. You write it like any other join, and Wvlet decides which engine runs which part. It can send the rows of a small file to Trino as a part of the query, so check that you may share them. [The data boundary](../../usage/federated-queries.md#the-data-boundary) has the rules.

The npm package can't run federated queries. The rows from another computer have to travel over the network, so filter large tables first. [Federated Queries](../../usage/federated-queries.md) shows how to set one up, and how to see which engine runs which part.

## Summary

A query says what the result is, and an engine computes it:

- `wvlet run` uses the Wvlet engine, and `-t duckdb` runs the same file on DuckDB.
- `wvlet compile -t` prints the SQL for an engine without running it.
- A profile holds the address of a database, and `-p` selects the profile.
- A federated query reads tables from more than one engine.

[Run Wvlet Anywhere](../../engines/index.md) covers all the engines and their setup.

The queries in this chapter used operators that you already know. In [Chapter 17](../advanced-features/index.md), you meet operators for less common questions.

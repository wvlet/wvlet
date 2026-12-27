---
description: "Read two CSV files and find the problems in their rows."
sidebar_label: "13.1 Looking at the Data"
title: "Looking at the Data"
---

# Looking at the Data

Create the file of the customers:

```csv title="data/customers.csv"
customer_id,name,city
1,Ann,Oslo
2,Bob,Rome
3,Cy,Oslo
```

Then create the file of their orders:

```csv title="data/orders.csv"
order_id,customer_id,ordered_on,amount
a1,1,2026-01-05,120
a2,2,2026-01-17,80
a3,1,2026-02-03,200
a4,3,2026-02-11,
a5,2,2026-02-20,60
a5,2,2026-02-20,60
a6,9,2026-02-25,40
```

Before you write a query, read the file and look at its rows:

```bash
wvlet run "from 'data/orders.csv'"
```

```bash
┌──────────┬─────────────┬────────────┬────────┐
│ order_id │ customer_id │ ordered_on │ amount │
│  string  │    long     │   string   │  long  │
├──────────┼─────────────┼────────────┼────────┤
│ a1       │           1 │ 2026-01-05 │    120 │
│ a2       │           2 │ 2026-01-17 │     80 │
│ a3       │           1 │ 2026-02-03 │    200 │
│ a4       │           3 │ 2026-02-11 │        │
│ a5       │           2 │ 2026-02-20 │     60 │
│ a5       │           2 │ 2026-02-20 │     60 │
│ a6       │           9 │ 2026-02-25 │     40 │
├──────────┴─────────────┴────────────┴────────┤
│ 7 rows                                       │
└──────────────────────────────────────────────┘
```

You can see three problems in this table, which are common in real files:

- Order `a4` has no amount, so its `amount` is null.
- Order `a5` appears twice.
- `ordered_on` is a `string` and not a `date`, so you can't get the month from it yet.

There is a fourth one that is harder to see. You find it later in this chapter.

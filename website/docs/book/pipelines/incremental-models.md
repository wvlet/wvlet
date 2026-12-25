---
description: "Update a saved table from only the rows that changed since the last build."
sidebar_label: "14.3 Incremental Models"
title: "Incremental Models"
---

# Incremental Models

An incremental model processes only the changes. With `materialized: 'table'`, each build computes the whole table again. This is a waste when a large table gets a few new rows a day. Change the models `orders` and `daily_totals` to `incremental`:

```wvlet title="models.wv"
model city_totals with { materialized: 'table' } = {
  from orders
  group by city
  agg amount.sum as total
}

model daily_totals with { materialized: 'incremental' } = {
  from orders
  group by ordered_on
  agg _.count as num_orders, amount.sum as total
}

model orders with { materialized: 'incremental' } = {
  from 'data/orders.csv'
  select order_id, ordered_on::date as ordered_on, city, amount
}
```

The queries are the same. Only the configuration changed. Build the project once, so that Wvlet saves the tables in the new way:

```bash
wvlet build
```

Then add an order of the next day to the file. The last line of the file must end with a line break, so that the new order gets its own line:

```bash
echo "a4,2026-01-07,Rome,50" >> data/orders.csv
```

And build again:

```bash
wvlet build
```

```bash
  stage orders: success (attempts: 1), full (reads the file data/orders.csv)
  stage city_totals: success (attempts: 1)
  stage daily_totals: success (attempts: 1), incremental (1 change)
```

The word after the comma says how the build updated the table. A line without such a word is a model with `materialized: 'table'`, which every build computes again.

- `full` means that it computed the whole table. A file doesn't record what changed in it, so the build reads all of `orders.csv` and compares the result with the saved table.
- `incremental (1 change)` means that it changed only the rows that differ. One order was new, so `daily_totals` got one new row, and the build didn't add up the other days again.

You don't write how to update the table. The rule for an incremental model is that *the table has the same rows as a full build would have*. If Wvlet can't update a table from the changes, it computes the whole table.

## Summary

`wvlet build` saves the models that you mark, and it saves each model after the models that it reads:

- `with { materialized: 'table' }` marks a model as a table to save.
- Wvlet finds the order from the models that each query reads.
- `materialized: 'incremental'` updates a table from the changes, and the result is the same as that of a full build.
- When a model fails, the build skips the models that read it, and no table changes.

[Model Pipelines](../../syntax/model-pipelines.md) covers the other options, such as building only some of the models or saving to another place.

A build runs when you type the command. In [Chapter 15](../flows/index.md), you run steps on a schedule, and decide what happens when one fails.

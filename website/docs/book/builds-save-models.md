---
description: "Build Wvlet models into tables: mark the models to save, run wvlet build to write them in the right order, and use incremental models to process only the rows that changed."
sidebar_label: 14. A Build Saves Models in Order
title: A Build Saves Models in Order
---

# A Build Saves Models in Order

In [Chapter 9](./names-stand-for-queries.md), you learned that a model runs its query at each read. What do you do when that takes too long? You can save each result with `save to`, but then you have to save the tables again, in the right order, whenever the data changes. *A build does this for you. `wvlet build` saves the models that you mark as tables, and it saves each model after the models that it reads.*

Open a terminal, create an empty folder, and create a folder `data` inside it.

## Mark the Models to Save

Create a data file with three orders:

```csv title="data/orders.csv"
order_id,ordered_on,city,amount
a1,2026-01-05,Oslo,120
a2,2026-01-05,Rome,80
a3,2026-01-06,Oslo,200
```

Then define three models. The first one reads the file, and the other two read the first one:

```wvlet title="models.wv"
model city_totals with { materialized: 'table' } = {
  from orders
  group by city
  agg amount.sum as total
}

model daily_totals with { materialized: 'table' } = {
  from orders
  group by ordered_on
  agg _.count as num_orders, amount.sum as total
}

model orders with { materialized: 'table' } = {
  from 'data/orders.csv'
  select order_id, ordered_on::date as ordered_on, city, amount
}
```

The part in braces after `with` configures the model. `materialized: 'table'` marks it as a table to save. To *materialize* a model means to save its result.

## A Build Finds the Order by Itself

Run the build in the folder of the project:

```bash
wvlet build
```

```bash
flow build (run: 01manwk8c18er1d4hz5rvv1r9k):
  stage orders: success (attempts: 1)
  stage city_totals: success (attempts: 1)
  stage daily_totals: success (attempts: 1)
```

The output has a line for each table, which it calls a *stage*. The ID after `run` differs each time.

The build saved `orders` first, although it is the last model in the file. The other two models read `orders`, so they can't be saved before it. You didn't write this order anywhere. Wvlet gets it from the names after `from`.

The order of the models in a file therefore doesn't matter, and neither does the file that each one is in. When you add a model, the next build puts it in the right place.

## Read the Tables of a Build

A build puts its tables in a database in the folder `target/lstore/main`. Open it as in [Chapter 11](./where-tables-live.md):

```wvlet title="read_totals.wv"
import database 'target/lstore/main' as built

from built.daily_totals
order by ordered_on
```

```bash
wvlet run -f read_totals.wv
```

```bash
┌────────────┬────────────┬───────┐
│ ordered_on │ num_orders │ total │
│    date    │    long    │ long  │
├────────────┼────────────┼───────┤
│ 2026-01-05 │          2 │   200 │
│ 2026-01-06 │          1 │   200 │
├────────────┴────────────┴───────┤
│ 2 rows                          │
└─────────────────────────────────┘
```

`as built` gives the database a shorter name for this query.

The name decides what you read. `from built.daily_totals` returns the rows of the last build. `from daily_totals` without the database name still runs the query of the model on the current data.

The folder `target` is for files that a command can create again. You can delete it, and the next build writes all the tables. For tables that you can't compute again, use a database in another folder.

## An Incremental Model Processes Only the Changes

With `materialized: 'table'`, each build computes the whole table again. This is a waste when a large table gets a few new rows a day. Change the models `orders` and `daily_totals` to `incremental`:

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

Then add an order of the next day to the file:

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

The word after the comma says how the build updated the table:

- `full` means that it computed the whole table. A file doesn't record what changed in it, so the build reads all of `orders.csv` and compares the result with the saved table.
- `incremental (1 change)` means that it changed only the rows that differ. One order was new, so `daily_totals` got one new row, and the build didn't add up the other days again.

You don't write how to update the table. The rule for an incremental model is that *the table has the same rows as a full build would have*. If Wvlet can't update a table from the changes, it computes the whole table.

## A Failed Build Changes No Table

Add a file with two more models. The first one has a mistake, because an amount can't be a date:

```wvlet title="broken.wv"
model wrong_dates with { materialized: 'table' } = {
  from orders
  select amount::date as paid_on
}

model num_dates with { materialized: 'table' } = {
  from wrong_dates
  agg _.count as num_rows
}
```

```bash
wvlet build
```

```bash
  stage wrong_dates: failed (attempts: 1): Could not convert '120' to date
  stage num_dates: skipped (attempts: 0)
```

The build skips `num_dates`, because the table that it reads is missing. It still tries the models that don't read `wrong_dates`, so you see all the mistakes in one run.

None of the tables changes when a build fails, including the ones with the word `success`. A build makes all its new tables visible together at the end. If you read the tables after a failed build, you therefore get the tables of the last good build, and they all belong to the same run.

Delete `broken.wv`, and the next build succeeds again:

```bash
rm broken.wv
wvlet build
```

## Summary

`wvlet build` saves the models that you mark, and it saves each model after the models that it reads:

- `with { materialized: 'table' }` marks a model as a table to save.
- Wvlet finds the order from the names after `from`.
- `materialized: 'incremental'` updates a table from the changes, and the result is the same as that of a full build.
- When a model fails, the build skips the models that read it, and no table changes.

[Model Pipelines](../syntax/model-pipelines.md) covers the other options, such as building only some of the models or saving to another place.

A build runs when you type the command. In [Chapter 15](./flows-handle-time-and-failure.md), you run steps on a schedule, and decide what happens when one fails.

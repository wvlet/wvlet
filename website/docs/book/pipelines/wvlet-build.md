---
description: "Run wvlet build to save models in order, read the saved tables, and see what happens when a model fails."
sidebar_label: "14.2 wvlet build"
title: "wvlet build"
---

# `wvlet build`

A build finds the order of the models by itself. Run the build in the folder of the project:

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

The build saved `orders` first, although it is the last model in the file. The other two models read `orders`, so they can't be saved before it. You didn't write this order anywhere. Wvlet gets it from the names of the models that each query reads, for example after `from` or `join`.

The order of the models in a file therefore doesn't matter, and neither does the file that each one is in. When you add a model, the next build puts it in the right place.

## Reading the Tables

A build puts its tables in a database in the folder `target/lstore/main`. Open it as in [Chapter 11](../storing-tables/databases.md):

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

The folder `target` is for files that a command can create again. You can delete it, and the next build writes all the tables again. You lose only the list of past builds. For tables that you can't compute again, use a database in another folder.

## Failed Builds

A failed build changes no table. Add a file with two more models. The first one has a mistake, because an amount can't be a date:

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

The build skips `num_dates`, because the table that it reads is missing. It still tries the models that don't read `wrong_dates`, so one run can show several mistakes. A mistake in a skipped model stays hidden until the model runs. The output also has a line with `success` for each of the three other models.

The tables of those three models don't change either, because a build makes all its new tables visible together at the end. If you read the tables after a failed build, you therefore get the tables of the last good build, and they all belong to the same run.

Delete `broken.wv`, and the next build succeeds again:

```bash
rm broken.wv
wvlet build
```

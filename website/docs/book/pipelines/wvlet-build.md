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
build (run: 01maq3m8sf2ctangnzvdmp4y1n) in target/lstore:
  main.orders        3 rows  331ms
  main.city_totals   2 rows  312ms
  main.daily_totals  2 rows  350ms
Built 3 models in 2.11s
```

The output has a line for each table, with its number of rows and the time that it took. `main` is the group of tables, called a *schema*, that a build uses by default. The ID after `run` and the times differ each time.

The build saved `orders` first, although it is the last model in the file. The other two models read `orders`, so they can't be saved before it. You didn't write this order anywhere. Wvlet gets it from the names of the models that each query reads, for example after `from` or `join`.

The order of the models in a file therefore doesn't matter, and neither does the file that each one is in. When you add a model, the next build puts it in the right place.

## Reading the Tables

After a build, a query on a model reads its saved table:

```bash
wvlet run "from daily_totals order by ordered_on"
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

Before the rows, a line such as `Read built table daily_totals (built 6 s ago)` says that they come from the last build. If you change a model after the build, a query runs the changed model instead, until you build again. To run the queries of all the models on the current data, add `--inline`:

```bash
wvlet run --inline "from daily_totals order by ordered_on"
```

The tables are in a database in the folder `target/lstore/main`, which you can also open as in [Chapter 11](../storing-tables/databases.md).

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
  wrong_dates: failed: Could not convert '120' to date
    See its SQL: wvlet build --dry-run --sql -s wrong_dates
  skipped: num_dates
Build failed: 3 of 5 models built in 2.30s
Nothing was published: the tables are those of the last successful build
```

The build skips `num_dates`, because the table that it reads is missing. It still tries the models that don't read `wrong_dates`, so one run can show several mistakes. A mistake in a skipped model stays hidden until the model runs. The output also has a line for each of the three other models.

The tables of those three models don't change either, because a build makes all its new tables visible together at the end. If you read the tables after a failed build, you therefore get the tables of the last good build, and they all belong to the same run.

Delete `broken.wv`, and the next build succeeds again:

```bash
rm broken.wv
wvlet build
```

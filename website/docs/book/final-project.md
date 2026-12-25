---
description: "Final project: turn raw JSON orders and a CSV price list into a daily report with Wvlet models, tests, an incremental build, and a scheduled flow."
sidebar_label: "17. Final Project: From Raw Files to a Daily Report"
title: "Final Project: From Raw Files to a Daily Report"
---

# Final Project: From Raw Files to a Daily Report

How do the parts of this book fit together? In this project, you build a report that updates itself. A shop writes its orders to a file, and each morning you want to know how much it sold on the day before, and how that compares with the day before that. *Start with models that you can test, then save them with a build, and add a schedule at the end.*

Create an empty folder for the project, and a folder `raw` inside it. Run every command in the project folder.

## Look at the Raw Files

The price list is a CSV file:

```csv title="raw/products.csv"
item,price
pen,2
ink,5
pad,3
```

The orders are in a JSON file, with one order on each line. An order has a list of lines, and each line has an item and a quantity:

```json title="raw/orders.jsonl"
{"order_id":"a1","ordered_on":"2026-01-05","lines":[{"item":"pen","qty":10},{"item":"pad","qty":4}]}
{"order_id":"a2","ordered_on":"2026-01-05","lines":[{"item":"ink","qty":2}]}
{"order_id":"a3","ordered_on":"2026-01-06","lines":[{"item":"pad","qty":6},{"item":"ink","qty":1}]}
```

Check the types before you write a query:

```bash
wvlet run "from 'raw/orders.jsonl' describe"
```

```bash
│ order_id    │ string                              │
│ ordered_on  │ string                              │
│ lines       │ array(record(item:string,qty:long)) │
```

Two things need work. `ordered_on` is a `string`, and `lines` is an array of structs. A struct is called `record` here.

## Get One Row for Each Order Line

The price depends on the item, so the first model returns a row for each item of an order. It uses `unnest` from [Chapter 8](./values-in-values.md), and a `left join` from [Chapter 7](./joins-pair-rows.md):

```wvlet title="models.wv"
model order_lines with { materialized: 'incremental' } = {
  from 'raw/orders.jsonl' as o
  cross join unnest(lines) as t(line)
  left join 'raw/products.csv' as p on line.item = p.item
  select
    o.order_id,
    o.ordered_on::date as ordered_on,
    line.item as item,
    line.qty as qty,
    line.qty * p.price as revenue
}
```

The `left join` keeps an order line when its item isn't in the price list. Its `revenue` is then null, because a calculation with null returns null.

## Test the Lines

You learned in [Chapter 13](./sales-report-project.md) that a join can lose rows without an error. Test for the two mistakes that are likely here, which are a wrong number of rows and an item without a price:

```wvlet title="lines_test.wv"
from order_lines
test _.size should be 5

from order_lines
where revenue = null
test _.size should be 0
```

```bash
wvlet run -f lines_test.wv
```

```bash
[ok]: 5 was equal to 5 (lines_test.wv:2:13)
[ok]: 0 was equal to 0 (lines_test.wv:6:13)
```

The second test is important later. When the shop sells a new item, someone has to add its price, and this test tells you so.

## Add Up Each Day and Compare the Days

Add two models to `models.wv`, below the first one. `daily_sales` uses the groups of [Chapter 5](./groups-hold-rows.md), and `daily_report` uses the windows of [Chapter 6](./windows-keep-rows.md):

```wvlet title="models.wv"
model order_lines with { materialized: 'incremental' } = {
  from 'raw/orders.jsonl' as o
  cross join unnest(lines) as t(line)
  left join 'raw/products.csv' as p on line.item = p.item
  select
    o.order_id,
    o.ordered_on::date as ordered_on,
    line.item as item,
    line.qty as qty,
    line.qty * p.price as revenue
}

model daily_sales with { materialized: 'incremental' } = {
  from order_lines
  group by ordered_on
  agg
    order_id.count_distinct as num_orders,
    revenue.sum as revenue
}

model daily_report with { materialized: 'table' } = {
  from daily_sales
  add revenue.lag over (order by ordered_on) as previous
  add revenue - previous as change
}
```

An order with two items has two rows in `order_lines`. `_.count` would therefore count it twice. `count_distinct` counts the different order IDs.

```bash
wvlet run "from daily_report order by ordered_on"
```

```bash
┌────────────┬────────────┬─────────┬──────────┬────────┐
│ ordered_on │ num_orders │ revenue │ previous │ change │
│    date    │    long    │  long   │   long   │  long  │
├────────────┼────────────┼─────────┼──────────┼────────┤
│ 2026-01-05 │          2 │      42 │          │        │
│ 2026-01-06 │          1 │      23 │       42 │    -19 │
├────────────┴────────────┴─────────┴──────────┴────────┤
│ 2 rows                                                │
└───────────────────────────────────────────────────────┘
```

Check one day by hand. On January 5, the shop sold 10 pens for 20, 4 pads for 12, and 2 inks for 10. The sum is 42.

## Build the Tables

The three models have a `materialized` setting, so a build saves them, as in [Chapter 14](./builds-save-models.md):

```bash
wvlet build
```

```bash
  stage order_lines: success (attempts: 1), full (first build)
  stage daily_sales: success (attempts: 1), full (first build)
  stage daily_report: success (attempts: 1)
```

The next day, the shop adds an order to the file. This command does the same:

```bash
echo '{"order_id":"a4","ordered_on":"2026-01-07","lines":[{"item":"pen","qty":30}]}' >> raw/orders.jsonl
```

Build again:

```bash
wvlet build
```

```bash
  stage order_lines: success (attempts: 1), full (reads the file ./raw/orders.jsonl)
  stage daily_sales: success (attempts: 1), incremental (1 change)
  stage daily_report: success (attempts: 1)
```

The build added one row to `daily_sales` and didn't add up the other days again. Read the saved report:

```wvlet title="read_report.wv"
import database 'target/lstore/main' as built

from built.daily_report
order by ordered_on
```

```bash
wvlet run -f read_report.wv
```

```bash
┌────────────┬────────────┬─────────┬──────────┬────────┐
│ ordered_on │ num_orders │ revenue │ previous │ change │
│    date    │    long    │  long   │   long   │  long  │
├────────────┼────────────┼─────────┼──────────┼────────┤
│ 2026-01-05 │          2 │      42 │          │        │
│ 2026-01-06 │          1 │      23 │       42 │    -19 │
│ 2026-01-07 │          1 │      60 │       23 │     37 │
├────────────┴────────────┴─────────┴──────────┴────────┤
│ 3 rows                                                │
└───────────────────────────────────────────────────────┘
```

## Write the Report Every Night

The last step is a flow, as in [Chapter 15](./flows-handle-time-and-failure.md). It reads the models and writes the report to a file that a spreadsheet can open. Flows are experimental, so their syntax can change:

```wvlet title="nightly.wv"
flow nightly with {
  schedule: cron('0 2 * * *')
  timezone: 'UTC'
} = {
  stage lines with {
    retries: 3
    retry_delay: 1s
  } = from order_lines
  stage report =
    from daily_report | order by ordered_on | save to 'daily_report.csv'
    depends on lines
}
```

The stage `lines` reads the raw files, and tries again if a file isn't there yet. `depends on lines` makes `report` wait for it, although `report` doesn't read `lines`.

You don't have to wait for the night to try it:

```bash
wvlet flow run nightly
```

```bash
  stage lines: success (attempts: 1)
  stage report: success (attempts: 1)
```

```bash
cat daily_report.csv
```

```bash
ordered_on,num_orders,revenue,previous,change
2026-01-05,2,42,,
2026-01-06,1,23,42,-19
2026-01-07,1,60,23,37
```

To run the flow every night at 2:00, keep `wvlet flow scheduler` running in the project folder.

## Improve the Project

The report works, and you can take it further on your own:

- Add an order with an item that has no price, and run the test again. Then decide what the report should show for it.
- Add a `category` to the price list, and report the revenue of each category.
- Add a stage that runs when `lines` fails, so that you find out about a missing file.
- Run the tests on DuckDB with `-t duckdb`.

## Summary

You built a report from raw files to a schedule, one part at a time:

- Models turned nested orders into rows, days, and a comparison of the days.
- Tests checked the number of rows and the prices.
- A build saved the tables, and it updated `daily_sales` from one new row.
- A flow writes the report every night.

You have reached the end of the book. When you need an operator or an option that the book didn't cover, start from the [Syntax](../syntax/index.md) page. If you use an AI agent to write queries, give it the page [For AI Agents](../for-ai-agents.md).

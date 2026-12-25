---
description: "Write the report to a file every night with a flow."
sidebar_label: "18.5 Writing the Report Every Night"
title: "Writing the Report Every Night"
---

# Writing the Report Every Night

The last step is a flow, as in [Chapter 15](../flows/index.md). It runs the queries of the models on the raw files, and writes the report to a file that a spreadsheet can open. It doesn't read or change the tables of the build, so run `wvlet build` when you want to update those. Flows are experimental, so their syntax can change. The npm package of Wvlet can't run them, so use one of the other packages from [Installation](../../usage/install.md). Create the flow:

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

To run the flow every night at 2:00 UTC, keep `wvlet flow scheduler` running in the project folder.

## Improving the Project

The report works, and you can take it further on your own:

- Add an order with one item that has no price. Change the expected number of rows to 7, and run the tests again. The second test fails. Then decide what the report should show for such an item.
- Add a `category` to the price list, and report the revenue of each category.
- Add a stage that runs when `lines` fails, so that you find out about a missing file.
- Run the tests on DuckDB with `-t duckdb`.

## Summary

You built a report from raw files to a schedule, one part at a time:

- Models turned nested orders into rows, days, and a comparison of the days.
- Tests checked the number of rows and the prices.
- A build saved the tables, and it updated `daily_sales` from one new row.
- A flow writes the report every night.

You have reached the end of the book. When you need an operator or an option that the book didn't cover, start from the [Syntax](../../syntax/index.md) page. If you use an AI agent to write queries, give it the page [For AI Agents](../../for-ai-agents.md).

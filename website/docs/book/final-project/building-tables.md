---
description: "Save the models as tables, and update them after a new order."
sidebar_label: "18.4 Building the Tables"
title: "Building the Tables"
---

# Building the Tables

The three models have a `materialized` setting, so a build saves them, as in [Chapter 14](../pipelines/index.md):

```bash
wvlet build
```

```bash
  stage order_lines: success (attempts: 1), full (first build)
  stage daily_sales: success (attempts: 1), full (first build)
  stage daily_report: success (attempts: 1)
```

The next day, the shop adds an order to the file. Add it with the command below. The last line of the file must end with a line break, so that the new order gets its own line:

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

The build added one row to `daily_sales` and didn't add up the other days again. The model `order_lines` now returns six rows, so change the 5 in `lines_test.wv` to 6 and run the test again.

Read the saved report:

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

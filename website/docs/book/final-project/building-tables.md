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
build (run: 01maq3n3tjap8yj22p53nq4fm9) in target/lstore:
  main.order_lines   5 rows  317ms  full (first build)
  main.daily_sales   2 rows   88ms  full (first build)
  main.daily_report  2 rows   62ms
Built 3 models in 2.29s. Tests: 2 passed
```

A build also runs the tests that read its models, here the two in `lines_test.wv`.

The next day, the shop adds an order to the file. Add it with the command below. The last line of the file must end with a line break, so that the new order gets its own line:

```bash
echo '{"order_id":"a4","ordered_on":"2026-01-07","lines":[{"item":"pen","qty":30}]}' >> raw/orders.jsonl
```

The model `order_lines` now returns six rows, so change the 5 in `lines_test.wv` to 6. Otherwise the test fails, and the build changes no table. Then build again:

```bash
wvlet build
```

```bash
  main.order_lines   6 rows  564ms  full (reads the file ./raw/orders.jsonl)
  main.daily_sales   3 rows   91ms  incremental (1 change)
  main.daily_report  3 rows   60ms
```

The build added one row to `daily_sales` and didn't add up the other days again.

Read the saved report:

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
│ 2026-01-07 │          1 │      60 │       23 │     37 │
├────────────┴────────────┴─────────┴──────────┴────────┤
│ 3 rows                                                │
└───────────────────────────────────────────────────────┘
```

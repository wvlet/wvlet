---
description: "Retry a stage that can fail for a short time, or run another stage after a failure."
sidebar_label: "15.2 Handling Failures"
title: "Handling Failures"
---

# Handling Failures

A stage can try again after a failure, or another stage can run in its place. Use the same folder as in the previous section, because one example reads its file `data/orders.csv`.

## Retries

Some failures disappear after a while. A file arrives a few seconds late, or a database on the network doesn't answer once. For these, tell the stage to try again:

```wvlet title="late.wv"
flow late_report = {
  stage orders with {
    retries: 2
    retry_delay: 1s
  } = from 'data/late_orders.csv'
  stage totals = from orders | group by city | agg amount.sum as total
}
```

`retries: 2` allows two more attempts after the first one, and `retry_delay: 1s` waits one second before the next attempt. The wait gets longer after each failure. The file never arrives in this example, so all three attempts fail:

```bash
wvlet flow run late_report
```

```bash
  stage orders: failed (attempts: 3): No such file: ./data/late_orders.csv
  stage totals: skipped (attempts: 0)
```

A retry doesn't help when the query itself is wrong, because the next attempt fails in the same way.

## Another Stage After a Failure

If the file is still missing after all the attempts, you may prefer an older file to no report. `if orders.failed` gives a stage another rule, and the stage runs only when `orders` has failed:

```wvlet title="late.wv"
flow late_report = {
  stage orders with {
    retries: 2
    retry_delay: 1s
  } = from 'data/late_orders.csv'
  stage totals = from orders | group by city | agg amount.sum as total
  stage old_totals if orders.failed =
    from 'data/orders.csv' | group by city | agg amount.sum as total
}
```

```bash
wvlet flow run late_report
```

```bash
  stage orders: failed (attempts: 3): No such file: ./data/late_orders.csv
  stage totals: skipped (attempts: 0)
  stage old_totals: success (attempts: 1)
```

When `orders` succeeds, the opposite happens. `totals` runs, and the flow skips `old_totals`.

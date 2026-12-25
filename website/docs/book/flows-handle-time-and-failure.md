---
description: "Wvlet flows run steps in order, retry a step that fails, run another step instead, and start on a schedule. Flows are experimental."
sidebar_label: 15. A Flow Handles Time and Failure
title: A Flow Handles Time and Failure
---

# A Flow Handles Time and Failure

What happens to a report when the data file is late, or when nobody is there to run the command? The query is right, but the result is missing. *A flow is a list of steps with rules about when each one runs. The rules cover the order, the time, and what to do after a failure.*

:::info Experimental
Flows are experimental, and their syntax can still change. [Flows and Stages](../syntax/flow.md) describes the current state.
:::

Open a terminal, create an empty folder, and create a folder `data` inside it. Don't put a file in `data` yet.

## A Flow Runs Stages in Order

A *flow* has a name and a list of *stages*. Each stage is a query. A `|` separates the operators when they are on one line:

```wvlet title="report.wv"
flow city_report = {
  stage orders = from 'data/orders.csv'
  stage totals = from orders | group by city | agg amount.sum as total
  stage report = from totals | order by city | save to 'report.csv'
}
```

The stage `totals` reads the stage `orders`, so it runs after `orders`. This is the same rule as for models in a build.

Run the flow. The file `data/orders.csv` doesn't exist, so the first stage fails:

```bash
wvlet flow run city_report
```

```bash
flow city_report (run: 01manwkct442kyffwkgtg3h4rz):
  stage orders: failed (attempts: 1): No such file: data/orders.csv
  stage totals: skipped (attempts: 0)
  stage report: skipped (attempts: 0)
```

By default, a stage runs only if every stage that it reads succeeded. The other two stages have no table to read, so the flow skips them.

Create the file, and run the flow again:

```csv title="data/orders.csv"
order_id,city,amount
a1,Oslo,120
a2,Rome,80
a3,Oslo,200
```

```bash
wvlet flow run city_report
```

```bash
  stage orders: success (attempts: 1)
  stage totals: success (attempts: 1)
  stage report: success (attempts: 1)
```

The last stage wrote the file `report.csv`:

```bash
cat report.csv
```

```bash
city,total
Oslo,320
Rome,80
```

## Retry a Stage That Can Fail for a Short Time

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
  stage orders: failed (attempts: 3): No such file: data/late_orders.csv
  stage totals: skipped (attempts: 0)
```

A retry doesn't help when the query itself is wrong, because the next attempt fails in the same way.

## Run Another Stage After a Failure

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
  stage orders: failed (attempts: 3): No such file: data/late_orders.csv
  stage totals: skipped (attempts: 0)
  stage old_totals: success (attempts: 1)
```

When `orders` succeeds, the opposite happens. `totals` runs, and the flow skips `old_totals`.

## Run a Flow on a Schedule

A flow can also say when it runs. This one has a schedule:

```wvlet title="scheduled.wv"
flow scheduled_report with {
  schedule: cron('* * * * *')
  timezone: 'UTC'
} = {
  stage orders = from 'data/orders.csv'
  stage report = from orders | agg amount.sum as total | save to 'total.csv'
}
```

The text in `cron` has five fields, which are the minute, the hour, the day of the month, the month, and the day of the week. A `*` stands for every value, so this flow runs every minute. That is useful only for a test. For a run at 2:00 every night, write `cron('0 2 * * *')`.

A schedule doesn't start by itself. A program has to run and check the time. `wvlet flow scheduler` is that program, and it runs until you stop it. With `--once`, it checks the schedules one time, runs the flows that are due in this minute, and ends:

```bash
wvlet flow scheduler --once
```

```bash
Triggered 1 scheduled flow(s)
```

## Look Up Past Runs

When a flow runs at night, you find out about a failure later. Wvlet records every run, with the newest at the top:

```bash
wvlet flow session list
```

```bash
01manwqd3v5n8x2k7r9f0c6bta   scheduled_report         success    started: 2026-12-25T06:14:02.913Z (412ms)
01manwq8e1h4j6m3p5s7t9w2yz   late_report              failed     started: 2026-12-25T06:13:57.640Z (3498ms)
01manwq1b7d2f4g6h8k0n3q5rs   late_report              failed     started: 2026-12-25T06:13:50.128Z (3476ms)
01manwpx9c3e5g7j1m2p4r6t8v   city_report              success    started: 2026-12-25T06:13:46.371Z (655ms)
01manwpt2a4c6e8g0j3m5q7s9w   city_report              failed     started: 2026-12-25T06:13:42.057Z (268ms)
```

To see the stages of one run, copy its ID and run `wvlet flow session show` with it.

## Choose Between a Model, a Build, and a Flow

| You want to | Use |
| --- | --- |
| Give a query a name | A model |
| Save the results of models as tables | `wvlet build` |
| Run steps on a schedule, retry them, or react to a failure | A flow |

A stage can read a model by its name. Keep the logic of your report in models, where you can test it, and use the flow for the time and the failures.

## Summary

A flow is a list of steps with rules about when each one runs:

- A stage is a query, and it runs after the stages that it reads.
- When a stage fails, the flow skips the stages that read it.
- `retries` tries a stage again, and `if orders.failed` runs a stage only after a failure.
- `schedule` says when a flow runs, and `wvlet flow scheduler` starts it at that time.
- `wvlet flow session list` shows past runs.

[Flows and Stages](../syntax/flow.md) covers more rules, such as waiting for data and sending a message after a failure.

So far, every query ran on your computer. In [Chapter 16](./engines-run-queries.md), you run a query on another engine.

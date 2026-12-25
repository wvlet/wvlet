---
description: "Run a flow at a fixed time, look up its past runs, and choose between a model, a build, and a flow."
sidebar_label: "15.3 Schedules"
title: "Schedules"
---

# Schedules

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

`timezone` says which clock the schedule uses. With `'UTC'`, 2:00 can be another hour where you live. Without `timezone`, the flow uses the time zone of the computer.

A schedule doesn't start by itself. A program has to run and check the time. `wvlet flow scheduler` is that program, and it runs until you stop it. With `--once`, it checks the schedules one time, runs the flows that are due in this minute, and ends:

```bash
wvlet flow scheduler --once
```

```bash
Triggered 1 scheduled flow(s)
```

## Past Runs

When a flow runs at night, you find out about a failure later. Wvlet records every run. This command lists them, with the newest at the top:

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

Both runs of `late_report` are `failed`, although `old_totals` succeeded in the second one. A run fails if one of its stages failed.

To see the stages of one run, copy its ID and run `wvlet flow session show` with it.

## Models, Builds, and Flows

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

[Flows and Stages](../../syntax/flow.md) covers more rules, such as waiting for data and sending a message after a failure.

So far, every query ran on the Wvlet engine. In [Chapter 16](../other-engines/index.md), you run a query on another engine.

---
description: "Wvlet flows run stage steps as a DAG with retries, timeouts, fallback stages, cron schedules, sensors that wait for data, activations, and run notifications, on the Wvlet engine, DuckDB, or Trino."
sidebar_label: Flows
title: Flows and Stages
---

import MovedAnchors from '@site/src/components/MovedAnchors';
import {flowAnchors} from '@site/src/components/MovedAnchors/pipelinesAnchors';

<MovedAnchors to="/docs/syntax/flow" anchors={flowAnchors} />

# Flows and Stages

A `flow` runs `stage` steps in dependency order, with retries, timeouts, schedules, and error handling. Use a flow when a pipeline needs more than building models: loading and appending data, waiting for files to land, branching when a step fails, calling a webhook, or running every night. Each stage names the stages it reads from or waits for, and the flow runs them as a directed acyclic graph (DAG).

Flows run on the Wvlet engine, DuckDB, and Trino. Two kinds of stages are still experimental: [activities](#invoking-activities-with-for-each) and [shell commands](#shell-commands-with-sh).

Every `wvlet` runs flows. The npm `wvlet` runs one stage at a time and leaves out some features; see [Flows on the npm wvlet](#npm-and-native).

```wvlet
flow my_pipeline = {
  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
  stage filtered = from src | where name = 'a'
}

run flow my_pipeline
```

```
┌──────────┬─────────┬──────────┬────────┐
│  stage   │  state  │ attempts │ error  │
│  string  │ string  │   long   │ string │
├──────────┼─────────┼──────────┼────────┤
│ src      │ success │        1 │        │
│ filtered │ success │        1 │        │
├──────────┴─────────┴──────────┴────────┤
│ 2 rows                                 │
└────────────────────────────────────────┘
```

`filtered` reads `src`, so it runs after `src` succeeds. `run flow` returns one row per stage with its state. Save the file and run it with `wvlet run -f <file>`.

A flow and a [model](data-models.md) answer different questions. A `model` defines **what** data to produce (a reusable data artifact), while a `stage` defines **when and how** to execute (an orchestration step with retries, triggers, and so on). See [Pipelines](pipelines.md) for how flows, models, and `wvlet build` fit together.

This page explains how stages depend on each other, how to run a flow, how to handle failures, how to schedule a flow, and the flow operators. The [Reference](#reference) at the end lists the grammar, every config key, and the stage states.

## Stages read other stages {#stage-definition}

A `stage` is a step within a flow. Its body is a query that uses the regular Wvlet operators, written on one line with `|` or across lines:

```wvlet
flow my_pipeline = {
  stage extract = from 'data.csv'
  stage transform = from extract | where active = true | select name, email
  stage load = from transform save to warehouse.customers
}
```

### Data dependencies

A stage that reads another stage with `from` depends on it: it runs only after its upstream stages succeed. A stage that reads only tables or literal rows runs immediately:

```wvlet
flow my_pipeline = {
  stage a = from source             -- runs immediately (literal source)
  stage b = from a | select *       -- runs when a succeeds
  stage c = from b | select *       -- runs when b succeeds
}
```

Stages that don't depend on each other run in parallel. Stages that wait for each other in a cycle, and two stages of the same name, are compile errors. Each successful stage is materialized as a run-scoped temporary table (`__wv_flow_<run_id>_<stage>`), so stage names never collide with real tables and concurrent runs do not interfere with each other.

### Merging stages

`merge` fans in multiple stages with union-all semantics. It takes no `on` condition: to join stages, use `from a | join b on a.id = b.id`. The merged stage runs after all of its sources succeed, and is skipped when any source fails:

```wvlet
flow my_pipeline = {
  stage source_a = from events_us | select user_id, event_time
  stage source_b = from events_eu | select user_id, event_time
  stage merged = merge source_a, source_b
  stage output = from merged | select user_id
}
```

Merge sources must be stages defined earlier in the same flow; referencing a plain table is a compile-time error. To include a regular table in a merge, wrap it in a stage first:

```wvlet
flow my_pipeline = {
  stage fresh = from [[1], [2]] as t(id)
  stage archived = from archive_table        -- wrap the table in a stage
  stage merged = merge fresh, archived
}
```

### Writing tables from a stage

A stage body can end with `save to <table>` or `append to <table>`. The stage then writes its rows to that table instead of a run-scoped stage table, so later stages read the table, not the stage. Add `depends on` to run a stage after other stages, for example to append to a table only after the stages that read it:

```wvlet
flow daily_events(cutoff: int) = {
  stage batch = from landing | where arrival_min <= cutoff
  stage known = from events | join batch on events.event_id = batch.event_id | select events.event_id
  stage fresh = from batch | left join known on batch.event_id = known.event_id | where known.event_id is null | select batch.event_id, batch.arrival_min
  stage publish = from fresh
    append to events
    depends on known
}
```

When a stage is retried, or its run is resumed, it runs again from the start. On the wvlet engine with an [L-Store database](../engines/wvlet-engine-lstore.md), its rows are still added once, in any table of such a database: if an earlier attempt had already committed them, the stage succeeds without running its query again. This holds for `append to` too, as long as the commit is within the database's retention period (7 days by default). A new run of the flow adds its rows again. On other engines, a stage that failed after its `append to` adds its rows twice when it is retried.

On the wvlet engine, `run flow` inside a [`transaction { … }` block](../engines/wvlet-engine-lstore.md#transactions) commits the stages' writes to the L-Store database together with the block. The run's own stage tables aren't part of the commit. A failed stage doesn't fail `run flow`, so check its summary in the block to publish nothing when a stage fails:

```wvlet
transaction {
  run flow daily_events(cutoff = 90)
  | where state != 'success'
  test _.size should be 0
}
```

## Run a flow {#running-flows}

Flow definitions are declarations: running a file that contains flows does not execute them. Flows are triggered explicitly with the `run flow` statement, the `wvlet flow` CLI, or a [schedule](#flow-scheduling).

### The run flow statement {#run-flow-statement}

`run flow <name>` executes a flow and produces a **flow-run summary** relation with one row per stage (`stage`, `state`, `attempts`, `error`). The summary can be piped through query operators or verified with test statements:

```wvlet
flow my_pipeline = {
  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
  stage filtered = from src | where name = 'a'
}

run flow my_pipeline
| where state = 'success'
test _.size should be 2
```

### Flow parameters {#flow-with-parameters}

Flows can accept parameters, similar to functions. A parameter can declare a default value, which is used when no argument is bound at run time:

```wvlet
flow customer_pipeline(segment: string, min_score: int = 0) = {
  stage entry = from users | where segment_id = segment and score >= min_score
  stage output = from entry | select name, email
}
```

A parameterized flow is run by passing arguments in the flow call, positionally or by name, with the `run flow` statement or the [`wvlet flow run`](#wvlet-flow-cli) CLI:

```wvlet
run flow customer_pipeline(segment = 'premium', min_score = 50)
```

- Unbound parameters take their declared defaults: `run flow customer_pipeline(segment = 'premium')` runs with `min_score = 0`.
- A missing required argument, an unknown argument name, or a mistyped literal is reported before any stage executes.
- Inside stage bodies, a parameter name shadows a column of the same name, so pick parameter names that do not collide with the columns you query. Table and stage names (`from`, `merge` sources, route targets, and `->` jump targets) are never treated as parameter references, and neither are names of functions, such as `date` in `date(ts)`, the parameters of a lambda inside its body, and a table name or alias in front of a column, such as `t` in `t.id`.
- Flow identity is by name only: `concurrency:` limits and cross-flow dependencies (`depends on X`, `if X.failed`) treat every run of a flow the same, regardless of the arguments it was run with.
- Don't pass secrets as arguments: they are kept with the run, so that it can be resumed. Lists of runs show `***` for an argument with a name such as `token` or `password`. See [the job history of a server](../usage/remote-server.md#job-history) for safer ways. *Not released yet: newer than 2026.12.3 (the `***`; in 2026.12.3, the secret is shown).*

### Run time: run_time and run_date {#run-time-run_time-and-run_date}

Every run also binds two implicit values that stage bodies can reference like parameters:

- `run_time`: the logical time of the run as a timestamp
- `run_date`: the same time as a `'yyyy-MM-dd'` string

For scheduler-triggered runs, the logical time is the **schedule fire time** (a `--catchup` run receives the fire time it missed, not the current time), so a daily flow can scope each run to its own window:

```wvlet
flow daily_sales with { schedule: cron('0 2 * * *') } = {
  stage src = from sales | where sales_date = run_date
  stage report = from src | group by region | agg amount.sum as total
}
```

Manual runs (`run flow`, `wvlet flow run`) bind the current time. A declared flow parameter named `run_time` or `run_date` takes precedence over the implicit binding.

### The wvlet flow CLI {#wvlet-flow-cli}

Flows can be managed from the command line:

```bash
# List flows defined in the working folder. Fails with the compile errors, if any
wvlet flow list -w ./pipelines

# Show the plan of a flow
wvlet flow show my_pipeline -w ./pipelines

# Run a flow and print its per-stage results (non-zero exit code when the flow fails)
wvlet flow run my_pipeline -w ./pipelines

# Run a parameterized flow with a flow call (the same syntax as the run flow statement)
wvlet flow run "customer_pipeline(segment = 'premium')" -w ./pipelines

# List recorded flow runs (most recent first)
wvlet flow session list -w ./pipelines

# Show the per-stage details of a recorded run
wvlet flow session show <run_id> -w ./pipelines
```

Without `-w`, `wvlet flow` commands use the nearest folder at or above the current folder that holds a `wvlet.json`, and the manifest's `target` sets the default catalog and schema of flow saves; see [Projects](model-pipelines.md#projects). `wvlet deploy` uploads a project's flows to a server as a revision, where they run on their schedules from the active revision; `wvlet project run <flow>` starts one run there, and a rollback switches the schedules back. See [Deploy a project to a server](model-pipelines.md#deploy).

To see how runs went, and to cancel, resume, or clean them up, see [Watch and manage runs](#watch-and-manage-runs).

## Handle failures

A stage can fail: a source is late, an API times out, a query hits bad data. Flows give you three tools, from the smallest to the largest scope: retry the stage, run another stage when it fails, and run another flow when the whole flow fails.

### Retry a stage {#stage-configuration}

A `with { }` block configures a stage. Configuration uses a `key: value` syntax with one item per line, and durations are typed literals such as `30s` and `5m` (see [Duration literals](#duration-literals)):

```wvlet
flow data_pipeline = {
  stage extract with {
    retries: 3
    timeout: 5m
    retry_delay: 1s
    backoff: 'exponential'
  } = from api_source

  stage load with {
    retries: 5
    timeout: 10m
    heartbeat: 30s
  } = from extract save to warehouse
}
```

A failed attempt retries after `retry_delay`, growing by the `backoff` strategy, until `retries` runs out. A denied permission, or a feature that the engine doesn't support, fails the stage at once. Every other error is retried, such as a missing file. `timeout:` bounds each attempt and cancels a running SQL statement server-side on expiry. See [Stage configuration](#stage-configuration-keys) for every key.

### Run a stage when another fails or finishes {#stage-triggers}

By default, stages run when their upstream data sources succeed (implicit via `from`). An `if` clause overrides this to handle errors or perform cleanup.

Use `if <stage>.failed` to define fallback stages that run when a stage fails after all retries:

```wvlet
flow resilient_pipeline = {
  stage primary with { retries: 3 } = from source
  stage fallback if primary.failed = from backup_source
}
```

Use `if <stage>.done` to define stages that run regardless of success or failure:

```wvlet
flow pipeline_with_cleanup = {
  stage process = from source | where name is not null
  stage cleanup if process.done = from logs save to archived_logs
}
```

A query stage that failed has no rows to read, so a stage that runs after its failure must read something else, as `cleanup` does here. A stage of [shell commands](#shell-commands-with-sh) keeps its rows when it fails.

Combine trigger conditions with `and` (higher precedence) and `or` (lower precedence). Use parentheses for explicit grouping:

```wvlet
flow complex_triggers = {
  stage a = from source
  stage b = from source
  stage c = from source

  -- Runs if either a or b fails
  stage alert if a.failed or b.failed = from source | select 'alert' as message

  -- Runs when both a and b are done
  stage summary if a.done and b.done = from source | select 'complete' as message

  -- Parentheses for explicit grouping
  stage d if a.failed or (b.done and c.done) = from source | select *
}
```

A stage whose upstream didn't succeed and whose trigger doesn't match is `skipped`. See [Trigger evaluation](#trigger-evaluation) for each state.

### Run another flow after this one {#flow-dependencies}

Use `depends on` to run a flow only when another flow has new results. The dependent flow runs if the upstream flow has succeeded since the dependent flow last ran. The upstream flow must be defined in the same project:

```wvlet
flow reporting depends on daily_etl = {
  stage generate = from warehouse | agg _.count as customers
  stage publish = from generate save to report
}
```

Use `if <flow_name>.failed` or `if <flow_name>.done` for error handling and cleanup at the flow level:

```wvlet
-- Recovery flow: runs when daily_etl fails
flow recovery if daily_etl.failed = {
  stage alert = from [['daily_etl failed']] as t(message)
  stage log = from alert append to failures
}

-- Cleanup flow: runs when daily_etl finishes (any state)
flow cleanup if daily_etl.done = {
  stage archive = from logs save to archived_logs
}
```

These dependencies don't start a flow. They are checked against the recorded runs when the flow is started, by a [schedule](#combined-schedule-and-dependency) or by hand. When a dependency isn't satisfied, the run is recorded as `skipped` and no stage runs.

`depends on X` needs two things:

- The last run of X succeeded. Runs of X that were skipped don't count, so an earlier success still does.
- That run ended after the last run of this flow started, so each success of X is used once. Skipped runs of this flow don't count. A failed run does: to retry it, [resume it](#watch-and-manage-runs) with `wvlet flow session resume <run_id>`, which doesn't check the dependency again.

[`wvlet flow backfill`](#backfill) needs only the first, so that it can run every window.

`if X.failed` and `if X.done` look at the latest recorded run of X.

### Bound the whole run and get notified {#run-notifications}

A flow-level `timeout:` bounds the whole run. When the deadline expires, in-flight stage attempts are stopped and every unfinished stage fails with a flow-timeout error, so the run is recorded as `failed` (not cancelled) and `on_failure:` hooks fire with the summary. A resumed run gets the full timeout budget again, measured from the resume start.

The `on_failure:`, `on_success:`, and `on_finish:` hooks deliver a **run summary** (one row per stage) to an [activation target](#delivering-results-with-activate) after the run reaches its terminal state, so operators hear about failures without polling `wvlet flow session list`:

```wvlet
flow nightly_etl with {
  schedule: cron('0 2 * * *')
  on_failure: activate('webhook', url = 'https://alerts.example.com/wvlet')
} = {
  stage extract = from source | select *
  stage load = from extract save to warehouse
}
```

Each row of the summary has these columns. The `run_*` columns are the same in every row of a run:

| Column | Type | Description |
|--------|------|-------------|
| `flow` | String | Name of the flow |
| `run_id` | String | Id of the run, as in `wvlet flow session show <run_id>` |
| `stage` | String | Name of the stage |
| `state` | String | [State](#stage-execution-model) of the stage |
| `attempts` | Integer | How often the stage was tried |
| `error` | String | Error message of a failed stage |
| `run_state` | String | State of the run: `success`, `failed`, or `cancelled` |
| `run_time` | Timestamp | [Run time](#run-time-run_time-and-run_date) of the run, such as the time of its schedule |
| `run_started_at` | Timestamp | When the run started |
| `run_finished_at` | Timestamp | When the run ended |

Times are in the `timezone:` of the flow.

The same targets as `activate` inside stages are available (`file`, `webhook`, and custom-registered sinks). A hook that fails to deliver is logged and never changes the result of the run.

## Schedule a flow {#flow-scheduling}

A flow's `with { }` block can set a cron schedule:

```wvlet
flow scheduled_flow with {
  schedule: cron('0 2 * * *')  -- 2 AM daily
  timezone: 'UTC'
  concurrency: 1               -- prevent overlapping runs
} = {
  stage extract = from source | select *
}
```

A flow can have both parameters and a configuration block:

```wvlet
flow parameterized_flow(segment: string) with {
  schedule: cron('0 0 * * *')
} = {
  stage entry = from users | where segment_id = segment
}
```

Schedules are evaluated by the scheduler daemon:

```bash
wvlet flow scheduler -w <dir>
```

The daemon evaluates the five-field cron expression of every scheduled flow in the working folder (in the flow's `timezone:`, defaulting to the system zone) and triggers due flows through the regular flow executor. Each run binds its fire time as [`run_time` and `run_date`](#run-time-run_time-and-run_date).

The two day fields work together as in cron:

- If both name days, as in `cron('0 3 1 * 1')`, the flow runs on each day that matches one of them: on the 1st, and on every Monday.
- If one of them starts with `*`, a day has to match both: `cron('0 3 */2 * 1')` runs on the Mondays that are odd days of the month. Up to version 2026.12.3, it ran on every odd day and on every Monday.

A step needs `*` or a range: `*/15` in the minute field is every 15 minutes, and `5-59/15` is minutes 5, 20, 35, and 50. `5/15` is an error, because cron programs read it differently. Up to version 2026.12.3, it ran at minute 5 only.

When daylight saving time changes the clocks of the `timezone:`, schedules work as in cron:

- A schedule at fixed times, such as `cron('0 2 * * *')`, runs once for each time. If the clocks skip 02:00, it runs right after the change, at 03:00. If 02:00 comes twice, it runs the first time.
- A schedule with `*` in the minute or hour field, such as `cron('0 * * * *')`, goes on in real time: an hourly flow runs 23 or 25 times on that day.

A cron expression that can't be read or that never fires, such as `cron('0 0 30 2 *')`, and an unknown `timezone:` are compile errors. If a file has compile errors when the daemon starts, the daemon logs a warning and schedules only the flows of the other files.

The daemon polls the `.wv` files of the working folder (every 5 seconds by default, configurable with `--reload-interval <seconds>`, `0` disables it) and reloads the schedules when they change, so flows can be added, removed, or rescheduled without restarting. Flows whose schedule is unchanged keep their pending fire time across reloads; a compile error keeps the previously loaded schedules.

Two flags cover scripting and missed windows:

- `--once`: evaluate the schedules once against the current minute, run the matching flows, and exit, with a non-zero status if a run failed. Use this to drive wvlet schedules from an external scheduler such as system cron.
- `--catchup`: on startup, trigger every scheduled flow whose most recent fire time has no recorded run at or after it (e.g. the fire was missed while the daemon was down). The catch-up run binds the **missed** fire time as its `run_time`/`run_date`, so the run computes the window it originally missed. Without this flag, missed windows are skipped silently. Combine with `--once` for a one-shot catch-up run.

`concurrency: N` is enforced through the run store whenever a flow starts (scheduler, CLI, or `run flow`): a run atomically claims one of the flow's N slots and is recorded as `skipped` when all slots are taken by running runs. Resuming a run that was cancelled before it started needs a free slot too, and fails without one; resume it again later. With the `sqlite` run store the claim is transactional across processes. On a server with a [queues file](../usage/remote-server.md#queues), a run over the limit waits for its turn instead of being skipped.

### Schedules and dependencies together {#combined-schedule-and-dependency}

Cross-flow dependencies (`depends on`, `if X.failed`) still decide whether a triggered run actually executes. When both `depends on` and `schedule` are specified, the schedule determines **when** to check the dependency, and the dependency determines **if** the flow runs:

```wvlet
-- Runs at 3 AM, but only if ingestion has succeeded since the last run of analytics
flow analytics depends on ingestion with {
  schedule: cron('0 3 * * *')
} = {
  stage analyze = from data | agg _.count as total
}
```

### Backfill

`wvlet flow backfill` re-runs a scheduled flow once per schedule window in a date range, binding each window's fire time as `run_time`/`run_date`:

```bash
# One run per day: 2026-07-01, 2026-07-02, ..., 2026-07-31
wvlet flow backfill daily_sales --from 2026-07-01 --to 2026-07-31 -w ./pipelines

# Arguments combine with windows; --to defaults to the current time
wvlet flow backfill "daily_sales(region = 'us')" --from 2026-07-01 -w ./pipelines
```

Windows run **sequentially in chronological order**, and the backfill stops at the first failed run (later windows often depend on earlier ones); the printed message shows the `--from` value to resume with after fixing the failure. The flow must declare a `schedule: cron(...)` config, which defines the windows.

### Run retention

Run records and their run-scoped `__wv_flow_*` tables accumulate until cleaned. Besides the manual `wvlet flow session clean`, the scheduler sweeps them automatically (at startup and every few minutes while the daemon runs) when a retention policy is set:

- `keep_runs: N` in a flow's config block keeps only the N most recent finished runs of that flow
- `wvlet flow scheduler --retention 7d` (also `12h`, `30m`) deletes finished runs older than the given age, across all flows

```wvlet
flow hourly_metrics with {
  schedule: cron('0 * * * *')
  keep_runs: 24
} = {
  stage metrics = from events | agg _.count as total
}
```

The sweep first marks crashed runs (running records whose [liveness lease](#run-liveness-leases) expired) as failed, then deletes finished runs beyond the policy together with their tables. Of each flow, the most recent finished run and the most recent one that wasn't skipped are always kept, because [dependencies between flows](#flow-dependencies) are checked against them.

## Flow operators

Stage bodies can use flow operators in addition to regular query operators. They route rows, branch, wait, and hand work to systems outside the database.

### Conditional routing with route

`route` sends rows to different target stages based on conditions. Each target stage reads the routing stage and receives only its matching rows. Cases follow first-match semantics like a `case`/`when` expression: a row is routed to the first case whose condition holds, and `else` receives the rows matching no case, so overlapping conditions never send a row to more than one target. A condition that is `null` for a row doesn't match it. Several cases can name the same target, which then receives the rows of all of them. Without an `else`, no target receives the rows matching no case. Targets may reference stages defined later in the flow:

```wvlet
flow conditional_flow = {
  stage check = from users | route {
    case _.age > 18 -> adult
    else -> minor
  }
  stage adult = from check | select name, 'adult' as category
  stage minor = from check | select name, 'minor' as category
}
```

A percentage-based form, `route by hash(user_id) { case 50 -> variant_a ... }`, splits rows deterministically for A/B testing. A row with a `null` key goes to `else`, or, without an `else`, to the last percentage case when the percentages add up to 100, and to no target otherwise. With several keys, as in `hash(user_id, region)`, one `null` is enough.

### Parallel branches with fork

`fork` defines nested stages that run as parallel branches of the flow. Here, `email` and `sms` are [activation targets](#delivering-results-with-activate) that you registered:

```wvlet
flow notification_flow = {
  stage entry = from users
  stage parallel = from entry | fork {
    stage email = from entry | activate('email')
    stage sms = from entry | activate('sms')
  }
}
```

### Delayed execution with wait

`wait(<duration>)` delays the materialization of a stage. Durations are written as in `timeout:`, such as `30s`, `5m`, `2h`, or `7d`:

```wvlet skip
stage delayed = from entry | wait(7d)
```

A string such as `wait('7 days')` works, too.

### Event sensors with wait until

`wait until <condition>` waits for an *event* instead of a fixed time: the stage polls its input and proceeds once **at least one row satisfies the condition**. `_.column` in the condition refers to a row of the input (the same convention as `route` cases). The sensor only decides when the stage runs. The stage gets all rows of its input, also those that don't satisfy the condition; add a `where` to keep only some of them.

```wvlet
flow load_orders = {
  stage landing = from landing_files | where table_name = 'orders'
  stage gate with {
    poll_interval: 30s     -- how often the condition is re-checked (default: 10s)
    timeout: 2h            -- give up like any other stage timeout
  } = from landing | wait until _.status = 'ready'
  stage load = from gate save to orders
}
```

To wait on an aggregate condition, aggregate in the pipeline before the sensor:

```wvlet skip
stage gate = from new_events | agg _.count as cnt | wait until _.cnt > 1000
```

- Polling respects the stage's `heartbeat:` config (a polling sensor is never mistaken for a stalled attempt), and a `timeout:` expiry follows the stage's regular retry and failure policy.
- While a sensor is polling, `wvlet flow session show` and the web UI runs view report the stage as **waiting**, with how long it has been waiting and when it last checked the condition, so a stage blocked on upstream data is never mistaken for an expensive query that is still executing. The wait counts toward the stage's elapsed time and duration.

### Delivering results with activate

`activate('<target>', param = value, ...)` delivers the materialized stage output to an external target. Two sinks are built in:

- `activate('file', path = 'out.csv')` exports to a local file. The format comes from the path extension or a `format` parameter (csv, parquet, or json). On DuckDB the file is written directly with `COPY TO`, and the wvlet engine writes it with its file writers; on engines without local file output (e.g. Trino) the stage output is streamed page by page into the wvlet engine's file writers, so large results export without holding all rows in memory.
- `activate('webhook', url = 'https://...')` posts the rows to an HTTP endpoint as a JSON array, or as newline-delimited JSON with `format = 'ndjson'`. At most `max_rows` rows (1000 by default) are sent. A redirect isn't followed. On a server, the operator must [allow the URL](../usage/remote-server.md#webhooks).

Parameters are named with `=`, as in function calls. The spelling `path: 'out.csv'` works, too.

A sink failure fails the stage attempt and follows the stage's retry policy. The name of each [connector](../connectors/index.md) in the profile is a target, too. A target with any other name is an error before the flow runs, so a typo never loses a delivery. Custom sinks can be plugged in from external modules via the Java ServiceLoader (`wvlet.lang.runner.ActivationSink`).

### Invoking activities with for each

:::info Experimental
Activity stages are experimental. Their syntax, settings, and output columns can still change; the release notes list each breaking change.
:::

`activity '<type>'` invokes non-SQL work, such as an agent session, from a stage. `for each <key> activity '<type>'` invokes it once per distinct key of the stage input:

```wvlet
flow investigate_customers = {
  stage customers = from customer_list | where priority = 'high'
  stage investigate with { concurrency: 5, timeout: 30m, heartbeat: 1m } =
    from customers | for each _.customer_id activity 'agent.investigate'
  stage report = from investigate | where state = 'succeeded'
}
```

- Items queue and run up to `concurrency` at a time; a finished item admits the next one without waiting for its siblings. `timeout` and `heartbeat` bound each item.
- Each item receives its key as the `item` input, plus `run_id` and `stage`. A bare `activity` without `for each` runs once; its input is evaluated but not shipped.
- The stage output has one row per item: `item_key`, `state`, `attempts`, `output` (the activity's JSON result), and `error`. The stage fails if any item failed or has an unknown outcome.
- An activity type runs on a registered `ActivityExecutor`, or on remote workers that poll the server's `TaskApi` when the flow runs with a task queue (runs resumed by the server do). Workers report results and heartbeats; `TaskApi.listItems` and `getItem` page through item states and results.
- Items are durable per run: a resumed run reuses finished items and awaits attempts that workers still hold. A server keeps them with its [jobs](../usage/remote-server.md#server-state), and `wvlet flow` in the project's `target/` folder, so resume a run where it ran: elsewhere, its items run again. An item whose worker stopped heartbeating becomes `uncertain`, and is never retried automatically unless `retry_uncertain: true` is set.
- A rerun reuses failed items, so a stage retry (`retries:`) repeats their failure. Set `retry_failed: true` to run them again under a new attempt. Cancelled items run again only when the run is resumed, not on a stage retry.
- Cancelling a run stops admitting items and asks running ones to stop. An item stays `cancelling` until its worker confirms, then becomes `cancelled`; a late result still lands. The run waits up to 60s for confirmation, then ends with unconfirmed items still `cancelling`. Effects that already happened are not undone.

### Shell commands with sh

:::info Experimental
Shell command stages are experimental. Their syntax, settings, and output columns can still change; the release notes list each breaking change.
:::

`sh"..."` as the body of a stage is a shell command. `for each <key> sh"..."` is one command per distinct key of the stage input:

:::note
Commands run on the machines of a [`wvlet server`](../usage/remote-server.md#commands-on-machines) that has them, never on the server itself. Anywhere else, such as `wvlet flow run` on your own computer, the flow fails at such a stage.
:::

```wvlet
flow test_commit(commit: string) = {
  stage full with { cpus: 6, memory: '21GB', timeout: 90m } = sh"run-tests ${commit}"
  stage suites = from [['core'], ['server']] as t(suite)
  stage shard with { cpus: 2 } = from suites | for each _.suite sh"run-tests ${commit} ${_.suite}"
  stage failures = from shard | where state != 'succeeded' | select item_key, exit_code
}
```

- `${...}` is a value of the flow: a parameter, or a column of the input after `for each`. `$HOME`, `$x`, and `$(date)` are the shell's own. Write `\${x}` for the shell's `${x}`, and use `sh"""..."""` for several lines.
- A value is always one word of data, never code. `${...}` can stand alone, inside a word, or inside `"..."`. It is an error inside `'...'`, `$(...)`, `$((...))`, and comments, and where it would choose the program or a variable's name. It is also an error as an argument of programs of the shell that could do more with it than read it, such as `eval`, `printf`, and `test`, and after syntax that Wvlet doesn't follow, such as `[[...]]`, `case`, heredocs, arrays, backquotes, `$'...'`, and `$(...)` with nested brackets. To use a value there, put it into a variable first: `n=${_.n}; if [ "$n" = 1 ]; then ...`. From there on it is as safe as you write it: keep the quotes around `"$n"`, or the shell splits it into words.
- To use a value there, set a shell variable first: `x=${commit}; echo "$(git show "$x")"`.
- A value with a `$` or a backquote is refused, as some shell features run code inside a value. Programs that run their arguments as code, such as `ssh host ${x}` or `bash -c ${x}`, still do so: don't pass them values you don't trust.
- The command stops at the first line or part of a pipe that fails (`set -eo pipefail`).
- Settings in `with { }` are `machine`, `cpus`, `memory`, `exclusive`, `folder`, `timeout`, `concurrency`, `retry_uncertain`, and the retry settings of every stage. An unknown setting is an error.
- The stage output has one row per command: `item_key`, `state`, `attempts`, `output`, `error`, `exit_code`, `machine`, `started_at`, `ended_at`, and `job_id`.
- A command is the last step of its stage, and it can't be used in other queries.

How commands run:

- Each command is a task on a machine, like one of `wvlet job submit`. It shows up in the list of jobs as `<flow>.<stage>` with its output, and it belongs to the user who runs the flow, who needs `run_task` on the machine. For flows deployed in a project, that is checked when they are deployed, too.
- A stage succeeds when all of its commands ended with exit code 0. The others still run after one fails, and then the stage fails. Its rows are there for later stages either way, such as `stage failures if shard.failed = from shard | where state != 'succeeded'`.
- `retries` runs only the commands that failed again. If a machine stops answering, its command is *lost*: `state` is `uncertain`, as it may have done its work. Such a command runs again only with `retry_uncertain: true`.
- `timeout` is the time a command may run, from its start on the machine. Waiting for a free machine doesn't count.
- Canceling the run stops its commands. When the server restarts, running commands go on, and resuming the run waits for them instead of starting them again. Resuming also runs failed commands again, but never those that succeeded.
- All values are read before the first command starts. If one is `null` or can't be passed, or if two rows with the same key have different commands, the stage fails and no command runs.
- Commands, with their values, are kept in the job history. One that seems to hold a password or a token is refused, and so is one with the value of a flow parameter that has such a name.

To pass data to later stages, a command writes text to the file `$WVLET_OUTPUT`. It becomes the `output` of its row. With JSON lines, for example, a flow can query the numbers of a benchmark:

```wvlet
flow bench(commit: string) = {
  stage queries = from [['q1'], ['q2']] as t(query)
  stage measure with { exclusive: true, concurrency: 1 } =
    from queries | for each _.query sh"run-bench ${commit} ${_.query} > $WVLET_OUTPUT"
  stage lines = from measure | select item_key, unnest(output.split(chr(10))) as line | where line != ''
  stage times = from lines | select item_key, line.json_extract_string('$.ms').to_int as ms
  stage result = from times | group by item_key | agg ms.min as best_ms
}
```

- `output` is null for a command that wrote nothing, or that failed. What a command prints is in the log of its job instead (`wvlet job logs <job_id>`).
- The file can hold up to 1 MB of UTF-8 text. A command that writes more, or something else, fails.

### Continuing in another flow with -> {#continuing-in-another-flow-with--}

`-> AnotherFlow` transfers control to another flow: when the jumping stage succeeds, the target flow starts as a new run after the current flow completes. Jump chains stop at a depth limit, so mutually referencing flows cannot loop forever. A jump to a flow that isn't defined is a compile error:

```wvlet
flow main_flow = {
  stage check = from users | route {
    case _.active -> active_path
    else -> inactive_path
  }
  stage active_path = from check | activate('welcome')
  stage inactive_path = from check | -> RetentionFlow
}

flow RetentionFlow = {
  stage inactive = from users | where not active
}
```

### Explicit termination with end

`end()` marks an explicit terminal stage and passes its input through unchanged:

```wvlet skip
stage done = from send | end()
```

## Where stages run {#engine-support}

Flows run on the in-process [wvlet engine](../engines/wvlet-engine.md) by default, and on DuckDB and Trino, selected with `--profile` like regular queries or with `-t <engine>` (e.g. `wvlet flow run F -t duckdb`) without a profile file.

- On the engine, stages run as plans, with activations, notifications, and tables of other connectors. Stage tables persist in the L-Store databases in the project's `target/lstore` folder, one per schema (or in the storage the profile's `wvlet` connector sets), so a resumed run reads the tables of its successful stages, and `wvlet flow session clean` drops them.
- Two processes writing one Iceberg `warehouse` at the same time are not coordinated, and a running scheduler doesn't see tables another process creates after it starts.
- The engine keeps views only in memory, so `materialized: 'view'` models in a stored database need a SQL engine such as `-t duckdb`.
- Stage materialization adapts to the engine automatically (e.g. Trino catalogs without `create or replace table` get an explicit drop-and-create), and stage timeouts and cancellation stop the running query on every engine. The npm `wvlet` can't always do so; see [Flows on the npm wvlet](#npm-and-native).
- Run-scoped `__wv_flow_*` tables are created in the `catalog`/`schema` of the profile's default engine connector, which must exist and be writable (for example a `memory` catalog schema on Trino).

### Flows on the npm wvlet {#npm-and-native}

The npm `wvlet` (and the Native build of the CLI) has `wvlet flow run`, `list`, `show`, `session list`, and `session show`. Stages end in the same states, with the same rows, and runs are recorded in the same files as with the [Homebrew or release-package `wvlet`](../usage/install.md#homebrew-recommended). The differences are:

- Stages run one at a time. While a stage waits (`wait`, `wait until`, or before a retry), other stages run.
- Stages run on the wvlet engine, DuckDB, and Trino.
- Activities, `sh` stages, other connectors, and tables of another connector are an error before the first stage. So are `activate` targets other than `file` and `webhook`.
- On npm, a `timeout:` can't stop a DuckDB or Trino query midway. The stage fails when the query ends. If it has already saved its rows to a table or delivered them, it isn't retried, so nothing is written twice. The time that a stage waits for its turn doesn't count toward its timeout.
- A canceled run stops before its next stage.
- Runs are recorded in files only: other [run stores](#run-stores) are an error.
- The scheduler, backfill, and the `session` subcommands `cancel`, `resume`, and `clean` need the Homebrew or release-package `wvlet`. They work on runs that the npm `wvlet` recorded in the same project.

### Per-stage engines

A stage can run on a different connector of the active profile with `in <connector>`, the same keyword that pins [raw SQL and models](data-models.md#run-a-model-on-a-connector) to a connector. The older `stage <name> on <connector>` form is a syntax error that suggests `in`:

```sql
flow daily = {
  -- Runs on the profile's default engine
  stage extract = from td.www_access | where time > current_date - '1 day':duration

  -- Runs on the local DuckDB connector
  stage report in local = from td.www_access | select count(*) as pv
}
```

When a stage's body references a table on a different connector (e.g. a `local` stage reading `td.www_access`), the rows are staged automatically into a run-scoped staging table on the stage's engine. On DuckDB the source table is copied before the stage materializes. The wvlet engine reads it from the source connector while the stage runs, keeping its column types (decimals stay exact), and sends the stage's filters, the columns it reads, limits, and joins of that connector's tables to the connector, as a [query across connectors](../usage/connectors.md#referencing-tables-through-a-connector-name) does. Staging into other engines is planned.

A stage that reads another stage's output must run on the same engine as that stage (stage outputs are materialized on the engine that produced them).

## Watch and manage runs

`wvlet flow session show` prints one line per stage with its state, attempts, duration, and row count:

```
  stage src                      success        attempts: 1  duration: 850ms  rows: 1,500,000
  stage joined                   running        attempts: 0  elapsed: 1m12s
```

- `duration` runs from the stage's first attempt to its end, so it includes retries, `wait(...)` delays, and `wait until` polling. A running or retrying stage shows `elapsed` while the run is alive.
- `rows` is counted for successful stages on DuckDB, Snowflake, and the Wvlet engine, except for stages that save to their own target (such as `wvlet build` models). An activity stage counts its items on every engine.
- A value that was not recorded is left out: it is unknown, not 0. Runs recorded by older versions have no stage times or rows, and an empty stage on the Wvlet engine may have no row count there.
- A run whose process died is shown as `running (stale)`, with no elapsed times.

Runs are managed with `wvlet flow session` subcommands:

- `wvlet flow session list` / `show <run_id>`: inspect recorded runs and per-stage states, durations, and row counts. `show` displays how the run was invoked (its flow call form with the resolved arguments, e.g. `customer_pipeline(segment = 'premium')`, and its logical `run_time`), so backfilled and parameterized runs stay auditable.
- `wvlet flow session cancel <run_id>`: request cancellation of a running flow, even from another process. The executor polls the registry and stops in-flight stage attempts (cancelling their SQL statements server-side).
- `wvlet flow session resume <run_id>`: re-run a failed or cancelled run from its first non-successful stage, reusing the materialized tables of stages that already succeeded. The run's recorded arguments and `run_time`/`run_date` are re-bound automatically, so a parameterized or backfilled run resumes with exactly the values of its original invocation.
- `wvlet flow session clean`: delete terminal run records and drop their run-scoped `__wv_flow_*` tables. With `--stale`, also remove running records whose liveness lease expired (crashed runs).

### Flows of deployed projects

A server runs the flows of [deployed projects](./model-pipelines.md#deploy). With an [access policy](../usage/remote-server.md#access-control), each run executes as the project's `runAs` user (else the user who deployed the active revision) and is checked when each stage runs:

- Each stage needs `run_job` on the user's org, `usage` on the connection of `stage s in <connector>`, and the grants its body needs: `read` for the tables it reads (in `wait until` sensors too), and for `save to` and `append to`, `write` or `append` on a table that exists, or `create` on the schema of a new one. A table exists from its first run on, so a flow that saves it again needs `write` too.
- `activate('file', ...)` needs a server admin, `activate('webhook', ...)` needs no grant, but the URL must be one that the server [allows](../usage/remote-server.md#webhooks), and any other target needs `usage` on the connection of its name. The same rules apply to `on_failure:`, `on_success:`, and `on_finish:` hooks, which skip a denied target with a warning.
- Only admins can read the run-scoped `__wv_flow_*` tables by name, whatever the grants on their schema. To share a stage's rows, save them to a table.
- Grants to groups apply when the access policy lists the user in the group; groups from the identity provider don't reach these runs.
- A denied stage fails with `PERMISSION_DENIED`, without retries, and the error stays in the run's history. Revoking a grant stops the next stage that needs it.

### Flow runs in the web UI

`wvlet server -w <folder>` serves a **Flow Runs** page next to the query editor: recent runs with state badges, per-run stage states, attempts, and errors, and a flow-name filter. The page reads the same run store as the `wvlet flow session` commands, so runs triggered from the CLI or a scheduler daemon on the same working folder appear as they happen, and the list auto-refreshes while a run is in flight.

A selected run also offers **Cancel** (for queued and running runs) and **Resume** (for failed or cancelled runs) buttons, each with a confirmation step. They follow the same semantics as `wvlet flow session cancel`/`resume`: cancellation is requested through the shared run store, so it reaches runs owned by other processes, and a resumed flow is recompiled from the server's working folder and re-executed in the background with its recorded arguments.

## Reference

### Flow grammar

```
flow <name> [(<params>)] [depends on <flow_name>] [if <flow_name>.<state>] [with { <config> }] = {
  <stage definitions>
}
```

### Stage grammar

```
stage <name> [if <trigger>] [with { <config> }] = <body> [save to <table> | append to <table>] [depends on <stage>, ...]
```

### Stage configuration {#stage-configuration-keys}

Both flows and stages support `with { }` blocks for configuration, with one `key: value` item per line. An unknown property or a value of another type, such as `timeout: '5m'` instead of `timeout: 5m`, is a compile error.

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `retries` | Int | 0 | Max retry attempts |
| `timeout` | Duration | none | Start-to-close timeout. It includes the time between the checks of a `wait until`, but not the time that the stage waits for a free worker, for a slot of a queue, or for other statements of the wvlet engine. Without one, a `wvlet server` still stops each statement after [`maxQueryRunTime`](../usage/remote-server.md) (2 days by default) |
| `retry_delay` | Duration | 1s | Initial retry delay |
| `backoff` | String | `'exponential'` | Backoff strategy (`'constant'`, `'linear'`, `'exponential'`) |
| `max_retry_delay` | Duration | none | Cap on backoff delay |
| `heartbeat` | Duration | none | Heartbeat interval for long-running stages |
| `poll_interval` | Duration | 10s | `wait until` sensors: how often the condition is re-checked |
| `concurrency` | Int | 4 | Activity stages: items running at once |
| `retry_uncertain` | Boolean | false | Activity stages: run items with an unknown outcome again on a rerun |
| `retry_failed` | Boolean | false | Activity stages: run items that failed again on a rerun or stage retry |

### Flow configuration

```wvlet
flow daily_etl with {
  schedule: cron('0 2 * * *')
  timezone: 'UTC'
  concurrency: 1
} = {
  stage extract = from source | select *
  stage transform = from extract | where name is not null
  stage load = from transform save to warehouse
}
```

| Property | Type | Description |
|----------|------|-------------|
| `schedule` | Schedule | Cron schedule: `cron('0 2 * * *')` or `'0 2 * * *'` |
| `timezone` | String | Time zone of the schedule, such as `'UTC'` or `'America/Los_Angeles'` |
| `concurrency` | Int | Max concurrent flow executions |
| `timeout` | Duration | Total flow timeout |
| `on_failure` | Activation | Notification hook fired when a run fails |
| `on_success` | Activation | Notification hook fired when a run succeeds |
| `on_finish` | Activation | Notification hook fired when a run ends: success, failed, or cancelled |
| `keep_runs` | Int | Retention cap: only the N most recent finished runs are kept |

### Duration literals

Configuration values take typed duration literals. A duration literal is an integer followed by a unit suffix:

| Unit | Suffix | Example |
|------|--------|---------|
| Milliseconds | `ms` | `100ms` |
| Seconds | `s` | `30s` |
| Minutes | `m` | `5m` |
| Hours | `h` | `2h` |
| Days | `d` | `1d` |

```wvlet
flow duration_example = {
  stage work with {
    timeout: 2h
    heartbeat: 5m
    retry_delay: 100ms
    max_retry_delay: 30s
  } = from source | select *
}
```

### State predicates

| Predicate | Meaning |
|-----------|---------|
| `A.failed` | Stage A failed after all retries |
| `A.done` | Stage A reached any terminal state (success, failed, skipped, or cancelled) |

The same predicates apply to flows in `if <flow_name>.failed` and `if <flow_name>.done`.

### Stage states {#stage-execution-model}

The flow executor runs independent stages in parallel on a DAG scheduler, retries failed attempts with the configured backoff, and bounds each attempt with `timeout:` and `heartbeat:`, cancelling a running SQL statement server-side on expiry. Each stage progresses through this state machine:

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running
    pending --> skipped: trigger rule evaluates\nupstream non-success
    pending --> cancelled: user/parent cancellation

    running --> success
    running --> attempt_failed
    running --> cancelled: user/parent cancellation

    attempt_failed --> retrying: retries remaining
    retrying --> running: retry delay elapsed

    attempt_failed --> failed: max retries exceeded
    retrying --> failed: max retries exceeded

    success --> [*]
    failed --> [*]
    skipped --> [*]
    cancelled --> [*]
```

| State | Terminal | Description |
|-------|----------|-------------|
| `pending` | No | Waiting for upstream dependencies |
| `running` | No | Currently executing |
| `success` | Yes | Completed successfully |
| `attempt_failed` | No | Current attempt failed, will retry if attempts remain |
| `retrying` | No | Waiting for retry delay before next attempt |
| `failed` | Yes | All retry attempts exhausted |
| `skipped` | Yes | Bypassed due to trigger rule (upstream non-success) |
| `cancelled` | Yes | Stopped by user or parent flow |

### Trigger evaluation

Triggers evaluate based on terminal states:

| Terminal State | `from A` (stage) | `depends on` (flow) | `if X.failed` | `if X.done` |
|----------------|------------------|---------------------|---------------|-------------|
| `success` | Runs | Runs, once per success | -- | Runs |
| `failed` | Skipped | Skipped | Runs | Runs |
| `skipped` | Skipped | The run before it decides | -- | Runs |
| `cancelled` | Skipped | Skipped | -- | Runs |

The `cancelled` row is for flows. Cancelling a run cancels all of its unfinished stages, so no stage runs after a cancelled one.

### Run stores

Every flow run is recorded in a run store, updated live as stages change state. Four store backends are available and can be selected with `--run-store <type>` (or the `WVLET_FLOW_STORE` environment variable):

- `file` (default): one JSON file per run (`target/flow-runs/<run_id>.json`), no dependencies
- `sqlite`: a single SQLite database (`target/flow-runs/registry.db`) in WAL mode. Records are transactional across processes, which a scheduler daemon needs for enforcing flow-level `concurrency:` limits
- `postgres`: a shared PostgreSQL database, so `concurrency:` enforcement, scheduler catch-up, `session` commands, and the web UI observe runs recorded on **any machine** pointing at the same database. The connection comes from environment variables only, never CLI flags, keeping credentials out of the process list: `WVLET_FLOW_STORE_PG_URL` (e.g. `jdbc:postgresql://host:5432/wvlet`), and optionally `WVLET_FLOW_STORE_PG_USER` (default `postgres`) and `WVLET_FLOW_STORE_PG_PASSWORD`. Concurrent slot claims are serialized with a per-flow advisory lock, so a `concurrency:` limit holds across hosts
- `lstore`: a location in an object store that every machine can write, with the same sharing as `postgres` and no database server to run. See [Run records in an object store](#run-records-in-an-object-store)

### Run records in an object store

Point every machine at the same empty prefix with `WVLET_FLOW_STORE_URL`, and select the `lstore` store:

```bash
export WVLET_FLOW_STORE=lstore
export WVLET_FLOW_STORE_URL=s3://my-bucket/wvlet/flow-runs
wvlet flow run MyFlow
wvlet flow session list
```

- `s3://`, `gs://`, and `az://<container>/<path>` work, with the credentials of the environment (such as `AWS_PROFILE`), and so does a folder. The bucket must support conditional writes, as Amazon S3 does.
- `concurrency:` limits, `session cancel`, and `resume` work across machines, and scheduler catch-up sees the runs of every machine. Run one scheduler: two would each start every scheduled run. Flows with the same name share their slots, so give unrelated projects separate prefixes.
- Every state change is a request to the object store, and a running flow checks for a cancellation twice a second: about 7,200 `GET` requests per hour of run time, besides about 180 `PUT` requests for its [lease](#run-liveness-leases).
- Records of the other stores aren't copied. `session clean` removes a run from the list, but its old versions, including the flow's arguments, stay in the bucket until they are cleaned up: don't put secrets in arguments, and restrict who can read the prefix.
- The store deletes its own old objects: about four days after a change was written, and only once a few hundred later changes exist. The credentials need permission to delete and list objects under the prefix. Without it runs still work, but the prefix keeps growing.
- `wvlet server` opens the location only when `--allow-remote` covers it, which also lets queries read files there.

:::warning
Keep the prefix for run records only. Don't put an L-Store database there, and don't expire its objects with a lifecycle rule: a missing object makes the store unreadable.
:::

### Run liveness leases

While a flow runs, the executor periodically refreshes a liveness lease on its run record (60 seconds by default). A record left in the `running` state by a crashed process stops being refreshed, and once its lease expires the record is treated as failed everywhere it is observed:

- it no longer occupies a `concurrency:` slot, so scheduled runs are not blocked forever
- cross-flow dependencies see it as failed (`if X.failed` recovery flows fire; `depends on X` stays unsatisfied)
- `wvlet flow session list` and `show` mark it as `running (stale)`, `session resume <run_id>` accepts it like a failed run, and `session clean --stale` removes it

A process that was only paused, for example on a sleeping laptop, goes on when it wakes up, unless another process resumed its run, marked it as failed, or deleted it in the meantime. In that case it stops its stages and fails with `FLOW_RUN_LOST`, and the run keeps the state the other process recorded. Statements that had already finished keep their effects, so write stages that can run twice. Stages that write to an L-Store database on the wvlet engine already can: a retried or resumed stage adds its rows once. If two processes resume the same run at once, one of them gets this error.

### Complete examples

#### ETL pipeline with error handling

```wvlet
-- Reusable data models
model stg_customers = { from source.customers | where valid = true }
model stg_orders = { from source.orders | where valid = true }

-- Orchestrated pipeline with retries and error handling
flow daily_etl with {
  schedule: cron('0 2 * * *')
  timezone: 'UTC'
  concurrency: 1
} = {
  stage refresh_customers with {
    retries: 3
    timeout: 10m
    retry_delay: 30s
    backoff: 'exponential'
  } = from stg_customers save to warehouse.customers

  stage refresh_orders with {
    retries: 3
    timeout: 10m
  } = from stg_orders save to warehouse.orders

  -- Error handling
  stage alert if refresh_customers.failed or refresh_orders.failed =
    from source | select 'ETL stage failed' as message

  -- Cleanup runs regardless of outcome
  stage cleanup if refresh_customers.done and refresh_orders.done =
    from source | select 'cleanup complete' as message
}

-- Downstream reporting depends on ETL success
flow daily_reporting depends on daily_etl = {
  stage report = from warehouse.orders | agg _.count as orders
}

-- Recovery flow handles ETL failure
flow etl_recovery if daily_etl.failed = {
  stage notify = from source | select 'ETL failed, manual intervention needed' as message
}
```

#### Multi-stage pipeline with fallback

```wvlet
flow resilient_pipeline = {
  -- Primary path with retries
  stage primary with {
    retries: 3
    timeout: 5m
  } = from primary_api

  -- Fallback: runs only if primary fails
  stage fallback if primary.failed = from backup_api

  -- Transform: runs when primary succeeds
  stage transform = from primary | where name is not null

  -- Notify on completion
  stage notify if primary.done = from [['pipeline complete']] as t(message)
}
```

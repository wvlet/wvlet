---
description: "Turn Wvlet queries into pipelines: models name what data to produce, wvlet build persists models in dependency order like dbt, and flows run stages with retries, schedules, sensors, and notifications."
sidebar_label: Pipelines
title: Pipelines
---

# Pipelines

A pipeline turns queries you run by hand into tables that stay up to date. Wvlet gives you three pieces, and most projects use them in this order: name a query as a **model**, persist models with **`wvlet build`**, and run steps on a schedule with a **flow**.

| You want to | Use | It decides |
|-------------|-----|------------|
| Name a query and reuse it in other queries | [`model`](data-models.md) | **What** data to produce |
| Keep the results of models as tables or views, rebuilt in dependency order | [`wvlet build`](model-pipelines.md) | **Which** models to persist, and in what order |
| Run steps with retries, timeouts, schedules, sensors, fallbacks, or notifications | [`flow` and `stage`](flow.md) | **When and how** each step runs |

## Models name what data to produce

A [model](data-models.md) is a named query. Other queries read it like a table, and Wvlet type-checks every reference at compile time:

```wvlet
model paid_orders = {
  from orders
  where status = 'paid'
}

from paid_orders
group by customer_id
agg amount.sum as total
```

A plain model stores nothing. Wherever you reference it, Wvlet inlines its query, so `wvlet run` and the REPL always read the current sources.

## wvlet build persists models in dependency order

When a model is expensive or other tools read its result, mark it with `materialized:` and run `wvlet build`. The build works out the dependency graph from model references and writes each model after the models it reads, like a [dbt](https://www.getdbt.com/) project:

```wvlet
model paid_orders with { materialized: 'table' } = {
  from orders
  where status = 'paid'
}

model customer_totals with { materialized: 'incremental' } = {
  from paid_orders
  group by customer_id
  agg amount.sum as total
}
```

```bash
wvlet build
```

An `incremental` model applies only what changed in its sources since the last build. See [Model Pipelines](model-pipelines.md).

## Flows decide when and how steps run

A [flow](flow.md) runs `stage` steps as a directed acyclic graph. Each stage is a query; the flow adds what a scheduler needs: retries, timeouts, fallback stages, cron schedules, sensors that wait for data, and notifications:

```wvlet
flow daily_report with {
  schedule: cron('0 2 * * *')
  on_failure: activate('webhook', url = 'https://alerts.example.com/wvlet')
} = {
  stage extract with { retries: 3 } = from raw_events | where event_date = run_date
  stage load = from extract | group by country | agg _.count as events append to daily_summary
  stage fallback if extract.failed = from backup_events append to daily_summary
}
```

Flows are experimental. See [Flows](flow.md).

## Which one to use

- Start with models. Name the queries you repeat, and split long queries into models that read each other.
- Add `wvlet build` when you want the results kept as tables: for dashboards, for other tools, or to avoid recomputing a large query. Builds handle the order, incremental refreshes, and retries of each model.
- Add a flow when a step is not a model: loading a file, appending to a table, waiting for data to land, calling a webhook, branching on a failure, or running on a schedule. A flow's stages can read models.

`wvlet build` itself runs on the flow executor as a flow named `build`, with one stage per model, so `wvlet flow session list` shows past builds next to your flows. Both commands find their project the same way; see [Projects](model-pipelines.md#projects). `wvlet deploy` uploads a project's models and flows to a server; see [Deploy a project to a server](model-pipelines.md#deploy).

| Construct | Purpose | Scope | Reusable |
|-----------|---------|-------|----------|
| `def` | Reusable function or query fragment | Module | Yes, callable |
| `model` | Reusable data artifact | Module | Yes, queryable |
| `flow` | Orchestration container | Module | Yes, triggerable |
| `stage` | Execution step in a flow | Inside `flow` | No, flow-specific |

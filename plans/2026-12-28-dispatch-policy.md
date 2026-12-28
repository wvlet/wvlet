# Predict time and memory, and choose an engine

## Goals

- Choose the engine of a repeated query from its past runs: from the fourth run on within 10% of the best engine in total, better than any single engine, and no query much slower than on its default engine.
- Tell why, in one line.

## Background

- Mode selection knows only the input's size, so it takes a scan and a heavy join of the same size for equal.
- Published work points the same way:
  - Stage, the predictor of Amazon Redshift (SIGMOD 2024), looks up a query's own past runs first, then asks a model of the same instance, and a global model only for uncertain long queries. Its cache of past runs answered most queries, and beat the models on them.
  - Bao (SIGMOD 2021) lets a bandit choose optimizer hints per query, since one choice for all makes some queries much slower. It learns from runs that it chose, so exploring costs time in real queries.
  - Forecasting SQL Query Cost at Twitter (2022) predicts CPU time and memory in classes from the text of a query, and had to retrain because the workload drifts.

## Design

- Lane: Standard, pre-approved with the goal. Nothing calls the policy yet.
- `DispatchPolicy.choose` is a function of the history, the plan's numbers, the engines that can run the query, and the time. It does no I/O, so simulated histories test it.
- Prediction, in this order: the template's own runs on the engine, scaled by input size; runs of similar plans; the rule of mode selection. The last two are corrected by how the template compares on an engine that did run it.
- The median of the last ten runs, not the mean, so that a rare long run doesn't move a query. Three runs in a row that differ are a lasting change, and older ones no longer count.
- The default engine stays unless another one saves at least 10% and 0.2 s, also in its slower runs.
- An engine that ran out of memory or time is avoided for a week, then two, and so on. Other failures don't count against it.
- Trials, off by default: up to the third run of a template (one more for each engine beyond two), a query of at least 0.4 s may run on another engine that is expected to take at most three times as long. It is the query's only run, never a second one.
- Without trials, a faster engine is found only when the default fails, or when similar queries ran on both.

## Alternatives and Why Not?

- A learned model such as gradient-boosted trees: needs training data and a training step, and past runs answer repeated queries better.
- Thompson sampling: explores at random forever. Explaining why a query ran somewhere, and bounding what trials cost, are worth more here.
- The mean or the 90th percentile alone: one run ten times as long moved queries to a slower engine for good in simulation.

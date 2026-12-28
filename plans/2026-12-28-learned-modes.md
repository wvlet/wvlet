# Learned choices between the local engine and the cluster

## Goals

- A repeated query runs where it was faster, and not where it ran out of memory or time.
- The reason is visible, and one setting turns it off.

## Background

- Mode selection knows only the input size, so it misjudges queries whose cost isn't in their scans.
- The job store keeps the last runs of each query template, and `DispatchPolicy` chooses from them.

## Design

- Lane: Standard, with the direction approved in advance.
- The size rule stays the default. The policy changes it only for a clear gain or after a failure.
- Forced modes, `use device`, and queue targets win. Without past runs nothing changes.
- Trials are opt-in, by the server setting `clusterLearning: trials`. No query runs twice.
- Only the whole query's plan is changed, never a subquery computed while planning.
- The time a first worker takes to start counts for both the size rule and the predictions.
- `explain` and the query's details show the reason.
- Tests: the choices, `explain`, and the toggle on the engine; a query that moves on real worker processes.

## Alternatives and Why Not?

- Trials by default: a user would see slower runs that they didn't ask for.
- Learning per plan fragment: runs are measured per query.

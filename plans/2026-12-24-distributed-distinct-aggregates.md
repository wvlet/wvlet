# Aggregate a global count(distinct) in every task

## Goals

- TPC-DS q28 at SF1000 stops reading 7 GB in one task, so that a second host helps it.

## Background

- A global aggregate with a DISTINCT call has no partial step on a cluster: every row goes to one task.
- On two hosts, that task took 7.6 s of q28's 17.6 s.
- The local optimizer already splits such aggregates (`DistinctAggSplit`), but only for its own plan.

## Design

- Lane: Standard, with the direction pre-approved. No user-facing change, so no prototype.
- Group by the DISTINCT arguments in the tasks first, with partial aggregation, and aggregate those groups. The other calls become partial results per group.
- Only when all DISTINCT calls share their arguments and every other call has a partial form.
- A FILTER on a DISTINCT call becomes a count of its matching rows per group.
- No minimum size: at SF10, q16, q28, q94 and q95 don't change.
- Toggle: `distributed_distinct_aggs`.
- Tests compare plans and results with the local engine, on empty input too.

## Alternatives and why not

- Hash the rows by the DISTINCT arguments without the partial step: the exchange would still carry every row.
- Approximate counts: they change results.

# Measure the resource usage of every query

## Goals

- Keep one `QueryUsage` record per finished server query, so that a later policy can learn from past runs which engine fits a query.
- Measure without a cost a user would notice: under 1% on TPC-H SF1.

## Background

- The server knows a query's wall time, queue time, and peak memory. CPU time and input bytes are counted only by `explain analyze`, and Trino's CPU time and peak memory are dropped.
- A script may run several statements, on several engines.

## Design

- Lane: Standard, pre-approved with the goal. Nothing a user sees changes, and nothing is stored.
- `QueryEvent.usage`, on COMPLETED, holds the record. A number that the engine doesn't report is absent, never 0.
- An engine is a kind (`local`, `cluster`, `duckdb`, `trino`, `hive`, ...) and the name of its connection. The kind is text, so a new engine needs no change to the type. A query that ran on several engines lists them all, and a learner skips it.
- CPU time: the thread's CPU clock is read when a thread starts and ends work for a query, which is once per task, not per batch.
- Input: the rows and decoded bytes of the row groups the scans read, as mode selection sizes them. One scan of unknown size makes the total unknown.
- Cluster: a worker reports the CPU time, input, spill, and peak memory of a task when it completes. Peak memory is the most that one process held, since that is what runs out.
- Trino: from the `stats` of its last page. Its errors about memory and time limits become `RESOURCE_EXHAUSTED` and `OPERATION_TIMED_OUT`, so that the outcome tells them apart.
- DuckDB: wall time and outcome only.

## Alternatives and Why Not?

- Always profile operators: it reads two clocks per batch and operator.
- The process's CPU time: wrong as soon as two queries run at once.

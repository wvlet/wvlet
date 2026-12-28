# Show that a durable write survives a killed worker process

## Goals

- A test with real worker processes shows that a durable write goes on after a worker is killed, and that its target holds each row once.

## Background

- `ClusterDurableWriteTest` loses a worker only inside one JVM. `WvletServerClusterTest` kills real processes, but only while a query reads.
- An Iceberg write can't go on after a server restart yet, but it must survive a lost worker.

## Design

- **Express lane**: a test, pre-approved in the goal's seventh run. A bug that it finds is fixed in the same PR.
- Each target gets its own test: a Parquet folder, an L-Store table, and a table of an Iceberg warehouse.
- An undisturbed write tells the stages. Then one write per stage that reads an exchange, the writing stage included, loses the worker that gets the stage's first task.
- Each write must run on the workers at durability `durable`, lose exactly one process, and end in its first attempt.
- The rows are compared on the server's local engine, so the check doesn't depend on the cluster under test.

## Alternatives and Why Not?

- Kill a worker after a delay: the write may be over by then, so the test would pass without a loss or be flaky.

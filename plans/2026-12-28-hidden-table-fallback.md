# Start over sooner when workers don't see a table

## Goals

- When workers can't open a warehouse table that the server can, the server plans the query again without the cluster. That should start at the first missing table, and happen at most once per table in 10 minutes.

## Background

- A query planned in part for the cluster runs several distributed queries, which join builds start at the same time. The engine waits for all of them before it reports a failure.
- A race (`distributed_race_local`) lets the local side go on when the cluster side fails, and drops that failure.

## Design

Lane: Express. The diagnosis is clear, the rows don't change, and no always-gate area is touched.

- The cluster parts of one query share a state. The first part whose table is hidden stops the parts that still run, and parts not started yet don't start.
- A stopped part reports the missing table, not a cancellation, so the query moves whichever part the engine asks first.
- The query either moves or returns rows, never both: once a row was returned, no part is stopped.
- Writes aren't part of this state, so a write is never stopped or run again by it.
- A race remembers the hidden table and still returns the local side's rows.

## Alternatives and Why Not?

- **Cancel the whole query's token.** The query itself has to go on, on the local engine.

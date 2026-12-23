# Run a save's query where its tables are

## Goals

- `from trino.sales.orders where … save to t` on the Wvlet engine reads only the matching rows, as the same query without `save to` does.
- `save as view` over another connector's table says why it can't work.

## Background

- Queries are placed by `placementOf`, and cut into parts that run on their connectors. Saves staged every scan of another connector whole.

## Design

Lane: Standard, pre-approved by the goal run.

- Saves and appends on the in-process engine use the same placement and cut. The engine writes the rows of the cut query.
- No `maxRemoteRows` limit, as in flow stages: saves could copy whole tables before.
- Updates and deletes keep their plan, whose shape the engine requires.
- The view check covers models and subqueries.

## Alternatives and Why Not?

- Cut saves on DuckDB too: its parts would have to land in DuckDB tables, with types through JSON. A follow-up.

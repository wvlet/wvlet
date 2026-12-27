# Send local rows to another connector only with an opt-in

## Goals

- Rows of engine tables, imported databases, and local files, and join keys taken from them, reach another connector only when the user or operator allowed it. Today small inputs are written into a warehouse's query by default and stay in its query history.

## Background

- Three paths write rows into a connector's queries: small-side shipping (`VALUES`), the inputs of pinned models (`VALUES` or a temporary copy), and dynamic filters (`where key in (…)`).
- Rows of Slack and of other warehouses already need `shipRows: true` on their own connector, but their join keys were sent without it.
- A join that doesn't ship gives the same rows: the engine runs it, and the connector returns more rows. Trino and Snowflake stop at `maxRemoteRows`, so some queries that worked now need a filter or the opt-in.

## Design

Lane: Standard (a security boundary). The user approved the direction on 2026-12-26.

- `acceptLocalRows: true` in the `properties` of the **receiving** connector is the opt-in. A profile may have no entry for the engine, and an operator trusts one warehouse, not all of them.
- It lives in the profile, not in `wvlet.json`: a cloned project must not be able to turn it on.
- One rule (`DataBoundary`) covers all three paths, in statements, saves, and flow stages. Join keys of other connectors now follow `shipRows` too.
- `values` in the query still go anywhere: they are part of the query's text.
- DuckDB connectors follow the rule, since a DuckDB database may be shared or hosted.
- Keys are allowed per statement: every other input must be allowed to go to the connector, since any of them may narrow the keys.
- `explain` says which local inputs stay. The `maxRemoteRows` error and the pinned model error name the setting.
- The Lean model (`Ship.lean`) states the rule first, and the conformance test replays it.

## Alternatives and Why Not?

- **`shipRows` on the engine's connector.** One switch for every receiver, and no place for it when the profile has no engine entry.
- **An option of the statement.** On a server, the person who writes the query isn't the one who decides where data may go.
- **Track the source of each join's keys in the engine.** It would keep more filters in statements with mixed opt-ins, for lineage through every operator.

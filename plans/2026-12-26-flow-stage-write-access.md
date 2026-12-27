# A flow stage needs write or append to change an existing table

## Goals

- Under an access policy, a flow stage that writes an existing table is denied without `write` or `append` on it, in-process, in a server's project run, and on a pool.

## Background

- `save to` and `append to` need `write` or `append` on a table that exists, and `create` on the schema for a new one.
- A flow is compiled with an empty catalog named `memory`; the connector's tables are registered beside it. The check of a stage asks the empty one, so every target looks new.
- Grants for flows are on `memory.<schema>.<table>`. Changing that would break them.

## Design

- Lane: Standard, as this is a security boundary. The direction was approved in advance.
- The check of a stage asks the engine that runs it whether the target exists, when the stage starts and again after a wait. Names of grants stay.
- The other process of a stage on a pool does the same with its own engine.
- A table that an earlier stage made counts as existing. A save that has committed under its request id isn't checked again.
- An engine that can't tell fails the stage.

## Alternatives and Why Not?

- Compile flows with the connector's catalog as the default: it changes the names of grants, and the tables are those of the compile, not of the stage's start.

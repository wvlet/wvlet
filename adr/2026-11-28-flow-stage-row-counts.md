# ADR: Flow stage row counts come from metadata, after the stage has succeeded

Date: 2026-11-28 · PR #2613

## Context

The Flows view needs each stage's rows. Connectors don't return the row count of `create table as`, so the executor has to ask for it. Counting in the stage's worker before reporting success put the count inside the attempt: a stage timeout, heartbeat check, or cancel during the count turned a finished stage into a failed or retried one, and its activations ran again.

## Decision

- A stage's success is reported first. The count then runs on a single thread of its own and arrives as a separate event. A finished run waits at most 5 seconds for the last counts, and its finish time is taken before that wait.
- Only engines that answer from metadata are asked (DuckDB, Snowflake, the Wvlet engine). Trino and Hive stages have no row count. Activity stages report their items, which the executor already has.
- The Wvlet engine's count doesn't take the session lock, which another stage's statement may hold for minutes.

## Consequences

- A slow, hung, or failed count costs only the number. A count that misses the grace period is not recorded.
- A downstream stage can start before its input's rows are known, so its input rate may appear a moment later.
- New engines get row counts only by adding a metadata-only `FlowStageEngine.rowCount`.

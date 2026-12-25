# Stage OLTP tables read through models and by `save to`

## Goals

- `model m = { from app.accounts ... }` then `from m`, and `from app.accounts ... save to t`, run on the active engine instead of failing with `Table not found: app.main.accounts`.
- Same behavior in the CLI runner, the embedded engine (`WvletEmbed`), and with DuckDB active.

## Background

- Tables of non-engine connectors (OLTP, Slack, …) are readable on the active engine only after `QueryExecutor.stageSourceTables` replaces their `TableScan`s with staged session tables.
- When placement is `Active`, the query ran `plan0`, where the model is still a `ModelScan`, so the scans inside its body were never staged.
- `executeSaveOnActive` handed the save to the engine without staging at all.

## Design

- Lane: Express — a bug fix with a clear diagnosis, no always-gate area.
- Queries on the active engine use the plan with models inlined when that plan scans another connector's tables; otherwise `plan0` as before, so plans that only read engine tables don't change.
- Saves to engine tables (not keyed targets) inline models the same way and stage source tables before every save path (wvlet engine, SQL engines, local-file writes), dropping the staged tables afterwards.
- One helper (`withStagedSources`) owns staging and cleanup for both queries and saves.
- Tests: `OltpSourceQueryTest` (wvlet engine), `OltpDuckDBQueryTest` (DuckDB), `WvletEmbedProfileTest` (embedded), each checking models and `save to`, and that no staging tables are left.

## Alternatives and Why Not?

- Always run the inlined plan on `Active`: changes the plan of every model query on every engine for no gain.

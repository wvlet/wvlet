# Flow stage timings, row counts, and volumes in the Flows view

## Goals

- Answer "which step is slow, and how much data moves through it?" in the Flows view of the server UI, the next step chosen at the PR 1 prototype gate of [jobs to be done](2026-11-28-server-ui-jobs-to-be-done.md).
- Today a stage node shows only its state and attempts. The drawer says "per-stage run times and row counts come with stage timings in the run store".
- Outcome: each stage node has a run-time SLO bar against its own history, edges are as wide as the data they carry, edges into a running stage show rows/s, and the drawer lists the stage's durations and row counts.

## Background

- A flow run is persisted as a `FlowRunRecord` with one `StageRunRecord` per stage. Three stores implement `FlowRunStore`: JSON files (`FlowRunRegistry`, the default for `wvlet server`), SQLite, and Postgres. SQLite and Postgres keep stages in a `stages` table. SQLite adds missing columns at startup (the sensor-liveness columns were added this way); Postgres has no column migration yet.
- The executor rewrites the whole record on every stage state change from per-stage maps (`states`, `attempts`, `errors`), seeded from the resumed run's stages. The skipped-run path builds its own stage records.
- A stage materializes into a table (`create or replace table ... as`) on a SQL engine or on the Wvlet engine. Neither path returns a row count today. The Wvlet engine knows the rows of a table it just wrote (`TableSource.estimatedRows`); a SQL engine needs a `count(*)` on the stage table, which DuckDB and Snowflake answer from metadata but Trino and Hive may scan for.
- No engine reports the bytes of a stage table in a portable way. DuckDB's `duckdb_tables()` has only a row estimate.
- The UI fetches stage details only for each flow's latest run (`getRun` per flow) and polls `listRuns` with a limit of 500. A per-stage baseline needs the stages of earlier runs too.
- `listRuns` is called only by the UI and the client SDK. `wvlet flow session show` reads the store directly.

## Design

Lane: **Standard**, because the run-store schema changes (new stage columns in SQLite and Postgres, new fields in the JSON records).

User flow:

- An operator opens Flows to check whether today's pipeline is on time.
- Each stage node now shows a thin SLO bar: this run's stage time against the median ± MAD of the same stage in earlier successful runs. Amber or red marks the slow step without opening anything.
- Edge thickness shows which branch carries the data; a `12.3K rows/s` label sits on edges into a running stage, so the operator sees it is moving.
- Clicking a stage opens the drawer: started, duration, rows, and a list of recent runs of that stage as SLO bars with their row counts.
- Runs recorded before this change have no timings: nodes show no bar and edges keep the default width, and the drawer says "no timings recorded for this run".

Decisions:

- **Run store:** `StageRunRecord` gains three optional fields: `startedAtMillis`, `finishedAtMillis`, `rows`. All default to `None`, so old JSON records and old SQLite/Postgres rows read unchanged. SQLite adds the columns through its existing migration. Postgres gets its first migration: `alter table stages add column if not exists` at startup (a data-storage migration, tested against a table created with the old schema).
- **Timing:** a stage's start is its first attempt's start in this run; its finish is when it reaches a terminal state. Retries and `wait until` polling count toward the stage's time, since that is what delays its readers. A stage reused on resume keeps the timings and rows of the run it came from. The executor keeps start, finish, and row maps next to `attempts`, seeded from the resumed stages.
- **Rows:** counted once after a successful materialization, after the finish time is taken, so counting never adds to the stage time. Sources: the Wvlet engine's table metadata, a `count(*)` of the stage table on DuckDB and Snowflake (metadata reads), and the item count for activity stages. Trino and Hive stages record no rows for now, to avoid a scan per stage. Stages with `save to` / `save as view` targets record no rows. A failed count leaves rows empty and never fails the stage.
- **Bytes: not recorded.** No engine reports them portably; edge width uses rows. The plan's "bytes" stays a follow-up for when engines report table sizes.
- **API:** `StageRunInfo` gains the same three fields. `FlowRunListRequest` gets `stageRunsPerFlow: Int = 0`, and `FlowRunSummary` a `stages` list filled for the latest N runs of each flow. The UI asks for 12, which bounds the payload and gives it the stage history for baselines. Default callers get the same response as today.
- **CLI:** `wvlet flow session show` is unchanged in this PR; printing durations and rows there is a follow-up (it would also update `for-ai-agents.md` and the bundled skill).
- **Edge width:** proportional to log10 of the source stage's most recent row count from any run (so edges keep their width while a new run starts), from 1.5 px to 6 px. A table read from outside the flow (a source node) has no row count, so its edges keep the default width.
- **Rows/s:** on an edge into a running stage, the upstream stage's rows divided by the running stage's elapsed time. This is the stage's average input rate, not a live counter; the label says "rows/s in".
- **Stage SLO bar:** `Baseline.of` over the durations of the same stage in earlier runs where that stage succeeded and has both timestamps (a failed run can still hold successful stages), drawn with the shared `SloBar` inside the node, below the state line. A running stage shows the striped bar, which turns amber or red once past its band (Flows stage bars only); fewer than 3 earlier runs show the plain fill.
- **Drawer:** facts gain started, duration, and rows; a "Recent runs of this stage" list reuses the lane drawer's history rows. The placeholder note goes away.
- **UI rules:** new edge, label, and node styles use `--uni-*` tokens and uni-ui components (`Tooltip`, `Badge`); UI text writes the product name as "Wvlet". Visual changes are shown at the prototype gate with screenshots of seeded run history: edge widths, a rows/s label on a running stage, node SLO bars in the three tones, and the stage drawer.
- **Docs:** `website/docs/usage/ui.md` (Flows section), `design/server.md` (Monitoring: the stage fields and `stageRunsPerFlow`), and the Delivery section of the jobs-to-be-done plan.
- **Tests:** stage-field round trips in all three stores, including reading a record without the fields; executor tests that a stage records times and rows; `FlowLayout`/edge-width and stage-baseline tests in the UI module.

## Alternatives and Why Not?

- **Count rows with a separate query from the UI.** It puts load on the engine for every viewer and is wrong after the stage table is dropped. The executor already holds the table and the engine.
- **A new `getStageHistory(flow)` endpoint.** It duplicates `listRuns`, and the UI already polls `listRuns`; one flag keeps a single source of runs.
- **Compute stage baselines on the server.** `Baseline` lives in the UI and the flow lane baseline is computed there; moving both belongs with PR 2's server-side signature history.
- **Edge width proportional to rows (linear).** One large stage flattens every other edge to the minimum; log scale keeps differences visible.

## Preferences learned

- Context: a running stage past its usual band. Chose: keep it blue until it finishes. User chose: tint stage bars amber or red while they run, in Flows only. Principle: a problem should be visible while it can still be acted on.

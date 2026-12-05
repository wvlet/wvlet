# cdp-bench: freshness and maintenance records (M1)

## Goals

- Report how fresh each strategy keeps its outputs, not only how long a step takes: per epoch and stage, pipeline lag (commit − `received_at`) and end-to-end lag (commit − `event_time`) at p50/p95/p99, and the journeys' reaction time.
- Report what maintenance each strategy did per table and epoch: a refresh action, rows inserted/deleted/carried, state bytes and versions, and the step's CPU-seconds and peak memory.
- Give a run a `target_lag_sec` and report how often each strategy meets it; M3's sustainable-rate sweep builds on the same clock.

## Background

- The harness records compile and execute time per step (`metrics.tsv`); freshness, resources, and state size are listed as "later" in `plans/2026-12-04-cdp-bench.md`.
- A run replays a recorded stream, so arrival times are on the dataset's clock, not the machine's. Wall-clock commit times can't be subtracted from `received_at` directly.
- Prep and journey are each one transaction block, so per-flow CPU and memory can't be separated inside a block; row counts and state can, from the L-Store files each table keeps.
- `CdpBenchArm.rows` goes through the executor's default 40-row display limit, so agreement checks on generated datasets compared only the first 40 rows of each table.

## Design

- Lane: Express (test-scope harness and docs only; the direction is the approved roadmap row M1).
- Replay clock: epoch `b` is ready at its cutoff; it starts at `max(cutoff, previous journey commit)` (the queue delay is the backlog) and each stage commits after its measured duration (compile + execute). Commit times are on the dataset's clock, so lags compare with `received_at` and `event_time`.
- Stages are the protocol's steps: `prep` (events, identity, profiles, window, audiences) and `journey`. The lags of an epoch are over the events it accepted, measured to each stage's commit.
- Reaction time: per intent, journey commit − the time it became due (the wait it ended). Entry reaction is left out: which cart made a customer eligible isn't well defined after merges.
- Target lag: an epoch meets `target_lag_sec` when its stage commit − `prev_cutoff` (the staleness just before the commit) is within it. Default: twice the interval.
- Maintenance per output table and epoch, from the table's L-Store files before and after the step: rows in new files are inserted, in removed files deleted, in kept files carried; state bytes are the live files' bytes; versions are the table's commit count.
- Refresh action by the flow that maintains the table: `reinitialize` at init, `full` for recompute flows, `incremental` for maintained ones, and `no_data` for a maintained table in an epoch that sealed nothing.
- CPU-seconds (process CPU) and peak heap per step, repeated on each table of the step.
- Outputs: `freshness.tsv`, `maintenance.tsv`, and a per strategy/stage summary with the target hit rate; `run.tsv` records `target_lag_sec`.
- Reads return all rows, so strategy agreement on generated datasets covers whole tables.
- Tests: the replay clock and percentiles with hand-derived values; invariants on the tiny and generated runs (lags non-negative, journey after prep, L0 rewrites what L1 carries).

## Alternatives and Why Not?

- Machine wall time as commit time: not comparable with replayed arrival times, and it rewards slow replays.
- Per-flow CPU by running each flow in its own block: breaks the one-version-per-step protocol.
- Logical row diffs (`except` between versions) for inserted/deleted: costs a scan of every table per epoch and hides physical rewrites, which is the work being measured.

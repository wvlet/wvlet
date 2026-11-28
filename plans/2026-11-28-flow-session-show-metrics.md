# Stage durations and row counts in `wvlet flow session show`

## Goals

- Answer "which stage was slow, and how many rows did it produce?" from the terminal. #2613 records both per stage, but only the server UI shows them.

## Background

- The command reads the run store directly and prints one line per stage: name, state, attempts, then the sensor wait and the error if any.
- Start, finish, and rows are optional. Runs recorded before #2613 have none. A running or retrying stage has a start and no finish. Rows are missing for engines that don't count, failed stages, counts that missed their grace period or were cut short by a cancel, and stages that save to their own target (so every `wvlet build` stage). An empty stage on the Wvlet engine also has none (found while testing; the recording is unchanged here). A missing count is not 0 rows ([ADR](../adr/2026-11-28-flow-stage-row-counts.md)).
- A stage's time includes retries and `wait until` polling. A stage reused on resume keeps the numbers of the run it came from.
- A crashed process leaves its stages "running" with no finish; the record is stale once its lease expires.
- Every caller so far prints to stdout for people; there is no machine-readable form.

## Design

Lane: **Standard**, because it changes user-facing output whose format the user has not chosen.

User flow:

- An operator whose pipeline was slow or wrong finds the run with `wvlet flow session list`, then runs `wvlet flow session show <run_id>`.
- Each stage line shows its duration and rows next to the attempts, so slow or empty stages stand out without opening the server UI:

  ```text
    stage src          success    attempts: 1  duration: 850ms  rows: 1,500,000
    stage joined       running    attempts: 2  elapsed: 1m12s
    stage old          success    attempts: 1
  ```

- The command only reads, so there is nothing to undo.

Decisions:

- **Fields follow `attempts:` as labeled text, only when recorded.** A missing value prints no label, so a pre-#2613 run prints exactly today's lines. `rows: 0` prints when 0 was recorded.
- **Duration** is finish minus start, with both recorded: `850ms`, `21.6s`, `4m05s`, `1h02m` (sub-second precision, since many stages are short).
- **Elapsed** is the label for a running or retrying stage, counted to now. It is left out when the run is stale or finished, because nobody knows when the stage stopped.
- **Rows** are exact with thousands separators, not `1.5M` as in the UI, so counts can be compared between runs.
- **A stale run** prints `state: running (stale)`, as `session list` does, which explains the missing elapsed time.
- **The sensor wait and the error stay last**, unchanged.
- **Docs:** `flow.md` (the sensor paragraph and the CLI section), one row for `flow session` in the bundled skill's `references/cli.md`, and a matching line in `for-ai-agents.md`. The two are separate hand-written sources; neither mentions `flow session` today.
- **Tests** capture stdout for recorded values, a pre-#2613 record, a finished stage with times but no rows, running and retrying stages, a stale run, and zero rows.

## Alternatives and Why Not?

- **An aligned table with `-` for missing values.** Easier to scan down a column, but it changes every line for old runs too, and the free-text error and sensor wait don't fit in columns.
- **A `--format json` option.** Useful for scripts and agents, but a separate feature.
- **Compact `1.5M` rows.** Matches the UI, but hides small differences.

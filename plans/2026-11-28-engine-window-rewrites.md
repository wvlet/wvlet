# Window-function optimization in the Wvlet engine (#2632)

## Goals

- Run window queries faster with the rewrites of Lindner et al., "Window Function Optimization: Co-Evaluation and Other Techniques" (PVLDB 19(11)), without changing any result row.
- Meet the issue's bar: each rewrite is a toggle, measured on and off, and none makes a query slower beyond A/A noise.

## Background

- The engine already had the paper's headline case, `rank() <= k` as a per-partition top-N (`window_top_n`, #2385), and filters on plain partition columns moved below windows.
- The issue says windows don't spill. They do since #2605, so a rewrite must not move a window off the spilling path.
- No TPC-H or TPC-DS golden plan changes; the gains are on window shapes the benchmarks lack, so a window suite over TPC-H data measures them.

## Design

- **Lane: Standard** — new planner behavior over several passes; no always-gate area, no UI.
- What a user notices: the same query and rows, fewer rows read or sorted. `explain` shows the rewrite. To back out, disable its toggle in `wvlet.engine.optimizer.disabled`.
- `collapse_window_frames` (Eq 6): frames of one row become projections.
- `window_partition_filters` (Eq 7, 8): filters the partition keys determine move below the window. A date comparison adds its whole-partition bound on the column itself, so row groups are pruned.
- `window_semi_joins` (Eq 11, 12): semi and anti joins on partition keys move below the window.
- `reduce_window_keys` (Eq 1–3): determined partition and sort keys are dropped, keeping the key a window spills by.
- `window_top_n_prefix` (Eq 14): the top-N also bounds dense_rank() and windows with running calls. These keep the spilling path instead of the streamed top-N.
- Tests compare rows with DuckDB and with the unoptimized plan. Lean proves that a filter with one value per partition commutes with any window; which filters qualify, and the derived bounds, are tested against DuckDB only.
- Already covered: Eq 13 (no PARTITION BY) by `window_top_n`, Eq 4 by the engine's one-aggregate path for whole partitions.
- Supersedes one point of the [window top-N ADR](../adr/2026-11-24-engine-window-top-n.md), which left dense_rank() and other calls unbounded: a call that reads only up to the row's peers can't see the dropped rows, and dense_rank() is bounded by distinct keys.
- Risks, and the rule: Eq 14 has no cost model, and stands on runtime give-ups (the chunk check of the streamed top-N, the dense_rank() work budget) instead of the paper's HyperLogLog threshold; a semi join may now run below a rank bound, where it reads more rows. A rewrite ships on only if its adverse queries (q10–q15 of the window suite) are within A/A noise; otherwise it gets a guard or ships off.
- Measurement: spark2, SF10, `EngineWindowBench` with 10 runs (A/A, all on/off, each toggle), DuckDB times and row contents, planning time, and TPC-H and TPC-DS all on/off. Results go in the PR and the ADR.
- Docs: the ADR, `design/engine.md`, and the website's engine page, which still says sorts and windows don't spill.

## Alternatives and Why Not?

- Group-by and join instead of whole-partition windows (Eq 5), and inner/outer join push-down (Eq 9, 10): cost-dependent, so they can lose; out until there is a cost model for them.
- Merge pruning and early stop inside the sort: the engine has no merge phase, and the paper measured early stop alone as no gain.
- Streaming the wider top-N: faster, but its kept rows can't spill.

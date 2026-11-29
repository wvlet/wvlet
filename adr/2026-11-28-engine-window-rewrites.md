# ADR: Rewrite window functions by their frames, partitions, and rank bounds

Date: 2026-11-28

## Context

Issue #2632 asks for the window optimizations of Lindner et al., "Window Function Optimization: Co-Evaluation and Other Techniques" (PVLDB 19(11)), without making any query slower. The engine already had a per-partition top-N under row_number() and rank() bounds ([window top-N](2026-11-24-engine-window-top-n.md)) and moved filters on plain partition columns below windows.

## Decision

- Five rewrites, each with its toggle: `collapse_window_frames` (Equivalence 6), `window_partition_filters` (7, 8), `window_semi_joins` (11, 12), `reduce_window_keys` (1–3), and `window_top_n_prefix` (14). [Columnar engine](../design/engine.md) describes each.
- A date bound of whole partitions is derived on the column (`d >= date '2020-01-01'`), not on the partition expression (`year(d) >= 2020`): it prunes row groups, costs no function call per row, and can't throw.
- `window_top_n_prefix` supersedes the part of the window top-N ADR that left dense_rank() and windows with other calls unbounded. A call that reads only the rows up to the current row's peers can't see the dropped rows, and dense_rank() is bounded by its distinct keys.
- No rewrite moves a window off the spilling path ([sort and window spill](2026-11-28-engine-sort-and-window-spill.md)): the wider top-N isn't streamed where the window could spill, reduced calls keep a shared partition key, and a collapse never leaves rankings alone.
- Windows are compared with `==`, not `sig`: a `RowFn`'s signature omits the unit of `date_trunc`, and two windows taken for one drop each other's rows.
- Equivalences 5 (group by and join), 9, and 10 (inner and outer joins) are left out: they can lose without a cost model. 4 and 13 are covered by the whole-partition aggregate path and `window_top_n`.
- Lean proves that a filter with one value per partition commutes with any window call (`formal/WvletFormal/WindowFilter/`). Which filters qualify, and the derived bounds, are tested against DuckDB, without a fixture.

## Consequences

- No TPC-H or TPC-DS golden plan changes. `EngineWindowBench` times the rewrites and an adverse case of each over TPC-H data, and `EngineWindowRewritesTest` compares rows with DuckDB and with the unoptimized plan.
- The wider top-N still materializes its input: it saves the sort and the evaluation, not the memory.
- A new window pass must keep the spilling path, and must compare expressions with `==`.

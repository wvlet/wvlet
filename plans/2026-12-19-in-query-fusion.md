# In-query fusion in the engine optimizer

## Goals

- Read a table once when one query aggregates it several times under different filters, as Athena's fusion (Bruno et al., ICDE 2022) and approximate common subexpressions (PVLDB 2026) do inside a single query.
- Targets:
  - TPC-DS q9: 15 scalar subqueries over `store_sales`, in 5 filter groups;
  - q28: 6 cross-joined global aggregates over `store_sales`;
  - q88: 8 cross-joined counts over the same 4-table join;
  - q90: 2 cross-joined counts of the same shape.
- Don't repeat the PVLDB paper's regressions (unconditional fusion slowed 7 of 26 queries): fuse only when the estimated cost doesn't grow.

## Background

- `prefetch_scalar_subqueries` (`Planner.prefetchScalarSubqueries`, #2243) already evaluates uncorrelated scalar subqueries over the *same* input (same filter) as one query, and fills `scalarResults` before binding. q9 therefore reads `store_sales` 5 times, not 15; its golden plan shows only the literals.
- `share_subquery_scans` (`SharedScans`) shares a scan between a subquery and the main query only when both filter by the same conjuncts.
- q28, q88, and q90 run each branch as its own scan (or join) and aggregation under `NestedLoopJoin[Cross]`.
- The fusion core of PR #3418 (`wvlet.lang.compiler.fusion`) works on the same `model.plan` nodes that the engine's `Planner` consumes:
  - `ExprKey` and the conjunct helpers compare expressions without printing them;
  - the masked-aggregate builders (`f(if W then x else null)`, `count_if(W)`) are `private` to `QueryFusion` today;
  - it keeps a list of aggregates that skip NULLs and refuses the others, distinct aggregates included.
- The paper's other rules map onto this engine as follows:
  - `AggregateWindows` already covers GroupByJoinToWindow in part: min, max, or avg per key, joined back. It doesn't cover sum or count.
  - JoinOnKeys (q4/q11/q74-style self joins of year totals) and UNION ALL fusion need `count_if(W) > 0` group checks or a branch-tag unpivot, so each is a rule of its own.
- The bench writes the dsdgen tables to Parquet unsorted. So the `ss_quantity` and `time_dim` ranges prune almost no row groups, and every branch scans the whole fact table.
- `design/formal-verification.md` asks new rules that depend on three-valued logic to build their models on `WvletFormal/Algebra/`. Plan #3418 also says the Lean model of the fusion laws comes with the engine PR.

## Design

Lane: **Standard**. This adds a new optimizer rule that changes plans and a new Lean model.

- **One toggle, `fuse_aggregates`**, in the "Plan setup" group of `Optimization`, listed in `OptimizerOptionsTest`. It is a rewrite of `Relation`s at plan depth 1, next to `SharedScans`. Scalar subqueries become constants when the query is bound, so the rewrite has to happen before binding.
- **What it fuses:** global aggregations (no `group by`, no `having`) in one query that read the same base input:
  - the same tables;
  - the same join conditions, compared with `ExprKey`;
  - filters that may differ.
- **Two shapes:**
  - **Scalar subqueries (q9).** This extends `prefetchScalarSubqueries`: it groups by the input with the filter set aside, and evaluates each group as one aggregation over the `or` of its filters, with masked aggregates. The results go into `scalarResults` as they do today, so no CTE is needed.
  - **Cross joins of one-row aggregates (q28, q88, q90).** The cross join becomes a single aggregation over the shared input with masked aggregates, then a `Project` that restores the column order.
  - In both, conjuncts common to every filter stay plain conjuncts, so filter and join pushdown still see them.
- **Reuse from #3418:**
  - `ExprKey` and the conjunct helpers;
  - the masked-aggregate builders, which become `private[lang]`;
  - the list of NULL-skipping aggregates.
- **Correctness:**
  - A global aggregate always returns one row, so a cross join of them returns one row before and after.
  - q28 needs `count(distinct x)`. It masks safely as `count(distinct if W then x else null)`, because the `if` gives NULL outside `W` and `count` skips NULLs. The rule allows it in the shared refusal list, so `wvlet model extract` gains it too: it gets its own case in `ModelExtractionDuckDBTest`, and `design/query-fusion.md` changes to match.
  - Other distinct or ordered aggregates, and aggregates that don't skip NULLs, are still refused.
  - A branch with a volatile call or a correlated reference is left as it was.
- **Cost guard:** a greedy clustering step adds a branch to a group only while the estimated fused cost is no more than the separate cost. The planner's existing estimates supply the row counts.
  - separate cost: Σ over groups (rows scanned × columns × c_scan + rows × c_filter) + Σ over aggregates (rows that pass × c_agg);
  - fused cost: one scan of the union of the columns + rows × masks × c_mask + rows × aggregates × c_skip + the same per-aggregate term.
  - For q88 and q90, the separate side also counts each branch's join probe.
  - Rows scanned are counted after row-group pruning, so a branch that prunes well stays separate instead of joining a full scan.
  - Fixed weights are calibrated with an A/B run. Unit tests show that q9, q28, q88, and q90 pass the guard, and that a selective branch over sorted data is refused.
- **Out of scope here, as follow-up items:**
  - JoinOnKeys;
  - UNION ALL fusion;
  - GroupByJoinToWindow for sum and count;
  - grouped aggregates with differing filters;
  - any Wvlet mask syntax (`x.filter(cond).sum`, still undecided).
- **Lean model first:** `formal/WvletFormal/Fusion/`, built on `Algebra/`. It proves:
  - a NULL-skipping aggregate (count distinct included) over `filter W` equals its masked form over a wider bag, under three-valued logic, where a NULL `W` drops the row;
  - the product of one-row aggregates equals the fused row.

  `lake exe fusion-traces` writes a fixture that `FuseAggregatesConformanceTest` replays (which aggregates mask, and the results over small bags with NULLs). A new row in `design/formal-verification.md` records it.
- **Tests and gates:**
  - rule tests for each shape and each refusal;
  - a scan-count test for q9, since its golden plan holds only literals;
  - DuckDB comparisons with NULLs in filter columns;
  - `EngineOptimizerToggleTest` with the toggle off;
  - golden plans regenerated, which change q28, q88, and q90 only.
- **Measurement:** `engine-bench tpcds --sf 10 --runs 5 --ab fuse_aggregates` on spark1 under flock. The PR body reports q9, q28, q88, and q90 on and off, and the suite total.
- **Docs:** an engine section in `design/query-fusion.md` (rule, guard, and gate) and a toggle line in `design/engine.md`. Nothing user-visible changes beyond speed and the `count(distinct)` case in `model extract`.

## Alternatives and Why Not?

- **Fuse at the wvlet-lang level, for every backend:** DuckDB and Trino plan these queries their own way. Putting the rule in the engine keeps the cost guard next to the estimates it needs.
- **Fuse whenever the inputs match (no guard):** this is the PVLDB paper's 7-of-26 regression.
- **Extend `SharedScans` to scan the `or` of the filters and re-filter each branch:** this saves the scans but still runs n aggregations over n filtered copies. Masked aggregates do it in one pass.
- **JoinOnKeys and UNION ALL in this PR:** each needs group-existence checks or an unpivot, plus golden plans and Lean cases of its own. Splitting them keeps this PR reviewable.

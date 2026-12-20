# General query fusion in the engine

## Goals

- Turn the in-query fusion of #3420 from one special case into a general rule: when parts of one query read the same input with different filters, columns, joins, or aggregates, the engine computes a covering plan once, and each part recovers its own rows from it.
- Set out how every operator fuses, or why it doesn't, and which TPC-DS queries each rule targets.
- Plan the next PR, which covers steps 1–3 of the earlier answer: the FILTER form for every aggregate, grouped aggregates, and approximate shared scans. Order the PRs after it.

## Background

- **What #3420 does:** it fuses global aggregates over the same input (q09, q88, q90) at plan setup, with `f(x) filter (where w)` per item.
  - It works on typed relations and uses bound plans only for keys and estimates (`Planner.inputKey`, `boundInput`).
  - `Fusion/Rule.lean` proves the `if` mask for NULL-skipping aggregates, and the FILTER form for any aggregate of one column (`filterClause_eq`).
  - The engine still refuses aggregates outside sum/avg/min/max/count/count_if, because `AggregateMask.filter` and `mask` share one refusal list.
- **Existing rules already cover some approximate cases:**
  - `share_ctes` computes a CTE read more than once a single time.
  - `share_subquery_scans` (SharedScans) shares a scan whose filters differ: it reads once by the common conjuncts, and each reader keeps its other conjuncts. But one reader must be a plan-time scalar subquery, the common conjuncts can't be empty, and they must be selective.
  - `share_duplicate_subqueries` computes identical aggregating subqueries once.
  - `share_in_subquery_groups` and `having_totals_from_groups` reuse one aggregation's groups for an IN or HAVING subquery over the same input (TPC-DS q70, TPC-H q11).
  - `aggregate_windows` turns a per-key min/max/avg joined back to its own input into a window (TPC-H q17, q2).
  - `self_join_aggregate` covers TPC-DS q95, and `reuse_in_subquery_aggregates` covers TPC-H q18.
- **What remains, in the current golden plans:**
  - **Self-joins of one CTE's readers on its key:** q04 reads the shared `year_total` 6 times with different `sale_type`/`dyear` filters, and joins the readers on the customer key. q11, q74 and q31 have the same shape.
  - **A per-key average joined back:** q01, q30 and q81 compare each row with `1.2 × avg` per key, with `>`. `aggregate_windows` misses them for two reasons: it handles only equalities on the aggregated value (`AggregateWindows.scala:45`), and it can't see an aggregate that has arithmetic on top.
  - **Neighbor rows by self-join:** q47 and q57 join a ranked CTE to itself on `rn = rn + 1` and `rn = rn - 1`.
  - **One aggregate per variant of a join:** q61 sums one 6-table join twice; one sum has an extra `promotion` join and filter. Its plan scans `store_sales` twice.
  - **EXISTS over the same table:** q16 and q94 run EXISTS over the fact table they filter, with `cs_warehouse_sk <>`. Their NOT EXISTS reads the returns table.
  - **Several rollup levels of one CTE:** q27 and q36 concatenate aggregations of one shared CTE at those levels.
  - **DISTINCT:** q28 isn't fused, because its `count(distinct …)` aggregation runs on one thread.
- **Unique keys:** the catalog reports them (`TableSource.uniqueKeys`; for TPC-DS, the dimension keys). Joins need this, since a join on a unique key never repeats a row.

## Design

Lane: **Standard.** It adds optimizer behavior across many queries and sets the shape of a series of PRs.

User flow (operators and query writers):
- Queries that repeat work over the same input get faster with no change to the query. `explain` shows one read feeding several parts, each with its own FILTER, mask or residual filter.
- Each rule has its own `Optimization` toggle, so a user who hits a regression can turn off that one rule.
- Every rule comes with three things:
  - its Lean model first (AGENTS.md);
  - a conformance test against the rule turned off and against DuckDB;
  - TPC-DS SF10 on/off numbers in its PR.

### The general rule: cover and compensate

- **Definition:** `fuse(A, B)` returns a covering plan F and compensations Cᴬ, Cᴮ with Cᴬ(F) = A and Cᴮ(F) = B.
  - It rewrites typed relations at plan setup, as #3420 and SharedScans do.
  - It decides on bound plans: plan keys, column ids, statistics and unique keys.
  - It recurses operator by operator. If an operator doesn't fuse, it falls back to the deepest point where the two plans still match.
- **Delivering results:** each side gets its results in one of two ways.
  - Pushed into the consumer: a FILTER per aggregate, or a residual filter over a shared read.
  - Through a shared result (`SharedResults`), when the two sides are separate consumers. The guard then counts the memory it holds.

### Per operator

| Operator | Fuses as | Compensation, or why not |
| --- | --- | --- |
| Scan | Same table, union of the columns | — |
| Filter | Common conjuncts ∧ (`or` of the residuals) | Each side keeps its residual, as a filter or a FILTER mask |
| Project | Union of the columns | Each side selects its own |
| Inner join | Same join graph and keys; inputs fuse recursively | Masks combine with AND |
| Inner join with an extra table T on a unique key of T (q61) | The fused plan left-joins T | That side's mask: T matched ∧ T's filters. Correct only because the key is unique, so no row repeats |
| Left / right join | Same join and keys; only the outer side fuses | The preserved side gets no mask on the null-extended columns; differing filters on the inner side don't fuse |
| Full join | Not fused | Each side's null-extension depends on its own filters |
| Semi / anti join (EXISTS, IN) | Same subquery input with different filters: one probe | Each side checks its own residual on the matched rows. Through `self_join_aggregate` when the condition is `<>` on the same table (q16, q94) |
| Global aggregate | One aggregation, FILTER per item (#3420) | — |
| Group by, same keys | One aggregation, FILTER per item | Each side keeps the groups where `count_if(wᵢ) > 0`. HAVING applies after that check |
| Group by, different keys | Grouping sets over the shared input | Each side reads its grouping set. Not built: q27 and q36 have no headroom (see Later PRs) |
| SELECT DISTINCT / dedup | As a group by with no aggregates | The same group check |
| Window | Only aggregate windows over the whole partition or a RANGE frame, when both residuals depend on partition keys alone | Ranking and offset functions (rank, row_number, lag/lead, ntile) and ROWS frames see the other side's rows: not fused |
| UNION ALL of branches over one input | One read, one copy per branch a row matches (an unnest of branch tags) | Each branch's consumer reads its own copies |
| INTERSECT / EXCEPT | Not fused | They join different inputs. No TPC-DS shape gains (q14, q38, q87 compare different tables) |
| LIMIT / TOP-N, volatile expressions, outer references | Not fused | |
| DISTINCT aggregates | Fused when every fused DISTINCT call takes the same arguments (`fuse_distinct_aggregates`) | `parallel_distinct_aggs` runs them in parallel |

### Cost guard

Covering cost plus each side's compensation must be ≤ the separate costs. It counts:
- rows read after row-group pruning;
- FILTER evaluation on the rows of the `or`;
- operators that run on one thread, which cap wall time;
- the memory of any shared result.

### The next PR

Scope, as chosen on the direction card: split. PR 1 is item 1 alone; PR 2 is item 2; item 3 waits for JoinOnKeys and for confirmed targets.

Lean comes first for each part: extend `Fusion/Rule.lean`, regenerate the traces, then implement.

1. **FILTER form for more aggregates** (`fuse_all_aggregates`).
   - The engine's FILTER masks accept any deterministic aggregate it registers, including multi-argument ones (`string_agg(x, sep)`, `max_by`) and `array_agg`.
   - `filterClause_eq` is generalized from one column to row-valued arguments.
   - `approx_*` stays out, since its values can't be compared exactly on and off.
   - The `if` form keeps its list for `model extract`.
   - Updates `design/query-fusion.md`, `design/formal-verification.md` and the `array_agg` expectation in `FuseAggregatesConformanceTest`.
2. **The fusion core, with joins** (`fuse_joined_aggregates`).
   - `FuseAggregates` moves onto `fuse`, for scan, filter, project, inner join and aggregation.
   - Adds the extra unique-key join (left join plus a match mask equals the inner join, in Lean).
   - Also fuses cross-joined global aggregates over different join graphs.
   - Target: q61. q09, q88 and q90 keep their plans.
3. **Grouped aggregates and approximate shared scans: delivery and targets.**
   - Grouped fusion needs two consumers to read one aggregation, through a shared result, or the JoinOnKeys rule that joins them on the keys. Its TPC-DS targets (q04, q11, q74, q31) all have the JoinOnKeys shape.
   - Generalizing `share_subquery_scans`:
     - drop its plan-time-subquery requirement;
     - allow empty common conjuncts, with the `or` of the residuals as the shared filter.
   - That has no confirmed TPC-DS target. The remaining repeated fact reads differ in joins (q05) or read the whole table (q23).
   - Its likely targets are plan-time subqueries that #3420 leaves unfused. The PR starts by listing those from the planner's logs.

Later PRs, one rule each:
- **JoinOnKeys:** grouped fusion with the `count_if(wᵢ) > 0` check, for readers of one input joined on its keys (q04, q11, q74, q31).
- **Extend `aggregate_windows`:** comparisons other than `=`, arithmetic over the aggregate, and sum and count (q01, q30, q81).
- **Neighbor joins to lag/lead** (q47, q57).
- **Grouping sets for rollup levels concatenated over one input** (q27, q36): measured and dropped (2026-12-20).
  - Only q27 and q36 have this shape. q05, q70, q77, q80 and q86 use `rollup`, which already runs as one aggregation feeding the coarser levels (`GroupingSetPartials`).
  - Upper bound on spark, SF10, warm, 3 interleaved runs of 30: keeping only the finest level, which skips the coarser aggregations entirely, moved the median from 91.0 to 87.0 ms for q27 and from 86.3 to 85.0 ms for q36, inside the 83–95 ms spread.
  - The repeated aggregations read small inputs: q36's CTE is already grouped to about 100 rows, and q27's is the filtered join. Revisit only for a workload that concatenates rollup levels over a large input.
- **UNION ALL fusion with branch copies:** waits for a workload that shows it.
- **Parallel DISTINCT aggregates:** lets q28 fuse.

## Alternatives and Why Not?

- **Keep adding one-shape rules:** the existing rules already overlap, and each new shape costs a new rule. Existing rules that the core can express move onto it later, each behind its own toggle and only when its plans stay the same.
- **Fuse on runtime plans after binding:** the rewrites that use plan-time evaluation (scalar-subquery prefetch, SharedScans) run before binding. One core at plan setup, with bound keys and estimates, serves both.
- **Fuse unconditionally:** the PVLDB paper saw 7 of 26 queries slow down, and q28 here ran 1.63× slower.
- **Always spool the covering result:** that buffers whole fact tables (q23). Spool only when the guard counts the memory; otherwise push the compensation into the consumer.

# Query fusion

`wvlet model extract` proposes shared models for the work that several queries repeat, and rewrites each query to read its model. The fusion is in [`wvlet.lang.compiler.fusion`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/) in `wvlet-lang`, so every CLI has it; the command is [`WvletModelCommand`](../wvlet-cli-core/src/main/scala/wvlet/lang/cli/WvletModelCommand.scala). The plan is [`plans/2026-12-19-query-fusion.md`](../plans/2026-12-19-query-fusion.md).

## Contract

- Fusion works on parsed plans, not typed ones: query logs name tables the local catalog doesn't have. Columns match by name, tables by name, and aliases by the table they name ([`QueryBlock`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/QueryBlock.scala)). Expressions compare by [`ExprKey`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/ExprKey.scala), never by printed SQL, and a subquery or volatile call has no key, so it never fuses.
- A rewrite returns the original rows or isn't proposed. A query is left out, with its reason in the report, whenever a rule can't show that:
  - Aggregate fusion masks only sum, avg, min, max, count, and count_if, which skip NULLs, and their distinct forms (`count(distinct x)`), as `f(if W then x else null)` or `count_if(W)` ([`AggregateMask`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/AggregateMask.scala), shared with the engine rule). Any other call over a non-key column under a mask (`array_agg`, an unknown function) leaves the query out: the `if` form would change its value.
  - A grouped query whose filter differs from the shared one is restored by `count_if(W) > 0`. Without it, a masked aggregation returns groups that only the other queries' rows formed.
  - Join conditions (and filter conjuncts over two tables) must be equal across the fused queries. Otherwise the model's `or` of them would compute a cross join.
- `where W` drops rows where `W` is NULL, as the original filter did. Keep compensations as filters over flag or count columns, never as `W = true` or `coalesce`.
- Only the outermost block of each query fuses; the nodes above it (`order by`, `limit`, `add`, ...) stay in the rewrite as they were, so a query whose tail reads anything but its output columns (SQL's `order by sum(x.b)`) is left out.
- A rewrite reads the model only by names: grouping keys and every column are named in the model's `select`, and a query is left out when it reads a model or value its own file defines.
- Masks print with existing functions, so the output is Wvlet any release parses. The formatter writes `count_if((c = 1))`: in a call, `c = 1` would otherwise name an argument.

## Engine rule

The engine fuses inside one query too ([`FuseAggregates`](../wvlet-engine/src/main/scala/wvlet/lang/engine/plan/FuseAggregates.scala), toggle `fuse_aggregates`), on typed plans at plan setup, before scalar subqueries are bound to constants. The plan is [`plans/2026-12-19-in-query-fusion.md`](../plans/2026-12-19-in-query-fusion.md).

- It fuses only global aggregations (no grouping, no HAVING) that are uncorrelated scalar subqueries, or inputs of a cross join, whose inputs bind to the same plan once their top filters are set aside (`Planner.inputKey`). Conjuncts common to every member stay plain conjuncts; the rest become the masks and their `or`.
- Masks come from `AggregateMask` alone, in its FILTER form (`f(args) filter (where W)`, `AggregateMask.filter`), which the engine evaluates without visiting the rows outside W; `model extract` prints the `if` form. With `fuse_all_aggregates`, the FILTER form takes any aggregate the engine binds, NULL-skipping or not, ANDing W into a call's own FILTER; but an aggregate that runs on one thread (not two-phase: DISTINCT, ordered, `array_agg`, `string_agg`, `max_by`, …) keeps its own read, like DISTINCT. An item the form refuses keeps its subquery out of the fused read, which still merges with subqueries of the same exact input. Grouped inputs, HAVING filters, and DISTINCT aggregates never fuse: an aggregation with a DISTINCT aggregate runs on one thread, and fused, the other members' rows would reach it too (q28 ran 1.6x slower).
- The cost guard compares the estimated time of the members' separate reads with one fused read: rows read after row-group pruning (`Stats.partRanges`, by ranges or equality; a fused read prunes only when every member prunes parts of the same column), plus each aggregate on the rows its filter keeps and, fused, every FILTER on the rows of the `or`. Cross-join inputs become scalar subqueries only when the guard would fuse them. Its weights are fixed in `FuseAggregates`.
- The masking laws are the Lean model `formal/WvletFormal/Fusion/` ([formal-verification](formal-verification.md)).

## Gates

- `./sbt "langJVM/testOnly *QueryFusionTest *ModelExtractionDuckDBTest"`. The DuckDB test runs each query and its rewrite and compares rows over data with NULLs in filter and key columns and groups only one query keeps. Add a case there for every new rule or operator.
- Engine rule: `./sbt "engineJVM/testOnly *FuseAggregatesConformanceTest"` replays the Lean fixture (`cd formal && lake exe fusion-traces`) with the toggle on and off, checks the FILTER form against the model's `filtered` values for every traced aggregate, and scan counts (one read when fused, separate reads for aggregates that run on one thread (`count(distinct x)`, `array_agg`, `string_agg`, `max_by`), and for filters whose row-group pruning the `or` would lose), and compares with DuckDB. TPC-DS q09, q28, q88, and q90 run in `EngineTPCDSTest`; q28, q88, and q90 change golden plans.

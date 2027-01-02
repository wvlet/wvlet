# Engine optimizer

This page owns what makes a plan change sound: how expressions are bound and compared, what a rewrite must preserve, how estimates are read, and how shared CTEs are planned. What each pass does and when it fires is in the Scaladoc of its object in `runtime/` and of its toggle in `Optimization`. Stages, toggles, and gates are on the [engine page](engine.md).

## Where a rewrite goes

- A rewrite for speed is a pass of `Optimizer` over the `RuntimePlan`, not a compiler phase, which would change the SQL generated for other engines. Expressions simplify as they are bound (`BoundExprSimplifier`), so that every pass sees folded literals.
- Passes are an ordered list with no memo or rule search, and join order is the only cost-based search ([why](../plans/2026-11-22-engine-optimizer-framework.md#alternatives-and-why-not)). A walk that every node passes through (`PruneColumns`, `PushDownFilters`, `Stats.rows`, `Lowering`) matches `RuntimePlan` without a wildcard, so that a new node fails the build. A recognizer may end in one only where it means that the rewrite doesn't apply.
- A shared CTE body is optimized before its readers' filters are known. A pass whose decision reads estimates that those filters change also goes into `Optimizer.afterReaderFilters`.
- Memo tables keyed by logical plan nodes miss the copies that `transform` and `Binder.expandTemplatesIn` make. `PlanMemo` also finds a recorded copy; the tables that aren't one are identity maps.
- `WvletEngine.runtimePlan` uses a new `Planner` per call: share one `Planner` when building plans by hand in tests.

## Binding and expression identity

- **Match by id, print by `display`.** The binder matches aggregate calls, group keys, and window calls by `ExprId` (the same call); the passes match conditions and keys by `ValueId` (the same value), which a volatile or opaque expression has none of, so it matches only itself (`ValueId.key`, `ValueId.same`). Literal counts are keyed by `ExprId`. Passes that compare plan expressions with `==` (shared conjuncts, window keys, repeated filters) go through `VExpr.equal`, which never matches a volatile expression, not even itself; `==` compares row functions' closures by reference, so it doesn't merge calls over other subquery rows. `display` is text for plans and errors: `DisplayTextTest` fails on a read of it that doesn't print. The one text in a key is a dynamic lambda's, which only makes its key stricter. `==` compares functions by reference.
- **Volatile calls** are never folded, shared, or moved: ask `PushDownFilters.isDeterministic`. A lambda is volatile by its unbound body (`Binder.callsVolatile`), as it may be bound only when rows arrive.
- **`VExpr.id`** (`ExprId`) is a structural identity. A new field of an expression goes into its `id`, or into `ExprSamples.excluded` with the reason.
- **Shared across threads.** The parts of a pipeline share one `VExpr` tree, so an expression holds no mutable state except a cache that is safe to race (`Const`, and the last pattern of a regexp call) or locked (`RegexOptions`).
- **Columns are in `children`.** Pruning and remapping see no other reads.
- **Unbound expressions** are matched by `SourceKey`, never by generated SQL, which drops and merges parts of them.
- **Arguments are read or rejected**, never dropped. Declare in `ArgCount` only the counts whose arguments the function reads, even when DuckDB takes more. An aggregate's or window function's argument is read per row, or `ArgumentRules` rejects what isn't a constant.
- **Regular expressions** have RE2's syntax and DuckDB's options. Never pass a user's pattern or replacement to the platform untranslated: `RegexOptions` compiles them through `RegexSyntax` and `RegexFolding`. Scala.js rejects `(?m)^`, and class members under `i` that `RegexFolding` doesn't know, such as `\p{..}`, which are approximate on the JVM; on Native, `(?m)^` doesn't match after a final newline.

## What a rewrite must preserve

- **NULL and three-valued logic.** [Formal verification](formal-verification.md) lists the rules with a Lean model, among them where a conjunct or a runtime filter may pass a join: change the model first.
- **Unique keys may hold NULLs.** A declared key makes rows unique only where `TableSource.noNulls` is true, an inner join on the key drops its NULLs, or the key is only looked up, as a NULL matches nothing. `noNulls` comes from the data's statistics, never from a declaration such as `not null`, which not every write checks. A NULL-padded side of an outer join keeps no key.
- **Equal keys may be different values.** As in SQL, `-0.0` and `0.0` are equal (`Doubles` is the one definition of the order and equality of doubles), and `atan2(x, -1)` tells them apart. So are `1 month` and `30 days`, which print differently. A rewrite that moves an expression across a grouping, or takes it from one row for all rows with equal keys, asks `EqualKeys`. Adding `0.0` isn't a no-op either.
- **Errors.** An expression evaluated on rows that the query would have dropped must not fail (`EagerAggregation.safe`, `Selection.isSafe`). A constant expression that fails stays unfolded, so that it fails only when rows exist.
- **Duplicates.** Min, max, and avg survive a join that repeats every row of a group alike; sums and counts don't. An aggregation without keys returns a row over no input.
- **Reading a table twice** is allowed only for a scan or a shared CTE read under deterministic filters and projections: a sample would draw other rows. Give the copy new column ids (`RenewColumnIds`), also below a union: runtime filters and lowering find a scan by the ids of its columns.
- **Window calls keep what their operators need**: a shared PARTITION BY key, by which a window spills, and a sort key for a ranking, by which `window_top_n` bounds it. No window rewrite takes a window off the spilling path.
- **Planning time.** Bind, rewrite, or ask about each input once per level: twice doubles with every join, CTE, or step of a flow. Keep the answers by node (`DependentGroupKeys.UniqueColumns`), visit a CTE's body once, and bound what can't be remembered, such as the nodes that a substitution repeats (`PushDownFilters.repeatsTooMuch`) or the join searches of one tree (`ReorderJoins`). `EnginePlanningTimeTest` has queries of many steps.
- **Samples.** Every reader of a sample must see the same rows. Its seed is its number in the query by span, and a percentage sample also depends on the parts it is read in: `PercentageSampleOp` draws from `PipelineStream.current` as it is constructed. Code that copies a pipeline's operators sets the stream of each copy. A walk that rebuilds operators needs a case for it, or it draws other rows, and its `Pipeline.map` must count as work, or the rows below are read unsampled. Samples have no toggle: off would return wrong rows.

Rejected, so don't rebuild without a new measurement: a groupjoin operator (only TPC-H q13 could gain, [profiles](../plans/2026-11-28-engine-group-join.md)), and Equivalences 5, 9, and 10 of the [window paper](../plans/2026-11-28-engine-window-rewrites.md), which can lose without a cost model.

## Estimates and join order

- `Stats` (over the `RuntimePlan`) and `CardinalityEstimator` (over operators, with the shared formulas) stay separate. Merging them changes plans, which takes a toggle and an A/B rather than a refactor.
- Know which estimate a decision reads. `Stats.rows` passes source rows through filters, joins, and aggregations; `Stats.treeRows` estimates all three. The join search takes its inputs from `Stats.filteredRows`, lowered for inputs that aggregate and for rank bounds (`RankFilterRows`, which `rows` and `treeRows` don't apply). Build sides outside the search read `treeRows` (`Stats.buildRows`, `join_tree_build_estimates`), except an outer join whose right input aggregates. Outer and semi joins with such an input keep the cautious `JoinOrderOptimizer.SwapBuildRatio`.
- Join costs leave out the aggregation above and row widths. Widths were tried and made some queries slower; `EagerJoinOrder` covers the aggregation.
- A table that declares a unique key is taken to declare all of them (`TableSource.uniqueKeys`).
- A sampled distinct count is used only when both sides of a join key have one and neither has an exact count. Against an unknown side, a column clustered in the file would look like it has few values.
- Golden plans use small data, where string columns have exact distinct counts. Check an estimate change at a larger scale ([golden plans](engine.md#golden-plans)).

## Shared CTEs and replanning

- Planning computes the shared CTEs that joins read, to order those joins by exact row counts. So `explain` runs them, as it runs uncorrelated scalar subqueries, an error in their bodies is raised while planning, and a CTE read only in part is computed in full.
- Readers' filters that move below a body's own filters must not throw on the rows those drop (`Selection.isSafe`).
- A column added to a CTE body after some readers were bound goes last: they read the columns before it (`SharedCTE.readerSchema`).

## Tests

- `ExpressionIdentityTest`, `ExprIdTest`, `FunctionArgumentsTest`, `RegexOptionsTest` (over `RegexCases`), and `VolatileLambdaTest` also run on Scala.js and Native. `EngineExpressionIdentityTest`, `EngineFunctionArgumentsTest` (also over `RegexCases`), and `EngineSourceKeyTest` compare with DuckDB.
- Give a pass a test that it fires and one for each refusal. TPC data has no NULLs in its unique keys, so golden plans and conformance don't notice a missing NULL guard: use a nullable unique column (`EngineNullableKeysTest`). No golden plan covers the rewrites of the window paper (`EngineWindowRewritesTest`).
- `OptimizerOptions.validatePlans` runs `PlanValidator` after each pass.

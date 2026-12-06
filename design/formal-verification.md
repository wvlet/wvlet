# Formal verification (Lean)

This page owns the rules that keep the Scala code in sync with the Lean models under `formal/`. What each model proves, its layout, and its known gaps are in [`formal/README.md`](../formal/README.md).

## How it works

- `formal/` is a standalone Lean 4 project, not part of sbt. Install [elan](https://github.com/leanprover/elan); `formal/lean-toolchain` pins the version.
- Each model has a `lake exe <name>-traces` executable that writes a JSON fixture. A Scala conformance test replays the fixture against the real code.
- `cd formal && lake build --wfail` checks every proof; warnings, including `sorry`, fail the build.
- The `Formal` workflow fails when a committed fixture is stale.

## When changing X, update the model first

For every row: update the Lean model first, regenerate the fixture with `cd formal && lake exe <traces>`, and run the conformance test.

| When changing | Model | Regenerate | Run |
| --- | --- | --- | --- |
| Activity state transitions (`ItemStore`, `TaskQueue`, `BatchExecutor.recoverItems`) | `WvletFormal/Activity/` | `activity-traces` | `./sbt "runnerJVM/testOnly *ActivityModelConformanceTest"` |
| `unify`, `findCommonType`, `canCoerce`, or `widen` in `TypeInference` | `WvletFormal/Typer/Coercion.lean` | `typer-traces` | `./sbt "langJVM/testOnly *TypeCoercionConformanceTest"` |
| `arithmeticType`, `equalityType`, `comparisonType`, or `logicalType` in `TyperRules` | `WvletFormal/Typer/Operators.lean` | `operator-traces` | `./sbt "langJVM/testOnly *OperatorTypingConformanceTest"` |
| `ModelOrder` (edges through ephemeral models, selectors, `buildOrder`, `findCycle`) | `WvletFormal/ModelBuild/` | `model-build-traces` | `./sbt "langJVM/testOnly *ModelBuildConformanceTest"` |
| `SQLBlock.accepts`, or which plan node maps to which `FoldOp` in `SqlGenerator.relation` | `WvletFormal/SqlFold/` | `sql-fold-traces` | `./sbt "langJVM/testOnly *SqlFoldConformanceTest"` |
| A rule in `RewriteExpr` | `WvletFormal/Rewrite/` | `rewrite-expr-traces` | `./sbt "langJVM/testOnly *RewriteExprConformanceTest"` |
| How a name resolves (`Scope` add/enter, `GlobalSymbolIndex.visibleEntries` or `findFirstAnywhere`, `Context.findSymbolByName`, the identifier rule in `TyperRules`, `RelationRefResolver.resolveTableRef`) | `WvletFormal/NameLookup/` and the [precedence](#name-lookup-precedence) below | `name-lookup-traces` | `./sbt "langJVM/testOnly *NameLookupConformanceTest"` |
| Where the engine's `PushDownFilters` moves a conjunct over a join (the `Join` case of its walk), and which LEFT joins it turns into inner joins (`outer_to_inner`, `rejectsNull`, the `Join` and `InnerJoins` cases) | `WvletFormal/Pushdown/` | `pushdown-filter-traces` | `./sbt "engineJVM/testOnly *PushDownFiltersConformanceTest"` |
| How the engine binds NOT IN (the NOT IN conjunct in `RuntimeBinder`, the null-aware residual in `Planner.correlatedJoin` (`plan/PlannerSubqueries.scala`), `Binder.bindIn` over a subquery, `InList`) | `WvletFormal/NotIn/` | `not-in-traces` | `./sbt "engineJVM/testOnly *NotInConformanceTest"` |
| When `ReorderJoins` moves a LEFT join above the inner joins of its preserved input (`commute_left_joins`, in `ReorderJoins.order`) | `WvletFormal/LeftJoinCommute/` | `left-join-commute-traces` | `./sbt "engineJVM/testOnly *LeftJoinCommuteConformanceTest"` |
| Which joins carry conjuncts across their keys in `PushDownFilters` (`join_key_filters`), and which join inputs take runtime join filters (`Lowering.filteredProbe`, `runtime_join_filters` / `row_join_filters`) and which nested join inputs below the probe side pass them on (`Lowering.passesFilter`, `build_side_join_filters`; proved in `Probe.lean`, checked by a table test in `EngineRuntimeJoinFiltersTest`, not replayed from the fixture) | `WvletFormal/JoinKeyFilter/` | `join-key-filter-traces` | `./sbt "engineJVM/testOnly *JoinKeyFilterConformanceTest"` |
| `FactorOr` (`Normalize`), the filters an `or` implies on inner join inputs (`or_implied_filters` in `PushDownFilters`), or a `VExpr.sig` they match conjuncts by | `WvletFormal/FactorOr/` | `factor-or-traces` | `./sbt "engineJVM/testOnly *FactorOrConformanceTest"` |
| How the engine decorrelates EXISTS / IN (in `plan/PlannerSubqueries.scala`: `Planner.correlatedJoin` for EXISTS and IN, `planCorrelated`'s conjunct split, `Planner.decorrelateExists`) | `WvletFormal/Decorrelate/` | `decorrelate-traces` | `./sbt "engineJVM/testOnly *DecorrelateConformanceTest"` |
| How the engine decorrelates a correlated scalar subquery (`Planner.decorrelateScalar`, `emptyGroupValue`, in `plan/PlannerSubqueries.scala`) | `WvletFormal/Scalar/` | `scalar-subquery-traces` | `./sbt "engineJVM/testOnly *ScalarSubqueryConformanceTest"` |
| Where the engine reduces inner joins to semi joins (`ReduceSemiJoins`, its duplicate-insensitive contexts, or the shared CTE readers it trusts) | `WvletFormal/SemiReduce/` | `semi-reduce-traces` | `./sbt "engineJVM/testOnly *SemiReduceConformanceTest"` |
| Which self semi joins on a key with a different value become `group by k having min(x) <> max(x)` (`SelfJoinAggregate`: the matched shape, NULL handling, the keys-only form in a duplicate-insensitive context) | `WvletFormal/SelfJoinAggregate/` | `self-join-aggregate-traces` | `./sbt "engineJVM/testOnly *SelfJoinAggregateConformanceTest"` |
| Which joins with a per-key min, max, or avg of the same rows become a window over the join (`AggregateWindows`: O is I joined with other relations on I's group key alone, the aggregates it takes, the semi join it allows) | `WvletFormal/AggregateWindows/` | `aggregate-windows-traces` | `./sbt "engineJVM/testOnly *AggregateWindowsConformanceTest"` |
| Which filters and semi joins move below a window (`WindowPartitions` in `PushDownFilters`, `WindowSemiJoins`): a filter with one value per partition key commutes with any window call, and an implied one may be added below | `WvletFormal/WindowFilter/` | — (proof only) | `./sbt "engineJVM/testOnly *EngineWindowRewritesTest"` |
| Which EXISTS / NOT EXISTS pairs over the same table probe it once (`SemiAntiProbe` in `Lowering`, `semi_anti_one_probe`: an anti join over a semi join of the same table, or the reverse, on the same keys, both building on the outer rows; `HashJoinOp`'s `exclude`) | `WvletFormal/SemiAntiProbe/` | `semi-anti-probe-traces` | `./sbt "engineJVM/testOnly *SemiAntiProbeConformanceTest"` |
| L-Store's log catalog: visibility of versions with `added_seq` / `removed_seq`, the conditions of `CreateTable`, `DropTable`, `RenameTable`, `AddFiles`, and the group committer's validation against seq - 1 plus earlier transactions of the batch, replayed against `LogCatalog` in `wvlet-engine`'s `catalog.lstore` (its committer, `LogRelation`s, and `CatalogRules`); pruning files by column statistics (never drops a file holding a matching row) and `NoMatchingFileSince` (a rewrite after appends that can't match its predicate equals appending first), replayed against `CatalogSemantics.mayMatch`; partition sets (`AttachPartitionSet`): a pointer's merged statistics never skip a matching row, and removal rows, whole-pointer retires, and clones give the same visible files as inline `AddFiles`, replayed with pointers and inline against `LogCatalog` and `PartitionSets.merge`; roots: the files and statistics a read at any version gets from a root plus the replayed tail equal full replay, and a conflict check by root sets' merged statistics stays serializable, replayed by compacting after every step against `LogCatalog.compact` and `CatalogRoots`; expiry: every file and partition set a read at a retained version (at or above the floor, or a snapshot's) uses is kept, and a later floor keeps a subset, replayed against `CatalogExpiry.kept` for every floor of the partition-set runs; dropped tables: the latest drop of each name within `dropped_days` gets the floor before its drop, so expiry keeps what a restore reads, replayed by dropping and restoring each run's table against `CatalogExpiry.floorOf`, `kept`, and `RestoreTable` | `WvletFormal/LogCatalog/` | `log-catalog-traces` | `./sbt "engineJVM/testOnly *LogCatalogConformanceTest"` |
| How a federated statement is split (the runner's `FederationPushdown` and `FederationAggregation`: leaf sites, the bottom-up labels, the cut into maximal single-connector parts, the filter conjuncts it moves through inner, LEFT, semi, and anti joins, and the join inputs `FederationShipping` inlines into a remote part); the test replays each conjunct's side against `FederationPushdown.side`, the filter movement and cut of each statement against `FederationPushdown.pushFilters` and `FederationSplit`, and the shipping and cut of each shipping statement against `FederationShipping.ship` (semi and anti joins are subqueries in the runner and stay on the engine); eager partial aggregation below an inner join, replaying the aggregated input and its keys against `FederationAggregation.plan` | `WvletFormal/Federation/` | `federation-pushdown-traces` | `./sbt "runnerJVM/testOnly *FederationPushdownConformanceTest"` |

## Cross-model rules

- Conditions with the same `VExpr.sig` must have the same value; `FactorOr` depends on it.
- The decorrelate fixture also replays the pushdown model's semi and anti join cases. A change to how `PushDownFilters` moves a conjunct over a semi or anti join also runs `lake exe decorrelate-traces` and `DecorrelateConformanceTest`.
- New 3VL-sensitive engine rules build their models on `formal/WvletFormal/Algebra/` (bag algebra with SQL three-valued logic).

## Name-lookup precedence

Term names and type names never compete. A bare identifier in an expression resolves to the first of:

1. A binding of the current scope. `Scope.add` shadows; `Scope.enter` binds only an unbound name. A child scope sees a snapshot of its parent.
2. The visible top-level definition (preset, default package, the unit's own package, an imported package or one of its enclosing packages) whose file basename sorts first. Within a file the newest wins.
3. After `import x`, a definition named `x` in any package, the first by basename.
4. A column of the input relation, including virtual columns. In the Typer, a model's parameters are input columns too.

A column shadows a function definition found by 1–3, unless its completion is running. A column of known type (`hasKnownType` in `TyperRules`) also shadows a model argument that isn't a relation: GenSQL has already replaced the arguments in a model's body, so a name left there is the column, and a caller's parameter must not give it its type. The argument still hides the definitions of 2 and 3. Any other definition shadows the column.

`from x` resolves to a CTE or flow stage of the enclosing query (the later one), then the symbol of 1–3 (model, table value constant, or `as` alias), then a table declaration or the catalog. A plain val, or a symbol being completed, leaves `x` unresolved. `a.b` skips the symbol lookup. When `a` names a catalog of the session (a profile connector, or a database imported on the in-process engine, which carries site `engine` in its `ConnectorCatalogEntry`), `a.b.c` resolves in that catalog whatever connector is active and no table declaration binds it; otherwise a declaration bound to `a.b` and then the active connector's catalog.

Deliberate, not bugs to fix: `val age = 3` changes the type of `select age`; `enter` never shadows, so a model re-declared in a for-loop body is the outer one; packages don't rank definitions (basename alone does, and same-named files fall back to registration order); a later pass that picks the column leaves the symbol an earlier pass attached; `from x` with a plain `val x` doesn't fall through to a table.

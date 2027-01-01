# Formal models (Lean 4)

Machine-checked models of Wvlet behavior where example-based tests sample poorly:

- The server's job admission (`JobQueues` in wvlet-server) and a job's record (`JobStore`): queue
  limits, fair choice between queues, no job started twice, and fencing across a restart.
- The owner of a flow run's record (`FlowRunStore` in wvlet-runner): takeover of a stale or ended
  run, and the late saves of an execution that lost its run.
- The activity item state machine: the fenced `ItemStore` operations, `TaskQueue` restarts and
  lease expiry, and `BatchExecutor` restart reconciliation.
- The compiler's common-type and coercion rules (`TypeInference` in wvlet-lang): `unify`,
  `findCommonType`, `canCoerce`, and `widen`.
- The typer's operator result types (`TyperRules` in wvlet-lang): sign prefixes, arithmetic,
  `=` / `!=`, ordering comparisons, and `and` / `or`.
- `wvlet build` ordering (`ModelOrder` in wvlet-lang): edges through ephemeral models, selector
  closures, the build order, and cycle detection.
- SQL generation's SELECT-block folding (`SQLBlock.accepts` in `SqlGenerator`): when a pipeline
  operator can join the current SELECT block, and when it must open a subquery.
- The expression rewrite rules (`RewriteExpr` in wvlet-lang): string `+`, `s"..."`
  interpolation, and `if(...)`, over SQL values with NULL and three-valued conditions.
- The rewrite of PIVOT to GROUP BY for Trino (`TrinoRewritePivot` in wvlet-lang), a rule of SQL
  generation for one dialect: one filtered aggregate per combination of the listed values keeps the
  rows of the pivot, whose meaning is defined without the rewrite.
- Name-lookup precedence in the Typer (`Scope`, `GlobalSymbolIndex`, `Context.findSymbolByName`,
  `TyperRules.identifierRules`, `RelationRefResolver.resolveTableRef`): which binding a bare
  identifier or a relation name resolves to. The spec itself is
  [design/formal-verification.md](../design/formal-verification.md#name-lookup-precedence).
- A bag algebra with SQL three-valued logic for the engine's optimizer rules, and the first rule
  on it: where `PushDownFilters` (wvlet-engine) moves a WHERE conjunct over a join, and when a
  NULL-rejecting conjunct turns a LEFT join into an inner join (`outer_to_inner`).
- NOT IN over a subquery as a null-aware anti join (wvlet-engine's `RuntimeBinder`,
  `Planner.correlatedJoin`, and the `InList` value set): each binding returns SQL's rows of
  `x NOT IN (subquery)`, NULLs on either side and an empty subquery included.
- Carrying filters across hash join keys (`join_key_filters` in the engine's `PushDownFilters`):
  which joins let a conjunct over one input's keys filter the other input, with three-valued
  conjuncts and NULL keys.
- OR factoring (wvlet-engine's `Normalize`: `FactorOr`): taking the conjuncts common to every
  branch out of an `or` keeps the condition's value under three-valued logic, provided conjuncts
  with the same `ValueId` have the same value.
  An `or` over several join inputs also implies, on each input, the `or` of each branch's
  conjuncts over that input alone (`or_implied_filters`); adding it beside the `or` keeps a
  WHERE's rows.
- EXISTS / IN decorrelation (wvlet-engine's `Planner.correlatedJoin` and
  `Planner.decorrelateExists`): the semi and anti joins of correlated `[NOT] EXISTS` and `IN`
  conjuncts, and the EXISTS mark under OR, NOT, and in select items (a left join with the distinct
  correlation keys, or, when a correlated condition is not a key equality, the numbered outer rows
  left-joined with the numbers a semi join matched), return SQL's rows, NULLs and duplicates included. Over an aggregation without GROUP BY,
  which always returns a row, EXISTS keeps every outer row (`planExistsAggregate_sound`).
- Correlated scalar subqueries (wvlet-engine's `Planner.decorrelateScalar`): the body grouped by
  the correlation keys, left-joined to the outer input, with the value over no rows (`count` = 0)
  for the unmatched outer rows, gives every outer row SQL's value, NULL keys included. A select item
  without an aggregate call gives unmatched outer rows NULL.
- L-Store's log catalog (the plan `plans/2026-12-01-log-structured-catalog.md`, code to come in
  `wvlet-lstore`): a read at N of rows kept with `added_seq` / `removed_seq` equals replaying
  batches 1..N, under create, drop, rename, and recreate of a name; the group committer's record,
  replayed without validation, equals committing its transactions one by one; appends commute.
- The split of a federated statement (the plan `plans/2026-12-03-federated-queries.md`, the
  runner's `FederationPushdown` and `FederationSplit`): moving filter conjuncts through inner, LEFT, semi,
  and anti joins to the input whose columns they read, labeling leaves and nodes with the site
  that can run them, cutting each maximal single-connector subtree into a remote part, and
  inlining a small join input into the other input's remote part (small-side shipping) keep the
  statement's rows, NULLs included; a shipped join runs in its part, and only rows allowed to
  go to the receiving site ship; and aggregating one input of an inner join first (eager partial
  aggregation, `FederationAggregation`), grouped by that input's join and grouping keys, keeps
  every group's `sum`, `count`, `min`, `max`, and `avg`.
- The exchange protocol of distributed execution ([design/distributed.md](../design/distributed.md)):
  one (producer task, bucket) edge with producer attempts, memory and spool tiers (a full memory
  moves its oldest page out), the durability levels, sequence-token pulls, and first-commit-wins commits. With
  deterministic output the consumer holds each page exactly once and in order across retries,
  replays, stale fetches, attempt switches, and spills; no tier loses an unreleased page; `local`
  and `durable` never answer *gone*; the first commit is never replaced. Moving or re-planning
  buckets nobody has read keeps every bucket with one consumer. Not modeled: write-behind that
  lags the ack (the persist-before-release rule is assumed), several consumers of one bucket, hot
  bucket splits by producer task, leases, and re-splits.
- Coordinator recovery under `durable` (`Exchange/Recovery.lean`): coordinators that start, stop, and
  run side by side deliver a query's result at most once, equal to a run without a restart.
- Distributed writes (`Exchange/Write.lean`): the target takes the files of one committed attempt
  per task, in at most one commit, across retries, duplicate and late attempts, query re-runs, lost
  answers, cancels, and concurrent writers; a failed write leaves it unchanged.
- The OLTP engine (the plan `plans/2026-12-12-oltp-engine.md`, code to come in `wvlet-oltp`):
  commit-time conflict checks by a sequencer and key-range resolvers keep the history serializable
  in commit order under SSI, and first-committer-wins under SI; splitting keys among resolvers and
  keeping only a window of writes decide the same; a replica's versioned store read at a version
  equals the log prefix up to it; index entries match the table at every version; and recovery
  epochs over quorums of log nodes never lose an acknowledged prefix, while a sealed node fences
  older writers.

Lean cannot verify Scala directly: a proof covers the code only as far as the replayed
fixtures agree with it.

[`quint/`](quint/README.md) holds Quint specs, which check that protocols that run together don't get
stuck. `quint-traces` replays their traces on the models here (`WvletFormal/Quint/`).

## Setup

Install [elan](https://github.com/leanprover/elan) (the Lean toolchain manager). `lean-toolchain`
pins the Lean version, and elan downloads it on first use. The project has no dependencies
(no Mathlib), so a full build takes seconds.

```bash
cd formal
lake build --wfail          # check every proof; warnings (including `sorry`) are errors
lake exe activity-traces    # regenerate the activity conformance fixture
lake exe typer-traces       # regenerate the typer conformance fixture
lake exe operator-traces    # regenerate the operator typing conformance fixture
lake exe model-build-traces # regenerate the model build conformance fixture
lake exe sql-fold-traces    # regenerate the SQL block folding conformance fixture
lake exe rewrite-expr-traces # regenerate the expression rewrite conformance fixture
lake exe name-lookup-traces # regenerate the name lookup conformance fixture
lake exe left-join-commute-traces # regenerate the LEFT join commute conformance fixture
lake exe pushdown-filter-traces # regenerate the filter pushdown conformance fixture
lake exe not-in-traces      # regenerate the NOT IN conformance fixture
lake exe join-key-filter-traces # regenerate the join-key filter conformance fixture
lake exe factor-or-traces   # regenerate the OR factoring conformance fixture
lake exe log-catalog-traces # regenerate the L-Store catalog conformance fixture
lake exe federation-pushdown-traces # regenerate the federated pushdown conformance fixture
lake exe exchange-traces    # regenerate the exchange protocol conformance fixture
lake exe incremental-traces # regenerate the incremental model (Z-set) conformance fixture
lake exe oltp-traces        # regenerate the OLTP conformance fixture
```

## Layout

| File | Models | Main theorems |
|------|--------|---------------|
| `WvletFormal/Activity/ItemState.lean` | `ItemState`, result outcomes, the item record | final ⇒ terminal |
| `WvletFormal/Activity/Store.lean` | `claimItem`, `markCancelling`, `reportResult` | stale attempts and final items are never changed; attempts are never changed by the store; the transition table (`StoreEdge`) |
| `WvletFormal/Activity/Protocol.lean` | new attempts, lease expiry, `TaskQueue.recover`, `BatchExecutor.recoverItems`, the interruption of a batch | work that outlives its batch is found again by a resumed one (`detached_then_resumed`); a restart never re-executes an in-flight attempt; reruns need their policy flag; `claimed_nodup`: no attempt is ever claimed twice, under any interleaving |
| `WvletFormal/Activity/Traces.lean`, `Main.lean` | — | exports the activity conformance fixture |
| `WvletFormal/Typer/Coercion.lean` | `unify`, `findCommonType`, `canCoerce`, `widen` over a type domain where `other n` stands for every type no rule mentions | `unify` is the least upper bound of a widening order (`unify_isLub`), hence commutative, associative, and idempotent, with NoType as identity and `error` absorbing; `findCommonType_eq_foldl`: on NoType-free lists, `findCommonType` is a fold of `unify`, so `CASE` typing ignores branch order; `unify_upper_canCoerce` / `unify_least_canCoerce`: the result relates to `canCoerce` as an upper bound, and as the least one once the string-concatenation rule is excluded |
| `WvletFormal/Typer/CommonType.lean` | `findCommonType` of a list with decimals | the common type of integers and decimals holds the digits of every branch (`withDecimals_holds`) and is the smallest that does (`withDecimals_least`) up to 38 digits, whatever the order of the branches |
| `WvletFormal/Typer/Traces.lean`, `TyperTraces.lean` | — | exports the typer conformance fixture |
| `WvletFormal/Typer/Operators.lean` | `arithmeticType`, `equalityType`, `comparisonType`, `logicalType` over the coercion model's `Ty` plus dates, timestamps, times, durations, known and unresolved decimals, unresolved types, and function references | operand order matters only for subtraction and division (`d - 5`, `i / 2`): `arith_comm`, `compare_comm`, `logical_comm`; `arithIn_divide`: an exact `/` of numbers (DuckDB, the engine) is a REAL, FLOAT, or DOUBLE; `arith_numeric`: otherwise, on numeric and NULL operands arithmetic is `unify`, hence their least upper bound (`arith_numeric_isLub`); an error operand yields an error (`arith_error_left`, `compare_error_left`, `logical_error_left`, and their right-hand versions); `arith_noType_iff`: arithmetic is untyped exactly while an operand is untyped and none is an error (likewise `logical_deferred`), and a comparison is boolean or an error, never untyped (`compare_cases`); `arith_decimal`: a decimal result keeps the larger scale and, below 38 digits, the larger integer part |
| `WvletFormal/Typer/OperatorTraces.lean`, `OperatorTraces.lean` | — | exports the operator typing conformance fixture |
| `WvletFormal/ModelBuild/Explore.lean` | the work-list search shared by `closure` and `upstreamsOf` | `mem_explore_iff`: the search visits exactly the nodes reachable from its work list, once each (`explore_nodup`); termination is the `termination_by` measure (new nodes visited, then work-list length) |
| `WvletFormal/ModelBuild/Graph.lean` | `upstreamsOf`, `closure`, `parseSelectors`, `select` | `mem_upstreamsOf`: edges are the materialized models reachable through ephemeral models only, self-edges included; `mem_closure_ups` / `mem_closure_downs`: closures are transitive upstream / downstream reachability; `selectParsed_spec`: `select` returns exactly the models the selectors select, in definition order, without duplicates |
| `WvletFormal/ModelBuild/Order.lean` | `buildOrder` rounds, `findCycle` | `buildOrder_spec`: the order is a permutation of the selection in which every model follows the selected models it reads, and it fails exactly when the selection has a cycle, reporting a real one; `rounds_level`: every model after the first round reads a selected model of the round just before it (so no model waits longer than its upstream models require), and `rounds_sublist`: each round keeps input order; `findCycle_spec`: a cycle is reported exactly when one exists; `buildOrder_ok_of_acyclic`: after `findCycle` passes, every selection orders |
| `WvletFormal/ModelBuild/Traces.lean`, `ModelBuildTraces.lean` | — | exports the model build conformance fixture |
| `WvletFormal/SqlFold/Model.lean` | pipeline operators over a list of rows (filter, projection, `select distinct`, `dedup`, group by, aggregation, sort, limit, offset, and select lists and sort keys with window functions); one SELECT block in SQL clause order; `accepts` and `fold`, which mirror `SQLBlock.accepts` and `SqlGenerator.relation` | — |
| `WvletFormal/SqlFold/Sound.lean` | — | `fold_sound`: evaluating the nested blocks `fold` builds gives exactly the rows of running the pipeline, provided the scope flags it relies on are truthful (`Scoped`); `merge_sound`: each accepted operator's clause computes the operator; `fold_shapes`: the exported shape-level fold decides as `fold` does; filters commute with sorting (`filter_sortBy`) and duplicate elimination (`filter_dedup`) |
| `WvletFormal/SqlFold/Necessity.lean` | — | for each refusal that guards rows (LIMIT or OFFSET under WHERE, GROUP BY, HAVING, DISTINCT, ORDER BY; LIMIT under OFFSET; ORDER BY under GROUP BY or a renaming projection; a projection under a filter it renames or a grouping; `dedup` under a projection; a grouping under WHERE; a windowed select list under WHERE or over LIMIT, OFFSET or an order it reads; a windowed sort key under WHERE or over duplicate elimination; a projection under a windowed sort key that reads a column it computes), a block and rows where merging anyway changes the result |
| `WvletFormal/SqlFold/Traces.lean`, `SqlFoldTraces.lean` | — | exports the SQL block folding conformance fixture |
| `WvletFormal/Rewrite/Value.lean` | SQL values with NULL, static types, `Tri` (Kleene three-valued logic, kept independent of the rules for reuse), `ite3` (`if` / `CASE WHEN`) | `Tri` laws (double negation, commutativity, associativity, De Morgan) |
| `WvletFormal/Rewrite/Expr.lean` | the expression shapes `RewriteExpr` touches, their Typer types, and one evaluator: Wvlet meaning for string `+`, `s"..."`, and the `if(...)` call; engine meaning for `concat`, `coalesce`, `IfExpr`, and `cast`, where an `Engine` says whether `concat` skips NULLs (DuckDB) or returns NULL (Trino, Snowflake, Hive), and whether it accepts non-strings | — |
| `WvletFormal/Rewrite/Rules.lean` | `RewriteStringConcat`, `RewriteStringInterpolation`, `RewriteIfExpr`, the bottom-up pass, the phase, and the rules as they shipped before (`Legacy`) | — |
| `WvletFormal/Rewrite/Sound.lean` | — | `eval_fits`: values fit their static types; `nonNull_sound`: what the rules treat as never NULL is never NULL; `concatRule_sound`, `interpRule_sound`, `ifRule_sound`: each rule keeps the type and the value of every expression on every engine (for `if`, every engine with an `if` function), NULL inputs included; `phase_eval`: so does the whole phase |
| `WvletFormal/Rewrite/Idem.lean` | — | `phase_clean`: no string `+`, `s"..."`, or `if(...)` call is left; `phase_idem`: the phase is idempotent, so rewriting a nested query once per enclosing query is harmless |
| `WvletFormal/Rewrite/Findings.lean` | — | what the old rules got wrong: a NULL operand made `concat` NULL on Trino but not DuckDB (`f1_*`), no cast for a non-string operand (`f2_no_cast`), a string `+` with the string on the right was never rewritten (`f3_right_string`), and `s"${x}"` stayed `x` (`f4_single_part`) |
| `WvletFormal/Rewrite/Traces.lean`, `RewriteExprTraces.lean` | — | exports the expression rewrite conformance fixture |
| `WvletFormal/NameLookup/Scope.lean` | `Scope.add`, `enter`, `newChildScope`, `newFreshScope`, `lookupSymbol`; scope programs over handles | `lookup_add_self`: the newest `add` wins; `lookup_add_ne` / `lookup_add_comm`: a binding never changes another name, so entry order of different names is irrelevant; `enter_bound`: `enter` never shadows; `lookup_child_add`: an inner `add` shadows the outer binding; `step_frame`: an operation changes only its own handle, so a child never sees later parent bindings |
| `WvletFormal/NameLookup/Global.lean` | `visibleEntries` (visible packages, buckets, stable sort by basename), `findFirstAnywhere` | `mem_visiblePackages` / `mem_entriesIn`: exactly presets, the default package, the own package, and every prefix of an import are visible; `visibleEntries_head`: the winner has the smallest basename; `visibleEntries_unique_min`: a strictly smallest basename wins whatever the registration order |
| `WvletFormal/NameLookup/Resolve.lean` | `findSymbolByName` tiers, the identifier rule, relation-name resolution over symbol kinds | `findSymbol_local` / `findSymbol_global` / `findSymbol_anywhere`: scope, then visible globals, then the import-by-name fallback; `findSymbol_add` / `identify_after_add`: re-running lookup after a pass adds a local binding returns it (multi-pass typing); `identify_column_iff`: a column wins exactly over nothing, a function definition that is not completing, or a model argument, whatever the column's type (`identify_argument_column`, `identify_argument_untyped`); `identify_constant_parameter`: a model's parameter also hides a `val`; `resolveRelation_table_iff`: tables are the last tier; `resolveQualified_imported`: `<alias>.<schema>.<table>` of a database imported on the engine resolves there whatever connector is active, and `resolveQualified_engine_iff` / `resolveQualified_declared_iff`: only an imported alias reaches the engine's tables, and a table declaration binds only names whose first part names no catalog of the session |
| `WvletFormal/NameLookup/Traces.lean`, `NameLookupTraces.lean` | — | exports the name lookup conformance fixture |
| `WvletFormal/Algebra/Bag.lean` | rows as maps from column ids to `Rewrite.Value`, relations as lists (bags), conditions in Kleene logic (`Rewrite.Tri`), WHERE (keeps TRUE rows only), and inner, left, right, full, semi, and anti joins with a general ON condition and NULL padding; shared by the optimizer rule models | `Cond.eval_congr`: a condition sees only the columns it reads; `Cond.holds_and`: `p and q` is TRUE exactly when both are |
| `WvletFormal/Pushdown/Rule.lean` | `place`: where `PushDownFilters` puts a conjunct over a join (the preserved input of a LEFT or RIGHT join and the left input of a semi or anti join when it reads only that input, the inner join's conditions, an inner join made of a LEFT join under a NULL-rejecting conjunct, or above); `rewrite`: the plan it builds; `rejectsNull`: conditions never TRUE when the right columns are NULL (comparisons, IN and NOT IN over at least one value, `is not null`, `and` with one such side, `or` of two) | `rewrite_sound`: every placement keeps the rows of the filter over the join, for every pair of inputs and ON condition, NULLs included; `inner_left`: pushing into one input of an inner join (as `ReorderJoins` may) keeps them too; `rejectsNull_holds`: a NULL-rejecting condition is never TRUE on a padded row; `tree_left_inner`: a LEFT join input of an inner join tree whose condition rejects its right columns can be an inner join. The engine also accepts a column under a cast as an operand (a cast of NULL is NULL), which the model's terms don't have |
| `WvletFormal/Pushdown/Necessity.lean` | — | for each refusal (the null-supplying input of a LEFT or RIGHT join, either input of a FULL join, the ON condition of a LEFT join), inputs where moving the conjunct anyway changes the rows, also for a conjunct that is never TRUE on NULLs; `left_inner_needs_rejecting`: under `c is null`, the LEFT join can't be inner |
| `WvletFormal/Pushdown/Traces.lean`, `PushdownFilterTraces.lean` | — | exports the filter pushdown conformance fixture |
| `WvletFormal/LeftJoinCommute/Rule.lean` | `commutes`: whether `ReorderJoins` may move a LEFT join above an inner join (its condition reads no column of the LEFT join's right input); `commutesFiltered`: the same with a condition over the LEFT join alone, which filters the moved join's rows | `commute_filtered`: `(A ⟕ₚ B) ⋈_(q ∧ f) C` is a permutation of `σ_f ((A ⋈_q C) ⟕ₚ B)`; `commute`: `(A ⟕ₚ B) ⋈_q C` is a permutation of `(A ⋈_q C) ⟕ₚ B` (the same bag) when `q` reads no column of `B`, for inputs whose rows are NULL outside their columns; `flatMap_map_comm`: either loop order of a nested flat map gives the same bag |
| `WvletFormal/LeftJoinCommute/Traces.lean`, `LeftJoinCommuteTraces.lean` | — | exports the LEFT join commute conformance fixture |
| `WvletFormal/Algebra/Bag.lean` (IN and NOT IN) | `inTri`: `v IN (vs)`, the Kleene OR of `v = y`, FALSE over no values; `notIn`: SQL's rows of `x NOT IN (subquery)`; `nullAwareAntiJoin`: the left rows that every right row compares FALSE with | `notIn_tri_true`: NOT IN is TRUE exactly when every `v = y` is FALSE; `nullAwareAntiJoin_eq`: the null-aware anti join is NOT IN |
| `WvletFormal/NotIn/Rule.lean` | `uncorrelated`: the plan of an uncorrelated NOT IN conjunct (every row over no values, none over a NULL value, else an anti join on `x = y` and `x is not null`); `correlated`: the anti join on the correlation and `x = y or x is null or y is null`; `inList`: the `InList` value set | `uncorrelated_sound`, `correlated_sound`, `inList_sound`: each equals SQL's NOT IN (or IN) |
| `WvletFormal/NotIn/Necessity.lean` | — | inputs where a plain anti join on `x = y` keeps a NULL target or keeps rows over a NULL value, where `x is not null` without the NULL-value check keeps rows, and where dropping NULL targets over an empty subquery (the engine before this model) or an unknown NULL target over an empty set loses rows |
| `WvletFormal/NotIn/Traces.lean`, `NotInTraces.lean` | — | exports the NOT IN conformance fixture |
| `WvletFormal/JoinKeyFilter/Model.lean` | hash joins over bags of rows with a nullable key and an arbitrary residual (inner, LEFT, RIGHT, semi, anti); filter conjuncts as three-valued functions of the key | — |
| `WvletFormal/JoinKeyFilter/Sound.lean` | — | `sound_left`, `sound_right`, `sound_inner_right`: a conjunct over the preserved input's key above the join gives the same rows as filtering both inputs by it over their own keys (`join_key_filters` in the engine's `PushDownFilters`) |
| `WvletFormal/JoinKeyFilter/Probe.lean` | — | `probe_left`, `probe_left_of_right`, `probe_right`: a runtime join filter on the probe input keeps the join's rows exactly where the join drops unmatched probe rows (`Lowering.filteredProbe`); `through_left`, `through_right_inner`, `through_right_of_right`: below it, a nested join's left input (inner, LEFT, semi, anti) or right input (inner, RIGHT) may take the filter on either build side (`Lowering.scanColumns`, `build_side_join_filters`), and `through_right_of_left_unsound`, `through_left_of_right_unsound` show the padded inputs may not |
| `WvletFormal/JoinKeyFilter/Findings.lean` | — | `carry_from_null_supplying_side_unsound`: carrying a conjunct from the NULL-supplying input of a LEFT join changes the result |
| `WvletFormal/JoinKeyFilter/Traces.lean`, `JoinKeyFilterTraces.lean` | — | exports the join-key filter conformance fixture |
| `WvletFormal/Algebra/Bag.lean` (`inList`) | `a IN (v1, ..., vn)` over constants, NULL among them, valued by `inTri` | — |
| `WvletFormal/FactorOr/Rule.lean` | `factor`: the conjuncts common to every branch of an `or` (matched by a key, taken from the first branch), then the `or` of the other conjuncts, or nothing more when a branch has no other conjunct; `factorConjuncts`: each conjunct of a filter condition replaced by its factored conjuncts | `factor_sound`, `factorConjuncts_sound`: the factored condition has the value of the original on every row where conjuncts with the same key have the same value (`FaithfulOn`), NULLs included, by distributivity and absorption in Kleene logic; `filter_sound_id`: with the condition itself as the key, a WHERE keeps its rows |
| `WvletFormal/FactorOr/Necessity.lean` | `oldSig`: `InList.sig` before the fix (non-NULL values joined with commas); `oldLitSig`: `Const.sig` before the signature audit (the text `'null'` printed as a NULL); `oldNameKey`: the planner's `exprName` key before this model replayed it (a column without its qualifier) | `oldSig_drops_null_value`, `oldSig_joins_values`: the old signature factors `a not in (1, 3)` with `a not in (1, 3, null)`, and `s in ('x,y')` with `s in ('x', 'y')`, and keeps rows SQL drops; `oldLitSig_reads_text_as_null`: the old literal signature factors `s = 'null'` with `s = null` and keeps rows SQL drops; `oldExprName_drops_qualifier`: the planner's old `exprName` key reads `r.v` as `l.v`, factors `l.v and a = 1` out of `(l.v and a = 1) or (r.v and a = 1)`, and drops a row SQL keeps; `complement_unsound`: `(p and q) or (not p and q) = q` holds in two-valued logic only; `not_common_unsound`: a conjunct of one branch cannot be taken out |
| `WvletFormal/FactorOr/Implied.lean` | `implied`: the `or`, over the branches, of each branch's conjuncts that read only an input's columns, when every branch has one and the `or` reads other columns too; `impliedCond`: the same for a conjunct that is an `or` | `implied_true`, `impliedCond_true`: the implied filter is TRUE wherever the `or` is; `filter_implied`: a WHERE over the `or` and its implied filter keeps the `or`'s rows, NULLs included (a filter rewrite, not a value rewrite); `implied_reads`: the implied filter reads only the input's columns |
| `WvletFormal/FactorOr/Traces.lean`, `FactorOrTraces.lean` | — | exports the OR factoring conformance fixture |
| `WvletFormal/Decorrelate/Rule.lean` | SQL's `[NOT] EXISTS` and `IN` over a correlated subquery (`existsSql`, `inSql`); `planCorrelated`'s split of the subquery's WHERE (`locals` filter the body, `corrs` go on the join); `planExists` and `planIn`: the semi and anti joins of `correlatedJoin`; `markJoin`: `decorrelateExists`' left join with the distinct correlation keys and its `key is not null` flag; `markNumbered`: its plan for other correlated conditions, the outer rows numbered, a semi join on the correlated conditions, and the numbered rows left-joined with the matched numbers | `planExists_sound`, `planIn_sound`: the joins return SQL's rows of the WHERE conjunct, for every pair of inputs and conjunct list, NULLs and duplicates included; `markJoin_sound`: the mark join keeps every outer row once, flagged by SQL's EXISTS (never unknown), when the correlated conditions are key equalities; `markNumbered_sound`: the numbered mark does too, for any correlated conditions; `markFilter_sound`: so any condition over the flag (EXISTS under OR, NOT, or CASE) keeps SQL's rows |
| `WvletFormal/Decorrelate/Necessity.lean` | — | EXISTS as an inner join duplicates outer rows, and removing the duplicates also removes duplicate outer rows SQL keeps; the mark's left join over the body instead of its distinct keys duplicates outer rows; a semi join under OR drops rows; NOT EXISTS is not NOT IN (a NULL outer key, a NULL inner key) |
| `WvletFormal/Decorrelate/Traces.lean`, `DecorrelateTraces.lean` | — | exports the decorrelation conformance fixture, with the pushdown model's semi and anti join cases |
| `WvletFormal/Scalar/Rule.lean` | SQL's value of a correlated scalar subquery (`scalarSql`: an aggregate, any function of its rows, over the inner rows that make the WHERE TRUE); `planScalar`: `decorrelateScalar`'s GROUP BY of the filtered body by the inner keys (NULL keys form a group), the left join on the keys, and the `CASE WHEN key IS NULL THEN empty` projection, skipped when the value over no rows is NULL | `planScalar_sound`: the plan keeps every outer row once, in order, with SQL's value, for every aggregate, NULL keys, duplicate outer rows, and groups without rows included; `scalarFilter_sound`: so any condition over the value keeps SQL's rows; `planItem_sound`: an item without an aggregate call, over each column's `arbitrary` value, is SQL's value when no outer row matches several rows, and NULL for an outer row without a match |
| `WvletFormal/Scalar/Necessity.lean` | — | without the projection, `count` of an outer row without a group is NULL, not 0; an inner join drops those rows; telling unmatched rows by a NULL value (`coalesce`) replaces a matched group's NULL (`nullif(count(*), 1)`); matching NULL keys as GROUP BY groups them gives a NULL outer key the NULL group's count; evaluating an item without an aggregate call (`42`, `c is null`) on a row of NULLs gives unmatched outer rows a value instead of NULL (`item_over_nulls_unsound`) |
| `WvletFormal/Scalar/Traces.lean`, `ScalarSubqueryTraces.lean` | — | exports the scalar subquery conformance fixture |
| `WvletFormal/SemiReduce/Rule.lean` | `projHas`: a row's projection to columns `K` occurs in a relation; the semi-join reduction of `ReduceSemiJoins` (an inner join whose needed columns `K` are the left input's, read where only the set of rows matters) | `innerJoin_proj_iff_semiJoin`: `X ⋈ Y` and `X ⋉ Y` on the same ON condition have the same rows projected to `K`, as sets, a NULL condition dropping the pair in both; `semiJoin_reduce`, `antiJoin_reduce`, `notIn_reduce`: so IN / EXISTS, NOT EXISTS, and NOT IN (whose NULL handling reads only the set of values, `inTri_congr`) over either input keep the same rows |
| `WvletFormal/SemiReduce/Traces.lean`, `SemiReduceTraces.lean` | — | exports the semi-join reduction conformance fixture |
| `WvletFormal/SelfJoinAggregate/Rule.lean` | `multi`: a key's group holds two different non-NULL values; `having`: `group by k having min(x) <> max(x)` without NULL keys; `Lineage` / `Covers`: the left rows agree with rows of the table / read all of it; the self join `l ⋉ T on l.k = T.k and l.x <> T.x` of `SelfJoinAggregate` | `semiJoin_eq`: when every left row is a row of T, the self join keeps exactly the left rows with a non-NULL x that the semi join on k with `having` keeps, in order, duplicates included; `keys_eq`: when the left side reads all of T, the self join's distinct keys are `having`'s. Gap: that `min(x) <> max(x)` says the same as `multi` is not modeled |
| `WvletFormal/SelfJoinAggregate/Traces.lean`, `SelfJoinAggregateTraces.lean` | — | exports the self-join aggregation conformance fixture |
| `WvletFormal/AggregateWindows/Rule.lean` | `part`: the rows of a key; `mult`: the rows of E of a key; `joined`: I joined with E on I's group key alone (O); `total`: a total of a function over values | `part_joined`: O's partition of a non-NULL key, read at x, is I's group of the key with each row repeated once per row of E of the key; `total_scales`: every total (a value's count, a sum, the non-NULL count) over the partition is that multiple of the group's; `avg_eq`: an avg agrees; `mem_iff`: the partition and the group hold the same values, so a min or max agrees; `covered`: every row of O has a non-NULL key held by I and E. Gap: the engine's plan matching (O's and I's leaves and conditions up to column ids, the semi join by a relation covering O's keys) is not modeled |
| `WvletFormal/AggregateWindows/Traces.lean`, `AggregateWindowsTraces.lean` | — | exports the aggregate windows conformance fixture |
| `WvletFormal/Fusion/Rule.lean` | `mask`: `if W then x else null`; `SkipsNull`: an aggregate that reads only non-NULL values; count, sum, min, max, avg, count distinct, and array_agg over values | `masked_eq`: an aggregate that skips NULLs over `where W` equals its masked form over the rows of any filter W implies (`implies_or_left`/`right`: each filter implies their `or`); `countStar_eq`, `countIf_eq`: `count(*)` and `count_if(c)` become `count_if(W)` and `count_if(c and W)`; `filterRows_eq`: the rows of U where W holds are W's rows, in order; `filterClause_rows`, `filterClause_eq`: `f(args) filter (where W)` over the rows of U equals f over W's rows, for any aggregate f of the rows; `filterClause_and`: a call's own FILTER `c` becomes `c and W`; `arrayAgg_differs`: array_agg sees masked-out rows; `cross_one_row`: a cross join of one-row relations is one row. Gap: which inputs the engine groups (bound plans equal up to their top filters) and its cost guard are not modeled |
| `WvletFormal/Fusion/Traces.lean`, `FusionTraces.lean` | — | exports the aggregate fusion conformance fixture |
| `WvletFormal/Pivot/Rule.lean` | `pivot`: what a pivot means, by spreading the input's aggregation over grouping and pivot keys (`longForm`) into columns, with the aggregate over no rows where a group lacks a combination; `rewrite`: the group by with filtered aggregates, as `TrinoRewritePivot.rewritePivot` builds it. An aggregate is any function of the rows it reads, with an optional FILTER clause, and an item any expression over aggregates | `rewrite_eq`: both give the same rows, for every input, number of pivot keys and aggregates, no aggregate (counts), and given or implied grouping keys; `group_kept`: a group without a listed value keeps its row; `cells_empty`: a combination without rows gives the aggregate over no rows; `empty_input`, `empty_input_no_keys`: no rows, or one row when there is no grouping key; `null_only_where_listed`: a NULL pivot key counts only where the list says NULL |
| `WvletFormal/Pivot/Necessity.lean` | — | inputs where a simpler rewrite is wrong: `where_drops_groups` (a WHERE on the listed values), `equality_misses_null` (SQL's `k = null`), `mask_counts_other_rows` (NULL in place of other rows' columns below a FILTER clause) |
| `WvletFormal/Pivot/Traces.lean`, `PivotTraces.lean` | — | exports the pivot conformance fixture |
| `WvletFormal/JobQueue/Admission.lean` | the server's job admission (`JobQueues`): a tree of queues with `maxRunning`, `maxQueued`, `weight`, and `priority`, jobs waiting in leaves, one running job per session, and engines with a limit, what they lack, and jobs from outside the tree (`Engines`: the server's process, its cluster, and remote ones); `submit`, `startNext`, `cancel`, `finish` | under any interleaving: `never_over_limit` (no queue at any level runs more than its limit), `started_once` (no job starts twice), `one_per_session`; the limits may change before any step: `running_step` (a queue over a lowered limit only drains until it is within it); `startNext_engine`: a started job's engine is within its limit; `startNext_memory`: without memory in the server's process, a job of the server or its cluster starts only when no other one runs; `startNext_cpu`: the same for the CPUs and the server's jobs; `startNext_cluster`: a job of the cluster starts only with a live worker, and while workers are short of memory only when the cluster runs none; `supplies_idle`: with nothing running, only a cluster without workers holds jobs back; `pick_none_iff`: a slot stays free only when no waiting job can start; `pick_fair`: at every level, no sibling with a job to start is served before the chosen one by priority and then `running / weight`; `pick_idle_first`: a queue with nothing running is never passed over for a running sibling of its priority; `pick_single`: with one queue, the oldest startable job goes first. Not modeled: a submitted job that isn't ready to start yet (`JobQueuesTest` covers it), selectors, queues created on demand (the model's exist from the start) |
| `WvletFormal/JobQueue/Placement.lean` | which waiting task gets which machine (`TaskPlacement`): `startNext` walks the line oldest first, a task that can't start holds the least busy machine it could use; a task on the benchmark cores takes all of them; one that needs its machine alone lets others pass for a while (`yields`): those that share, once such a task has each of their machines (`mayPass`); `giveBack` puts one that never started back in its place | `no_overtaking`: once the oldest task lets no one pass, nothing younger starts on the machine it holds; `pickFrom_counts`, `passed_stays`, `yields_ends`: who passes starts the time of the older one, no later start gives it more, and it ends; `passes_only_when_blocked`: who passes has no other machine to wait for; `never_idle`: while it lets others pass, its machine gets it or another task; `oldest_starts`: the oldest task starts once the machine it holds runs nothing; `oldest_drains`: while it waits, that machine never gets busier; `always_fits`: under any interleaving, the tasks on a machine fit its CPUs and memory, one that needs it alone is alone, and at most one has the benchmark cores; a pool never has more queriers than it may; `beside_bench`: what runs beside that one fits on the other cores |
| `WvletFormal/JobQueue/Launch.lean` | how the server launches a process for a task of a pool (`MachineTasks`, `QuerierLauncher`): `launch`, `claim` with the one-time code, `start` by any process under any attempt, `failed` and `expire` (back in the line under a new attempt, or ended after `maxLaunches`), `finish`, `exited`, `cancel`, `restart` | `one_process`: under any order of launches, duplicates, late starts, and restarts, one process at most is told to run the command; `accepted_ran`: every accepted start counts there; `late_refused`, `failed_fences`, `restart_fences`: a process of an earlier launch, or one that hadn't started before a restart, is refused; `claimed_once`, `claim_repeat`, `start_claimed`: one process gets the launch for its code, may ask again, and only it can start the task; `contested_fences`: where others can read the code, a second use of it ends the launch, or the task that runs, for all (`contested_ends`); `late_claim_refused`: the code is no good after the deadline; `restart_keeps`: a restart changes no answer about a task that runs; `repeat_accepted`: the one that has the task may ask again; `refused_exit`: the end of a refused process doesn't end the task; `launches_bounded`: a task isn't launched forever |
| `WvletFormal/JobQueue/Record.lean` | a job's row in `JobStore`: `JobWrite.Start` / `Finish` / `Requeue` / `Resume` / `Launch` fenced by the attempt, `recover` at a restart | `finished_final`: a finished job never changes; `stale_rejected`: another attempt's report changes nothing; `starts_le_one`: a job starts at most once whatever is reported; `restart_final`: nothing the previous process reports applies after a restart; `restartFlow_final`, `restartFlow_once`: the same for flow runs, of which the waiting ones wait again and the started ones never start again; `requeue_fences`, `restartTask_fences`, `restartTask_running`: a task given back can't be started by the runner that had it, and a restart leaves a running one to its runner; `resume_fences`: a query that goes on after a restart runs, and nothing the process before reports applies to it |
| `WvletFormal/FlowRun/Ownership.lean` | a run's record with its owner, a lease that is fresh or expired, and what it holds; `start` (a compare-and-set on the record the execution saw), `save`, `refresh`, `delete` | `stale_save`, `stale_refresh`: an execution that doesn't own the run changes nothing, also after a deletion; `lost_for_good`: whatever others do in between, none of its later saves apply; `live_not_taken`: a run whose execution is at work can't be taken; `one_winner`: of two executions that saw the same record, one starts; `start_again`: a start whose answer was lost can be repeated; `expired_goes_on`: an expired lease alone takes nothing away. Not modeled: `concurrency:` slots, clocks, and the stages' effects |
| `WvletFormal/LogRoots/Truncation.lean` | a log's batches, roots, and marked horizon; commits, roots, marks, and single deletes in any order | `open_whole`: opening gives the state at the head or fails; `root_opens`: any root at the horizon or after opens the log; `reach_inv`: batches go missing only below a mark, wherever a truncation stops; `mark_needed`: without the mark, a deleted batch looks like the end. Not modeled: clocks, so the grace period that lets a reader skip the marks, and a commit suspended before its put (`Committer` checks the marks after one) |
| `WvletFormal/FlowRun/Traces.lean`, `FlowRunTraces.lean` | — | exports the flow run ownership conformance fixture |
| `WvletFormal/JobQueue/Traces.lean`, `JobQueueTraces.lean` | — | exports the job queue conformance fixture |
| `WvletFormal/WindowFilter/Rule.lean` | `part`: a window partition; `window`: each row with a value of its partition; `Determined`: one value per partition key | `push`: a determined filter commutes with the window; `pushImplied`: a determined filter implied by another may run below; `split_changes`: one that splits a partition can't |
| `WvletFormal/SemiAntiProbe/Rule.lean` | `fused`: the left rows with a right row satisfying the EXISTS's condition `m` and none satisfying the NOT EXISTS's `e`, in one pass over the right rows | `anti_semi_eq`: an anti join over a semi join of the same right rows, each filtered by a condition over the right columns (`q`, `p`), keeps the rows `fused` keeps with `q and on₁` and `p and on₂`, in order, duplicates included; `semi_anti_eq`: so does the other nesting. Gap: the engine's plan matching (the same source and keys, column ids across the two scans, the union of their columns and row-group filters) is not modeled |
| `WvletFormal/SemiAntiProbe/Traces.lean`, `SemiAntiProbeTraces.lean` | — | exports the one-probe EXISTS / NOT EXISTS conformance fixture |
| `WvletFormal/LogCatalog/Visibility.lean` | `Row`: a version with `added` / `removed` seq; `RelOp`: `put`, `del` (every live version of a key), `upd` (replace a live key's value); `applyV`: an operation at a seq on the versions; `read`: the versions visible at N; `Snap` / `applyS`: the snapshot reference | `read_replay`: the versioned rows of any log, read at N, equal the snapshot after replaying batches 1..N, including operations that cancel each other in one batch, removals of keys that are not live, and keys put twice; `live_applyV`: the versions not removed follow the snapshot; `read_applyV`: an operation at a later seq never changes a read |
| `WvletFormal/LogCatalog/Commit.lean` | the catalog's tables (each in `main` or a schema), files, and schemas; `create`, `drop`, `rename` (which may move a table across schemas), `append`, `createSchema`, `dropSchema`, `renameSchema` with their conditions (names unique per schema; schema names unique ignoring case, some reserved); ids `(seq, transaction, ordinal)` over accepted transactions; `validateBatch`: the committer's record; `replayRecord`: a follower; `serial`: one transaction at a time | `commit_eq_serial`: replaying the record equals committing its transactions one by one; `record_valid`: every transaction of the record passes against its predecessors in the record; `appends_commute`: an append-only transaction is accepted after another exactly when it is accepted alone, and both orders give the same tables and the same number of files per table; `catalog_read_replay`: the versioned catalog of a log of records, read at N, is the catalog after records 1..N; `commit_scoped`: after any commit every visible table is in `main` or a visible schema |
| `WvletFormal/LogCatalog/DeleteFiles.lean` | L-Store equality delete files over `Oltp/Mirror.lean`'s layered files: appends, cuts (a delete file then a data file in one commit), compactions from a base that apply its delete files and retire applied ones, delete-file retires, copy-on-write deletes under `NoMatchingFileSince`, and writes under `NoFileChangeSince`, as the committer checks them | `later_delete_applies`: a delete file committed after a compaction's base hides its keys in the output; `cond_dels` / `cond_kept`: under `NoMatchingFileSince`, no delete file added after the base deletes a key in the range or hides a row of a retired file; `visible_pruned` / `prune_sound`: skipping delete files whose key range misses a data file's (`lstore_delete_pruning`) gives the same rows; `layerChange_correct`: a transaction's change (retired files under the delete files before it, added files under those after it, and each kept file's newly hidden and un-hidden rows, `keptChange`) carries the visible rows before it to those after it; `addDeletes_hides` / `retireDels_unhides`: an `AddDeletes` newly hides exactly the older visible rows it matches, and retiring delete files un-hides exactly the rows only they hid; `retire_applied_zero`, `rewrite_skip` / `compact_skip`: a compaction and the applied delete files it retires change nothing; `composes_sum`: per-transaction changes sum to the net change |
| `WvletFormal/LogCatalog/Subscriptions.lean` | `capFloor` (the floor a pass records: the previous one, or the policy's capped at each cursor it read), `pinned` (live, or stale for a grace period after its stale record), `readOk`, `PutsInOrder` (retention records put in order) | `cap_keeps`: with a live cursor at or above the previous floor, every file a read at or after the cursor sees is kept; `older_pass_keeps`: also by a pass that read an older cursor; `stale_read_keeps`, `stale_read_fails`; `create_sees`: a creator that puts its record, then the retention record after the one it read, is seen by every pass of a later record; `floors_below`: so no recorded floor passes the cursor. Replayed by `LogCatalogConformanceTest` against `CatalogExpiry.floorOf`, `kept`, and `SubscriptionRecord.pinned`; the creation race is tested by `LogSubscriptionsTest`, not replayed |
| `WvletFormal/LogCatalog/IndexSegments.lean` | index files of immutable data files (`Sound`: every index file holds what its data file gives), builds, deletions, and a garbage collection that lists the index files before the data files | `read_eq_scan`: reading a table through any sound set of index files, missing ones scanned, gives the rows of the scan; `put_sound`, `drop_sound`: builds and deletions in any order keep that; `put_other`, `declare_keeps`, `undeclare_keeps`, `sweep_keeps`, `sweep_unread`: the indexes of one table don't affect each other, and a pass keeps the index files of every declared one, also when the build can't read a declaration; `collect_gone`, `collect_gone_shared`: with index files listed first, a pass deletes only those whose data file is gone; `data_first_loses`: the other order deletes the index of a live file. Not replayed; `TextIndexesTest`, `VectorIndexesTest`, `LogFooterIndexTest` test the Scala code over random histories |
| `WvletFormal/LogCatalog/VectorSegments.lean` | an approximate nearest-neighbour search through vector index segments: clusters that each hold some rows, a search that visits some of them, keeps some of the live rows that pass the filter, and ranks those exactly, or ranks every live row that passes when fewer than k are left | `search_mem`: only live rows that pass the filter are returned; `search_length`: as many rows as the scan returns; `search_all_eq_scan`: visiting every cluster and keeping every row gives the scan. `searchTasks_mem`, `searchTasks_length`, `searchTasks_all_eq_scan`: the same for the k nearest of what the tasks of a cluster find, each in its own files. Not replayed; `VectorIndexesTest`, and `VectorIndexClusterTest` on a cluster, test the segments over random histories |
| `WvletFormal/LogCatalog/PathChanges.lean` | `get` (the key of a path's entry: SHA-256, mode, and metadata, not the object path), `Change`, `chg`, `diff` (the path changes of two states), `after` (keys read through changes), `txDiffs` (each transaction's changes against the state the earlier ones left), `touches`, `net` (first old entry, last new entry, dropped when their keys are equal) | `diff_at`, `after_diff`: reading `a` through `diff a b` reads `b`; `path_changes_compose`: per-transaction path changes, applied in order to the keys at `a`, give the keys at `b`; `touches_head`, `touches_last`; `path_changes_net`: netting them per path gives the keys of the direct change from `a` to `b`. `Traces.lean`'s `pathChangeRuns` replay `LogWorkspaces.txChanges` and `diff` in `LogCatalogConformanceTest` |
| `WvletFormal/LogCatalog/MergeBase.lean` | `History`: versions `(branch, seq)` with their parents (the version before, and `MergeFrom` sources), `WF`: what the logs guarantee; `anc`; `clock`: the newest seq of each branch's log among a version's ancestors; `delta`: what a `MergeFrom` records; `cands`: the pointwise minimum of two clocks; `base`: the candidate covering the others; `pins` | `anc_iff`: a clock covers exactly the ancestors; `join_delta`: the recorded part gives the same clock; `base_lowest`: the base is a common ancestor that every common ancestor is an ancestor of; `base_none`: without one, no lowest common ancestor exists; `base_commit_stable`: a plain commit on the target keeps the base; `clock_mono`, `cand_pinned`, `pins_keep`: a floor capped at the versions the heads name never passes a later base of two branches live at the pass, on a live branch's log. Gap: a branch created later at an old version isn't covered (its merge is two-way when the base expired). `Traces.lean`'s `mergeBaseRuns` replay `LogMerges.clock`, `baseOf`, and `oldestNamed` in `LogCatalogConformanceTest` |
| `WvletFormal/LogCatalog/Merge.lean` | `merge3`: the outcome at a path from the entries at the base, ours, and theirs, with an abstract content merge; `merged`, `touched` (the paths the source changed), `commitOn`: the commit of a merge on a later state | `merge3_ours_unchanged`, `merge3_theirs_unchanged`, `merge3_same`, `merge3_conflict_iff`, `merge3_symm`; `merge_commit`, `merge_commit_conflicts`: when no touched path changed since (`npcs_agree`) and the base is the same, the commit equals the merge at the version before it; `written_paths_not_enough`: naming only the written paths doesn't give that; `revert_undoes`, `pick_applies`. Gaps: diff3, and a file on one side at a folder of the other, are not modeled. Traces: `merge3` over every combination of four states, replayed as a merge of 64 paths (`WorkspaceMerge`) |
| `WvletFormal/LogCatalog/Traces.lean`, `LogCatalogTraces.lean` | — | exports the L-Store catalog conformance fixture |
| `WvletFormal/Federation/Split.lean` | `side`: where the federated pass moves a conjunct over a join (an inner join's left or right input, the left input of a LEFT, semi, or anti join when it reads only that input, else above); `Plan`: scans, filters, joins, and remote parts; `pushdown`: merges stacked filters and splits each filter over a join into its inputs, recursively | `inner_right`: a conjunct over the right columns moves into an inner join's right input (the left, LEFT, semi, and anti cases reuse `Pushdown`'s `inner_left`, `left_left`, `semi_left`, `anti_left`); `split_sound`: splitting all conjuncts of a filter keeps the rows, for every pair of inputs and ON condition, NULLs included; `pushdown_sound`: so does the pass over a whole plan whose join inputs have disjoint columns |
| `WvletFormal/Federation/Cut.lean` | `leafSite`: a qualified table's connector, an unqualified table's active connector, the engine for source-connector tables, imported databases, engine tables, `values`, and files; `label`: a node's site when its inputs share it and the site runs the node (`portable` conditions, inner, LEFT, semi, and anti joins on a SQL connector; anything on the engine), else `mixed`; `cut`: each maximal subtree with a SQL connector's site becomes a remote part; `federate`: `pushdown`, then `cut` | `cut_sound`, `federate_sound`: the federated plan has the statement's rows; `cut_root`: a statement on one SQL connector is sent whole; `cut_maximal`, `federate_maximal`: every node outside the remote parts is mixed, each part is one SQL connector's subtree, and every other leaf is under a subtree with the engine's site |
| `WvletFormal/Federation/Ship.lean` | `ship`: bottom-up, a join's right input (inner, LEFT, semi, anti), else its left input (inner, semi, anti), becomes `Plan.ship s c` when the other input runs on SQL connector `s`, `s` runs the join, the input runs whole on another site, its rows may go to `s` (`ships`: `values` always, engine rows only when `s` has `acceptLocalRows`, a source's or connector's only with its `shipRows`), and they fit; `federateShipping`: `pushdown`, `ship`, then `cut` | `ship_sound`, `federateShipping_sound`: shipping keeps the rows; `label_shipJoin_left`, `label_shipJoin_right`: a shipped join runs on the receiving site; `federateShipping_maximal`: the cut stays maximal; `ship_allowed`: every shipment holds only rows allowed to go to its site; `engineLocal_stays`: an engine table doesn't ship into a site without `acceptLocalRows` |
| `WvletFormal/Federation/Eager.lean` | `Monoid` and `Agg`: a decomposable aggregate as a commutative monoid with a value per row; `partialAgg`: one representative row and folded value per key; `eagerLeft`/`eagerRight`: the partial rows joined with the other input; `eagerSide`: which input to aggregate first and its keys (inner joins with `group by`, decomposable aggregates over one input, a condition reading no other column of it) | `regroup`: folding each row's value as often as its key says equals folding each partial value as often; `eager_left`, `eager_right`: every group's aggregate is kept, NULLs included; `groups_left`, `groups_right`: the eager plan has rows in exactly the join's groups; `eagerSide_left`, `eagerSide_right`: `eagerSide`'s choice meets their conditions |
| `WvletFormal/Federation/Traces.lean`, `FederationPushdownTraces.lean` | — | exports the federated pushdown conformance fixture |
| `WvletFormal/Exchange/Protocol.lean` | `Level` (`none`, `local`, `durable`); `Attempt`: `produce` (never waits; the new page enters memory and, past `cap`, the oldest leaves it; a page below the acked token is released as it is made), `spill` (every memory page out), `lose`, `ack`, `serve` (contiguous readable pages from a token); `accept`: the consumer takes only the page at its token; `Event.apply`: start, produce, spill, lose, fetch with a token at or below the consumer's, consumer loss, `putIfAbsent` commit; `Det`: every attempt produces the same pages | — |
| `WvletFormal/Exchange/Safety.lean` | `AInv`, `Inv`: the attempt and system invariants | `exactly_once_in_order`, `complete`: the consumer holds pages `0 .. next - 1` once each, in order; `no_page_lost`: an alive attempt serves every unreleased page, and every page under `local` / `durable`; `never_gone`; `fetch_progress`; `produce_never_blocks`; `marker_stable`, `committed_finished`: the first commit wins, by a finished attempt |
| `WvletFormal/Exchange/Necessity.lean` | concrete runs | `det_needed`: without `Det`, an attempt switch gives a mix of attempts; `none_consumer_loss_gone` / `local_consumer_loss_replays`; `stale_fetch_resends`: the consumer must skip pages below its token |
| `WvletFormal/Exchange/Replan.lean` | `Stage`: a (bucket, producer task) stream → consumer assignment and the reads; `read`, `move` (only an unread bucket), `split` (one stream of an unread bucket, for a hot bucket), `replan` (only before any read, same shape) | `one_consumer`: every stream is read by one consumer; `each_stream_once`: under any assignment, a stream is in exactly one consumer's stream list; `unguarded_move_duplicates`, `unguarded_split_duplicates` |
| `WvletFormal/Exchange/SplitJoin.lean` | `join` per kind over keys; `split`: each consumer joins its chunk of one side with the other side whole; `splitOk`: left side of inner, left, semi, anti, cross; right side of inner, right, right semi, right anti, cross | `split_ok`: under `splitOk` the consumers' rows are the join's rows (a permutation); `unsafe_split_changes_rows`: every other kind and side has a split that adds or drops rows |
| `WvletFormal/Exchange/Recovery.lean` | a durable query and its coordinators, one per epoch, several up at once: `boot`, `crash`, `decide`, `start`, `write`, `commit`, `lose`, `sweep`, `finish`, `abandon`, `purge`, `forget` (the epochs go too); ending a query claims the next epoch, and counts only while its own is there | `committed_readable`; `result_exact`; `delivered_once`: at most one result; `purged_ended`: only an ended query is purged; `replaced_cannot_end`; `ended_stays`; `resumes_decision`; runs without attempt numbers per epoch, recorded decisions, the guarded sweep, the claimed end, or the check of the own epoch that go wrong |
| `WvletFormal/Exchange/Write.lean` | a distributed write: attempts that write files named by task, attempt, and part (any number of them, also after the query ended); first-commit-wins file lists; `rerun`; the target as a log of commits by this write and others; `begin` (read the version), `publish` with an answer, a refusal, a lost answer, or a lost request; `cleanup`; `view`: what a reader of the target sees | `at_most_once`; `one_attempt_per_task`: the commit names all files of one committed attempt per task and no others; `committed_readable`: they exist and hold what that attempt wrote; `published_landed`; `failed_unchanged`; `failed_cleanup`; `replace_sees_base`; `Necessity`: `shared_names_overwrite`, `every_file_duplicates`, `unguarded_cleanup_loses_files`, `blind_resend_duplicates`. Gap: a target's cleanup of old unnamed files, and a coordinator restart during a write, are not modeled |
| `WvletFormal/Exchange/Traces.lean`, `ExchangeTraces.lean` | — | exports the exchange protocol conformance fixture |
| `WvletFormal/Incremental/ZSet.lean` | `ZSet` (rows with integer weights; `weight` sums a row's entries), `ofBag`, `neg`; `Query` (scans of numbered sources, `filter`, `project`, `unionAll`, `empty`) with `eval` over bags and `evalZ` over Z-sets; `subst`; `change` (added rows +1, retired rows −1); `File`, `kept`, `retired`, `added` (the file diff); `consolidate` (net weight per distinct row); `apply` (whole-row match, failing when a delete removes more copies than the table holds); `txChange` (one transaction's change against the files before it), `changesOf` (the changes of a sequence of states, one per transaction), `pairByKey` and `ChangeKind` (deletes and inserts of one key labeled as an update) | `evalZ_add`, `evalZ_neg`: linear queries are their own incremental version; `evalZ_subst`, `eval_subst`: the chain rule; `delta_correct`: a query's new result is its old result plus the query over its sources' changes; `cancel_correct`: rows both sides of a change share change nothing; `diff_split`: with unique ids and immutable files, the file diff splits each version into the kept files and the retired or added ones (compactions included); `apply_count`, `apply_some`: an apply adds each row's weight and fails only when a count would go below zero; `refresh_correct`: an incremental refresh equals a full rebuild; `changes_compose`: per-transaction changes, each against the state the earlier ones left (those of its batch included), carry the rows at `a` to the rows at `b`; `changes_net`: they sum to the one diff of the two versions; `rewrite_change_zero`: a compaction changes no row; `consolidate_each`: consolidating each transaction keeps the sum; `pairByKey_weight`, `pairByKey_one_to_one`: pairing by key keeps the Z-set, and pairs only one deleted and one inserted row per key. `Traces.lean`'s changeset cases replay `ZSet.pairByKey` and the net diff in `IncrementalConformanceTest`. Gap: delete files in `changes` are phase 2 of the changesets plan; keyed apply of declared keys is a later PR; NULL compares equal as a value, as whole-row match does |
| `WvletFormal/Incremental/Join.lean` | `ZEq` (equal weight for every row), `sumBy`; `joinZ` (inner join of Z-sets: weights multiply); `JQuery` (scans of sources named by `σ`, `filter`, `project`, `unionAll`, `join`, `leftJoin`, `empty`) with `eval` and `evalZ`; `leftZ` (left join of Z-sets: a left row without a match gives its padded row); `delta` (DBSP's Q^Δ: linear operators pass the change through, Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR, Δ(L ⟕ R) = ΔL ⟕ R_new + L_old ⟕ R_new − L_old ⟕ R_old); `Read` and `terms` (the delta as signed bag queries, which add or remove rows: a scan's inserted or deleted rows, new right side, old left side, no rows across a `union all`); `evalTerms`, `evalSide` | `sumBy_congr`: sums over Z-sets with the same weights are equal; `evalZ_congr`; `delta_correct`: the new result is the old result plus `delta`, for chains of joins and self-joins; `leftJoin_restrict`: the left rows of a left join's second part may be filtered to any superset of those matching a changed right row; `terms_correct`: the signed terms sum to `delta`; `join_refresh_correct`: applying the adding terms minus the removing terms to the old result equals a full rebuild, and the apply never fails; `rebuild_diff_correct`: so does applying the difference of a rebuilt result and the old one. Gap: right, full, and asof joins, and which keys `LeftJoinRestriction` takes from a condition, are not modeled; a join condition is any function of the two rows |
| `WvletFormal/Incremental/Aggregate.lean` | `KeyLocal` (an operator's rows of a key depend only on its input rows of that key), `CountInvariant`, `ofKeys`; `groupAgg` (one row per key: the key and `f` of its group), `group`; `dedup` as `distinct`; `partitioned` (window functions: the rows of each partition computed from its input rows); `Merges` (an aggregate with a merge `m`), `mergeRows` (stored rows merged with the aggregates of inserted rows); `addNull`/`sumNull`, `maxNull`/`maxOf` (SQL's NULL-skipping sum and max) | `recompute_correct`: recomputing the keys of the input rows whose weight changed, minus the table's rows of those keys, applied to the old result equals a full rebuild and never fails; `groupAgg_local`, `groupAgg_invariant`, `dedup_local`, `dedup_invariant`, `filter_local`: groupings (with any aggregate of the group's rows), `distinct`, and filters over them (`having`) are key-local; `partitioned_local`, `partitioned_invariant`: so are window functions whose rows keep their partition key; `mergeRows_correct`: for an insert-only change, merged rows equal the recomputed rows; `count_merges`, `sum_merges`, `max_merges`. Gap: projections over an aggregation, aggregations without `group by` (one row even over no input), and min (max of the reversed order) are not modeled; aggregate values are integers |
| `WvletFormal/Incremental/Cte.lean` | `JQuery.inline` (each name a query reads replaced by its definition) | `eval_inline`: inlining CTEs keeps the rows, however often one is read; `inline_inline`: so for CTEs over CTEs; `cte_refresh_correct`: a refresh by the delta terms of the inlined query equals a full rebuild of the query with its CTEs evaluated. Gap: name scopes, and aggregations over the inlined query, are not modeled |
| `WvletFormal/Incremental/Keyed.lean` | `keyedApply` (deletes by key, inserts by row; fails on a repeated or missing delete key, a repeated insert key, or an insert key the table keeps), `keyedChange` | `keyed_correct`: applying the keyed change of a key-unique result to its old rows gives the new rows; `keyed_stale`: rows that differ from the old result outside the key are kept as stored; `keyed_unique`: a keyed apply keeps a table unique by key. Gap: a full build's key uniqueness is not checked |
| `WvletFormal/Incremental/Window.lean` | `windowChange` (the rows entering a time window inserted, the rows leaving it deleted), `bindZ` | `window_change`: the new window's rows are the old window's rows plus its change; `window_correct`: moving the window of a filter read as a source changes any join query by its delta over the window's change, with every other source unchanged; `window_terms`: that delta as the delta plan's terms. Gap: the binding of context functions to the build's time and the old-time literals are not modeled |
| `WvletFormal/Incremental/Traces.lean`, `IncrementalTraces.lean` | — | exports the incremental model conformance fixture |
| `WvletFormal/Oltp/Commit.lean` | `State`, `Writes`, `apply`; `stateAt` (the log prefix 1..v); `Txn` (isolation, read version, read set, writes computed from what it read); `checkSet` (reads under SSI, writes under SI); `conflict`, `accept` (with a window of kept versions), `submit`, `runHist`; `serialLog`; `restrict`, `resolversConflict` | `history_checked`: every committed transaction's check set is untouched between its read version and its own; `si_first_committer_wins`; `ssi_reads_unchanged`; `serial_of_covered` / `ssi_serializable`: when each check covers its reads (always under SSI, under SI when a transaction writes what it reads), the log equals running the committed transactions one at a time; `invariant_every_version`; `resolvers_decide_same`: any split of the keys among resolvers decides as one; `window_decides_same`; `extra_rejections`: resolvers that also reject transactions for reasons of their own, such as a memory limit, have the history of the others submitted alone |
| `WvletFormal/Oltp/Pipeline.lean` | `PState` (checked history, versions written, durable, and applied, unanswered rejections), `pstep` over `submit`, `write`, `sync`, `publish`; `Recovered` (the logs a crash may leave) | `pipeline_history`: checking during a sync gives the history of `Commit.lean`; `acknowledged_recovered`: no crash loses an acknowledged version; `recovered_history`: a recovered log is the history of a prefix of the submissions; `rejected_waits`, `retry_after_rejection`: a rejection waits for the versions it was checked against, so a retry doesn't meet them again |
| `WvletFormal/Oltp/Replica.lean` | `Ver` (key, version, value), `buildFrom`, `replica` (versions 1..a applied), `readAt` (the last entry of a key at or below v), `gc` (drop entries shadowed at or below a horizon) | `replica_reads_prefix`: a read at v ≤ a equals `stateAt` v; `read_per_key`: a read depends only on its key's entries in order; `gc_keeps_reads`: GC under horizon h keeps every read at v ≥ h |
| `WvletFormal/Oltp/Compaction.lean` | `gcOldest` (`gc` that also drops deletes at or below the horizon), `mergeRuns` (n neighbouring runs into one), `mstep` (a flush or a merge), `mrun` | `mergeRuns_keeps_reads`: a merge at h keeps every read at v ≥ h; `mrun_valid`: after any flushes and merges, the runs are a valid checkpoint at the highest horizon of the merges; `dropped_delete_resurrects`: a merge without the oldest run must keep deletes |
| `WvletFormal/Oltp/Index.lean` | `Key` (`row pk`, `ix v pk`), `RowOp` (`upsert`, `delete`), `opWrites` (the row and its index entries in one write set), `rowTxn`, `IndexInv` | `rowTxn_covered`: a row transaction writes every row it reads; `index_consistent`: at every version an index entry exists exactly when its row has that value, under SI, SSI, or a mix; `index_sub_table` |
| `WvletFormal/Oltp/Mirror.lean` | `net`, `rewrite` (the keyed rewrite of a batch), `slice`; `Mirror` (rows, cursor), `Attempt` (`batch`, `reseed`), `step` (L-Store's `oltp_mirror` rule); over files: `DataFile` (id, `since`, rows), `DelFile` (seq, keys), `Layers`, `view`, `morCut`, `cowCut`, `compact` (from a base, checked by `Compat`), `retire`, `feed` (the log after a pin, then an archive range: `ok`, `expired`, or `gap`), `lstep` | `rewrite_apply`, `batch_from_older`; `mirror_at_cursor` / `mirror_reads_as_replica`; `retry_noop`; `morCut_view` / `cowCut_view`: merge-on-read and copy-on-write cuts read as the keyed rewrite; `compact_view`: a compaction from an older base keeps the visible rows; `retire_view`; `feed_slice`, `feed_expired_iff`; `lmirror_at_cursor`, `lretry_noop`, `compact_retry` |
| `WvletFormal/Oltp/FreshRead.lean` | `freshRead`: the rows at version v that pass a filter, from a mirror at an older version and the changes after it | `freshRead_eq`: filtering the mirror's scan and the new rows on their own gives the filtered keyed rewrite; `fresh_read_snapshot`: it has the store's rows at v that pass, each once; `filtered_changes_wrong`, `newer_mirror_wrong`: dropping only the keys whose new row passes the filter, or reading a mirror past v, is wrong |
| `WvletFormal/Oltp/History.lean` | history marks: `Entry` (a version's mark and writes), `Store` (log, the mark its commits are under), `Reach` (every store ever opened: new ones, copies at any version, commits), `markAt`; the mirror with marks: `Marked`, `mstep` (a cut that compared a base version and mark), `rebuild`, `MReach` | `same_history`: equal nonzero marks at a version mean equal logs up to it; `marked_mirror_at_cursor`: whichever copies cut, the mirror equals the snapshot of every store that has its mark at its version; `stale_base`: a cut from another base than the mirror's is rejected; `marked_progress` |
| `WvletFormal/Oltp/TxnFiles.lean` | transactions whose writes are in files: `State` (files, those of open and submitted transactions, the records that name them, runs), `step` over `write`, `rollback`, `submit`, `append`, `answer`, `flush`, `merge`, `delete`, `restart` | `needed_are_there`: the files that a replay or a run reads are there after any steps; `submitted_must_stay`: a deletion before the commit's result is known loses the commit; `check_in_parts`: a check up to a version m and one after it decide as one check; `check_more`: checking more keys only rejects more |
| `WvletFormal/Oltp/SharedTxnFiles.lean` | files of large transactions on shared storage, over the claims of `SharedCheckpoints.lean`: `View` (what a writer knows: named checkpoints, files of the records after the newest, files of unanswered commits), `step` over `takeover`, `upload`, `append`, `publish`, `reject`, `claim`, `delete` | `needed_are_there`: the next writer finds the kept checkpoints and the files of all later records; `unknown_must_stay`, `log_must_stay`: not if a writer deletes the files of commits it has no answer for, or looks only at checkpoints |
| `WvletFormal/Oltp/Epoch.lean` | `Quorums` (intersecting), `majority n`; `Node`, a disk (promise, epoch, log, ghost accepted logs), `Sys` (writer logs, bases, and members per epoch, ghost seal replies and acknowledgements); `step` over `start`, `sealNode`, `recover`, `append`, `deliver`, `ack`, and `admit`, which changes the members with the writer's next claim; `Inv` | `run_inv`: every run keeps `Inv`; `acked_in_later`: a prefix acknowledged in epoch e is a prefix of every later epoch's log; `sealed_rejects`: a node sealed by epoch x takes no log of an earlier epoch |
| `WvletFormal/Oltp/ObjectLog.lean` | the commit log on an object store: `Entry` (claims and appends of a serial log), `holder` (the newest claim), `versions`, `step` | `acked_kept`: an acknowledged version keeps its value whoever writes later; `resume_whole`, `resume_decides`: a writer that opens from a checkpoint and the entries after it has the state of the whole log and decides the same; `fenced`: a writer acknowledges nothing after another's claim until it opens the log again; `retry_rejected`: an append that landed is rejected when sent again |
| `WvletFormal/Oltp/SharedCheckpoints.lean` | checkpoints on shared storage while writers replace each other: `State` (the last claim, what each writer's last claim names, the objects), `step` over `takeover`, `upload`, `claim`, `delete` | `named_are_there`: the storage has all that the last claim names; `delete_newer_loses`: not without the rule about epochs |
| `WvletFormal/Oltp/ReadLease.lean` | until when a writer that may be replaced answers reads: it counts from when it sent the last answered request, the next writer waits for the silence of a majority that promised it their log | `no_read_after_open`: once the next writer may open, the old one never serves again; `late_request_reads_old`, `answer_time_reads_old`: each half of the rule is needed |
| `WvletFormal/Oltp/SharedLog.lean` | the cut of the archive by each writer's last claim, and the deletion of old claims | `pinned_are_there`: a pin at or above every earlier cut keeps the records after it; `claimed_is_newest`: a writer that finds its claim still there after it put the next one has the newest claim |
| `WvletFormal/Oltp/SplitLog.lean` | a design, not code: a log split by key range, where each part of a commit names all its ranges; `keep`, the versions that a new writer goes on from | `kept_is_whole`: each has all its parts; `durable_is_kept`: a version that was durable with all before it is kept; `out_of_order_loses` |
| `WvletFormal/Oltp/Traces.lean`, `OltpTraces.lean` | — | exports the OLTP conformance fixture |

## Keeping the model and the code in sync

A proof only describes the shipped code while the two agree, so each model exports its expected
behavior as traces:

- `lake exe activity-traces` writes
  `wvlet-runner/.jvm/src/test/resources/wvlet/lang/runner/activity/activity-traces.json`.
- `ActivityModelConformanceTest` (sbt, no Lean needed) replays every trace against
  `InMemoryItemStore`, `SQLiteItemStore`, `TaskQueue`, and `BatchExecutor.recoverItems`.
- `lake exe typer-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/typer/typer-traces.json`: every pair of
  the domain for `unify`, `canCoerce`, and `widen`, and every list of up to three types for
  `findCommonType`, with lists of decimals and other numbers. `TypeCoercionConformanceTest` (langJVM) replays it against `TypeInference`,
  binding each `other n` to a concrete type (date and varchar) and comparing errors
  by error-ness, since the model abstracts error messages.
- `lake exe operator-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/typer/operator-traces.json`: every
  arithmetic operator, `=`, the ordering comparisons, and `and` / `or` over every pair of an
  operand sample (each `Ty` constructor, json as an `other` type, dates, four decimals including
  one past the precision cap, an unresolved decimal, an unresolved type, and a function
  reference). `OperatorTypingConformanceTest` (langJVM) replays it against `TyperRules`.
- `lake exe model-build-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/pipeline/model-build-traces.json`: every
  graph on three models (512, self-loops included) with its cycle, the build order of every
  selection, and every single selector; selector parsing edge cases; and edge derivation over
  every reference set of two materialized models and one ephemeral model, plus longer ephemeral
  chains. `ModelBuildConformanceTest` (langJVM) replays it against `ModelOrder`.
- `lake exe sql-fold-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/codegen/sql-fold-traces.json`: every
  block shape folding can reach (720) with the operators it accepts, and every pipeline of up to
  three operators with its blocks. `SqlFoldConformanceTest` (langJVM) replays the decisions
  against `SQLBlock.accepts`, and compiles each pipeline that Wvlet can write one node per operator
  to check its number of SELECT blocks.
- `lake exe rewrite-expr-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/transform/rewrite-expr-traces.json`:
  `+` over every pair of atoms (literals of each type, NULL, and typed columns) and nested `+`,
  `s"..."` with up to three parts, `if(...)` with two and three arguments, and the rules inside
  each other, each with its rewritten expression and its DuckDB value on 12 rows covering NULL and
  non-NULL columns. `RewriteExprConformanceTest` (langJVM) rewrites each input with the shipped
  rules and compares the result node by node, types included; checks that a second run changes
  nothing; and runs the rewritten SQL on DuckDB to compare values with the model.
- `lake exe name-lookup-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/lookup/name-lookup-traces.json`: every
  scope program of up to three operations over three handles and two names; global lookups over
  one or two units (two basenames; preset, default, `p`, and `q.r` packages), and over two statements
  of a session with and without a file, from five package and import contexts, with and without a
  local binding, the definition that a scan typed with each one expands to, and what each statement
  sees when it is compiled again; the choice among up to
  two definitions in the text of a reference and one outside it; and every symbol kind, completing or not,
  with no same-named column, one of unknown type, one of known type, and a parameter of the enclosing
  model (identifiers), and with a
  table, inside and outside a model with a parameter of the name (relation names); and qualified names `<head>.s.t` whose head names a connector, an
  imported database, or neither, with and without a bound table declaration and the table in the
  named and the active catalog (qualified names).
  `NameLookupConformanceTest` (langJVM) replays it against the real `Scope`, `GlobalSymbolIndex`,
  `findSymbolByName`, `identifierRules`, and `resolveTableRef`, running the completing cases inside
  the symbol's completer.
- `lake exe pushdown-filter-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/pushdown-filter-traces.json`:
  inner, left, right, and full joins of two inline tables (NULL keys and values, a duplicate
  row) under `a = c` and `a = c and b < d`, each with one of 11 WHERE conjuncts over the left
  input, the right input, both, or no column, with the model's placement and rows.
  `PushDownFiltersConformanceTest` (engineJVM) runs `Normalize` and `PushDownFilters` on each
  query's bound plan (`select` before `where`, so the conjunct is a filter there) to check
  where the conjunct went, and runs the query to compare rows.
- `lake exe not-in-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/not-in-traces.json`: a left
  table with NULL and duplicate targets against six subqueries (values without a NULL, with a
  NULL, only a NULL, none, duplicates, and no match), with SQL's rows of `a not in` and `a in` as
  WHERE conjuncts and the value of both per row, plus a NOT IN correlated by `k = b`.
  `NotInConformanceTest` (engineJVM) runs each query with decorrelation on and off (the anti
  join and the value set), the select items in Wvlet and SQL, compares rows with the model and
  DuckDB, and checks the uncorrelated plan: no join over an empty subquery or one with a NULL,
  an anti join otherwise.
- `lake exe factor-or-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/factor-or-traces.json`: 21 WHERE
  conditions that are an `or` (a common conjunct, absorption, no common conjunct, three branches,
  duplicate and reordered conjuncts, a complement, IN lists with and without a NULL value,
  `'x,y'` against `'x', 'y'`, `s = 'null'` against `s = null::string`, `b and a = 1` against
  `c and a = 1`, `'x  y'` against `'x y'`, and branches over both join inputs, with NULLs that
  make a branch unknown) over an inline table with NULLs in every column,
  with whether the model factors each one, into how many conjuncts, the factored condition, the
  rows, and the condition over a join of the table's two halves on the row id (`b` and `c` as
  `l.v` and `r.v`, alone and with a TRUE `exists` in each branch), with the filters its factored
  conjuncts imply on the left (`l.a`, `l.v`) and right (`r.v`, `r.s`) inputs.
  `FactorOrConformanceTest` (engineJVM) runs `Normalize` on each bound condition to check that it
  factors as the model does, and runs the condition (FactorOr on and off) and its factored form
  to compare rows with the model and DuckDB. It runs the join form as an inner join ON and a left
  join ON (factored by `Normalize`), and as a WHERE and a left join ON beside an `exists`, a WHERE
  with an `exists` in each branch, and a correlated EXISTS body (factored by `Planner.factorOr`),
  against the model's rows and DuckDB, with `or_implied_filters` on and off. It checks that
  `PushDownFilters` adds to the inner join's conditions exactly the implied filters the model
  gives, each reading only its input. It also replays collisions outside the model's
  conditions (a literal that prints like two `coalesce` arguments or a list, and a LIKE with an
  ESCAPE character) against DuckDB.
- `lake exe decorrelate-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/decorrelate-traces.json`: an
  outer table with NULL and duplicate rows against an inner table with NULL keys and duplicate
  matches, with the rows of `exists` and `not exists` over 8 subquery WHEREs (a key, a key and a
  residual, a key and a local filter, only a residual, a key over another column, two keys, a
  key and a negation, and an OR of two correlations), of 5 `in` subqueries (uncorrelated,
  correlated by a residual, by a key, and with a local filter), and of 4 conditions with an
  EXISTS under OR and NOT over 4 key correlations; plus the pushdown model's semi and anti join
  cases (24: both ON conditions of the pushdown fixture with each conjunct over the outer input
  or no column), with placement and rows. `DecorrelateConformanceTest` (engineJVM) runs each
  query, compares rows with the model and DuckDB, checks the join kinds (a semi or anti join per
  conjunct, a left join per mark, and a left join over a semi join per numbered mark), and runs `Normalize` and `PushDownFilters` on the pushdown
  cases to check that the conjunct moved into the outer input.
- `lake exe scalar-subquery-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/scalar-subquery-traces.json`: an
  outer table with a NULL key, duplicate rows, and a key without a group against an inner table
  with NULL keys, a group whose values are all NULL, and duplicate rows, with the value per outer
  row of 7 aggregates (`count(*)`, `count(d)`, `sum`, `max`, `count(*) + 1`,
  `coalesce(sum(d), 0)`, and a CASE over `count(*)` that is NULL on matched groups) over 4
  correlations (a key, a key with a local filter on NULLs or on values, and two keys), and of 6
  items without an aggregate call (a constant, `d`, `coalesce`, and CASE) over a table with one row
  per key.
  `ScalarSubqueryConformanceTest` (engineJVM) reads each row's value back through WHERE conditions
  (`is null`, `= v`, and one under OR), with decorrelation on and off, compares rows with the model
  and DuckDB, and checks the plan: one left join over an aggregation, with the
  `CASE WHEN key IS NULL` above it exactly when the value over no rows is not NULL.
- `lake exe semi-reduce-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/semi-reduce-traces.json`: an
  outer table with a NULL key and inputs `l` and `r` with NULL keys and values and duplicate rows,
  with the rows that IN, NOT IN, EXISTS, and NOT EXISTS keep over `select lk from l, r where lk =
  rk` and 3 extra conditions across the inputs (`<>`, `<`, and an OR with `is null`).
  `SemiReduceConformanceTest` (engineJVM) runs each query with `reduce_semi_joins` on and off,
  compares rows with the model and DuckDB, and checks that the rule turned the subquery's inner
  join into a semi join.
- `lake exe self-join-aggregate-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/self-join-aggregate-traces.json`:
  a table `t(k, x, id)` with NULL keys, NULL values, and repeated values, with the rows that
  EXISTS, IN, and `select distinct t1.k` keep over `t as t1 ⋉ t as t2 on t1.k = t2.k and t1.x <>
  t2.x`, its left side whole or filtered. `SelfJoinAggregateConformanceTest` (engineJVM) runs each
  query with `self_join_aggregate` on and off, compares rows with the model and DuckDB, and checks
  that the rule turned the whole-table self join into an aggregation and left the filtered ones.
- `lake exe semi-anti-probe-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/semi-anti-probe-traces.json`:
  an outer table `b(k, s, id)` and a table `t(k, s, a, c, id)` with NULL keys and values, with the
  rows that `exists (t on k [and s <>] and q) and not exists (t on k [and s <>] and p)` keeps, in
  either order, with and without each residual, for 2 filters `q` and 2 three-valued filters `p`.
  `SemiAntiProbeConformanceTest` (engineJVM) pads t with rows of keys b doesn't have (so that both
  joins build on b), runs each query with `semi_anti_one_probe` on and off, compares rows with the
  model and DuckDB, and checks that the two joins became one RIGHT SEMI join with an exclusion.
- `lake exe aggregate-windows-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/runtime/aggregate-windows-traces.json`:
  tables `i(g, x, id)` and `e(e, w)` with a NULL key, a NULL value, a repeated key of e, and keys
  either lacks, with the rows of `select i.id, e.w, (select f(i2.x) from i as i2 where i2.g = i.g)
  from i, e where i.g = e.e` for min, max, avg, and sum, computed over the join's partition (the
  window) and over i's group. `AggregateWindowsConformanceTest` (engineJVM) runs each query with
  `aggregate_windows` on and off, compares rows with the model and DuckDB, and checks that the rule
  turned min, max, and avg into windows and left the sum, whose two values differ.
- `lake exe flow-run-traces` writes
  `wvlet-runner/.jvm/src/test/resources/wvlet/lang/runner/flow-run-traces.json`: 8 named histories
  (pause, takeover, and wake-up among them) and 60 generated ones of 25 steps over one run.
  `FlowRunStoreSuite` replays them against every `FlowRunStore`, by `start` and by `claimRunSlot`.
- `lake exe job-queue-traces` writes `wvlet-server/src/test/resources/wvlet/lang/server/job/job-queue-traces.json`:
  160 generated runs of 40 operations, limit changes included, over four queue trees, and every pair of writes on a job's
  row, 100 runs of 40 operations over three machines and a pool, and 300 runs of 14 operations on the launches of a task. `JobQueueConformanceTest` replays them against `JobQueues`,
  `JobStore`, `TaskPlacement`, and `MachineTasks`.
- `lake exe fusion-traces` writes `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/fusion-traces.json`:
  a table `t(a, b, x)` with NULLs in the filter columns and in x, 4 filters (one keeping no rows),
  and for count(*), count, count distinct, sum, min, max, avg, and array_agg the value over each
  filter's rows, the masked value over the rows of their `or` (`fused`), and the FILTER-clause value
  over those rows (`filtered`). `FuseAggregatesConformanceTest` (engineJVM) runs a cross join of one
  global aggregation per filter with `fuse_aggregates` on and off, compares rows with the model and
  DuckDB, runs the FILTER form against `filtered`, and checks that the table is read once, except
  for count distinct and array_agg, whose aggregations run on one thread; the `if` form differs for array_agg.
- `lake exe pivot-traces` writes
  `wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/transform/pivot-traces.json`: 365 pivots
  as Wvlet text, with the grouping keys and select items of the rewrite as SQL, and the rows of
  `pivot`. They cross the lists of values (one and two keys, NULL, a value twice, numbers), given
  and implied grouping keys, the aggregates (none, one, two, with a FILTER clause, an expression),
  and inputs with NULLs in every column, without a listed value, and without rows.
  `TrinoRewritePivotConformanceTest` (langJVM) compares the keys and items with the plan of the
  rule, and `PivotAgreementTest` (runnerJVM) the rows with the Wvlet engine, DuckDB's own PIVOT,
  and Trino.
- `lake exe log-catalog-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/catalog/log-catalog-traces.json`: 13
  scenarios (recreate of a dropped name, rename then reuse of the old name, one name created twice
  in a batch, a create and a drop in one transaction, a transaction rejected as a whole, appends in
  one batch, a name swap in one transaction, drops of unknown tables) and every choice of three
  single-op transactions over two batches, with which transactions the committer accepts and the
  tables and files a read at every seq sees. `LogCatalogConformanceTest` (engineJVM) commits each
  case on a reference catalog kept in the test sources, compares acceptance and every read (rows
  sorted by id), and checks that a follower replaying the records reads the same. The real
  committer and relations replace the reference when `wvlet-lstore` lands. Its `deleteRuns` are runs of
  `DeleteFiles.run` (appends, cuts, compactions, retires, copy-on-write deletes, and guarded writes),
  with each compaction's date and rows and each delete's kept rows computed at its base; the test
  commits them as `AddFiles`, `AddDeletes`, `RewriteFiles`, and `RetireFiles` under their conditions
  and compares acceptance, the live data and delete files, and the visible rows (with and without
  pruning) on the committer and a follower.
- `lake exe federation-pushdown-traces` writes
  `wvlet-runner/.jvm/src/test/resources/wvlet/lang/runner/federation/federation-pushdown-traces.json`:
  the tables `l` and `r` (the pushdown fixture's rows) on the connectors `left` and `right`, an
  unqualified table `m` on the active connector `left`, `values` `t`, a source-connector table `s`, and
  an engine table `n`; one conjunct over inner, LEFT, semi, and anti joins of `l` and `r` (the pushdown
  fixture's ON conditions and conjuncts) with its side and rows; 12 statements with the plan
  after filter movement, the root's label, the cut plan, and the rows; and 15 shipping statements
  (`right` allows `shipRows`, `left` has `acceptLocalRows`, at most 3 rows fit) with the plan after filter movement and
  shipping, its cut, the row count of every join input, and the rows; and 12 aggregations over a
  join of `l` and `r` with the input `eagerSide` aggregates first, its keys, and the rows with and
  without eager aggregation.
  `FederationPushdownConformanceTest` (runnerJVM) checks the fixture's shape (every scan names a
  table, every remote part reads only its own connector's tables, row widths match the columns),
  replays each single-conjunct case against `FederationPushdown.side`, and replays filter movement
  and the cut of each statement against `FederationPushdown.pushFilters` and `FederationSplit.cut`,
  and shipping and the cut of each shipping statement against `FederationShipping.ship` (the
  runner has no semi or anti join node, so the 3 statements with one are skipped), and the input
  and keys of each aggregation against `FederationAggregation.plan`.
- `lake exe exchange-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/distributed/exchange-traces.json`: 48
  pseudo-random walks of 24 events and 24 scripted runs (consumer loss, attempt switch, producer
  loss and re-run, spill tiers, the oldest page leaving a full memory, pages produced below the
  acked token, speculative commits) over the three durability levels, with each
  event's response and the whole state after it, and 40 walks of stream reads, bucket moves,
  hot-bucket splits by producer task, and re-plans, and the join sides a split may take.
  `ExchangeConformanceTest` (engineJVM) replays each edge against the shipping exchange: an
  `ExchangeSink` and `ExchangeBuffer` per attempt (memory capped at `cap` pages, spilled at once)
  with its local or object-store spool, `CommitMarkers`, and an `ExchangeSource` scan as the
  consumer; the re-planning walks replay against the coordinator's `BucketAssignment`, and the
  join sides against `Replanner.splitsSide`. Its `writes`, 120 walks of 40 events and 22 scripted
  runs of appends and replaces, replay in `WriteConformanceTest` against `WriteCommit` with a target
  in memory. Its `recoveries`, 60 walks of 60 events and 6 scripted runs, replay in
  `RecoveryConformanceTest` against `QueryJournal`.
- `lake exe incremental-traces` writes
  `wvlet-engine/.jvm/src/test/resources/wvlet/lang/engine/incremental/incremental-traces.json`:
  6 source changes (appends, appends to existing groups, a delete by a rewritten file, a
  compaction with a new row, a replaced table, none) times 4 linear queries, 13 join queries (an
  inner join, a self-join, a filter and projection over a join, a three-way join, a join in a
  `union all`, and 8 with left joins, an antijoin, nested ones, and constant rows among them),
  and 8 aggregation queries (a grouping with count, sum, and max, the same with
  `having`, a grouping over an inner and over a left join, `distinct`, and `rank` partitioned by a
  key, alone, filtered, and over a left join) over two sources, with each source's retired and
  added files, the consolidated change, the apply to the model's table and to a table missing a
  row, and for aggregations the changed keys and the merge of an insert-only change.
  `IncrementalConformanceTest` (engineJVM) replays each case against `FileDiff`, the delta plan of
  `IncrementalDelta.terms` on the engine (with the sources' old and new versions),
  `ZSet.consolidate`, `RowDeletes`, and for aggregations `KeyedDelta` (keys and key filter) and
  `KeyedChange.merge`. 6 keyed cases (an update, stale stored rows, a NULL key, a missing delete
  key, an insert of a held key, a repeated insert key) are replayed against `KeyedDeletes`. 18
  window cases (a filter on a source, on one side of a join, over a join, in a `union all`, on
  the left side of a left join, and over one, each with the window shrinking, growing, and unmoved) run `ContextWindow.terms` on the engine at
  the new time over the sources' old versions.
- `lake exe oltp-traces` writes `wvlet-oltp/.jvm/src/test/resources/wvlet/lang/oltp/oltp-traces.json`
  (format: `plans/2026-12-12-oltp-engine.md`, "Conformance traces"): 157 commit cases (write
  skew, lost update, blind writes, phantoms, a read version in the future or outside the window,
  deletes, a key written twice, and every pair of six transaction shapes under SI and SSI,
  concurrent and sequential) with each transaction's outcome and the state at every version; 108
  index cases with the rows and index entries at every version; and 9 epoch runs over 3 nodes with
  majority quorums, with each step's outcome, each recovery's log, and the final nodes and writer
  logs; and 21 runs of two to four writers of a log on an object store, with each step's outcome and the
  versions after it; and 64 runs of flushes and merges of neighbouring runs, with every read from the highest horizon on. The `wvlet-oltp` conformance test (M1) replays the commit cases with 1, 2, and 3
  resolvers and reads every version on a replica; the log tier (M4) replays the epoch runs.
- The `Formal` workflow checks the proofs and fails when a committed fixture is stale.

When you change an activity state transition, a coercion rule in `TypeInference`, an operator
typing rule in `TyperRules`, the build
ordering in `ModelOrder`, a folding rule in `SQLBlock.accepts`, a rule in `RewriteExpr`, a name-lookup rule, where `PushDownFilters` moves a conjunct over a join, how the engine binds NOT IN, how
`FactorOr` factors an `or` (or the `ValueId` it compares conjuncts by), how the engine decorrelates
EXISTS, IN, and scalar subqueries, how a federated statement is split, the exchange protocol, the delta rules of incremental models, or the OLTP engine's commit checks, replica reads, index maintenance, or recovery epochs, update the model first, fix the proofs, regenerate the fixture, and then change the Scala code until the
conformance test passes.

## Known gaps of the typer model

The model proves today's behavior. These are left for follow-ups:

- Type variables are out of scope: `unify(TypeVar a, TypeVar b)` returns `b`, so it is not
  commutative on type variables.
- `varchar(n)` and `char(n)` have no common type with other lengths or with `string`.
- `=` and `!=` are boolean for any operands, errors included: an error operand does not
  propagate through them.
- Ordering comparisons and `and` / `or` reject NULL operands (`x < null` and `null and true` are
  type errors), unlike arithmetic, where NULL takes the other operand's type.
- Decimal results follow the "holds both operands" rule, not each engine's SQL precision rules
  (for example `p1 + p2` digits for multiplication).

## Known gaps of the SQL block folding model

- Subqueries are assumed to keep their row order. SQL may drop the ORDER BY of a subquery that has
  no LIMIT or OFFSET (Trino does), so a pipeline whose sort ends up in a nested block can lose its
  order: `order by x | select a | select b` sorts the inner block only. Hoisting such an ORDER BY
  to the outer block is a follow-up.
- Expressions are opaque. The scope flag stands for the name check in `SqlGenerator.scopeSafe`,
  which the model trusts; NULLs and three-valued logic are out of scope.
- A grouping is an opaque function of its input rows, and an aggregation includes its select
  list. The model does not check that SQL accepts a select list over a GROUP BY.
- A window is an opaque function of its rows. The model trusts `SqlGenerator` on which select lists
  have one (`hasWindow`), that a filter reads only partition columns (`whereOnPartitions`), and
  that a window doesn't follow the order of its input (`hasInputOrderedWindow`). The last one is
  checked only on DuckDB: elsewhere `order by x | select row_number() over ()` stays in one block,
  since a nested ORDER BY would give the window no order either.
- An expression or a window in a sort key orders the rows before SELECT, as SQL reads its names from
  the input, so a projection or grouping that computes a name it reads opens a nested block. A
  qualified key such as `t.k` means the input in a flow too, and folds. A windowed select list has no
  column map in the model, so `accepts` refuses it under such a sort key on the generator's flag. SQL's
  own ORDER BY (a Sort that `SqlParser` marks `readsInput`) means the input and folds.
- Operators outside the model (joins, set operations, pivot, sampling) always
  start a SELECT block of their own.

## Known gaps of the model build model

- Selector parsing (comma splitting, trimming, `+` stripping) is replayed by the fixture but not
  proved; the proofs start from parsed selectors.
- Models are names: the model trusts that `ModelBuildPlanner.graph` extracts each model's direct
  references from its plan. A cycle made only of ephemeral models is left to SQL generation, which
  reports it as a recursive model reference.

## Known gaps of the expression rewrite model

- Function names are lower-case strings in the model; Scala matches `if` case-insensitively, which
  `RewriteExprConformanceTest` checks separately.
- `cast(v as varchar)` renders integers and booleans the same way on every engine (`'7'`,
  `'true'`); the DuckDB replay checks this only for DuckDB.
- Snowflake has `IFF`, not `IF`, and SQL generation prints `IfExpr` as `if(...)` everywhere, so
  `ifRule_sound` assumes an engine with an `if` function.
- The rules trust the Typer's types. A `+` whose operand types the Typer leaves unresolved (e.g.
  columns of some inline tables) is not rewritten and reaches SQL as `+`.
- The stdlib's `s.concat(other)` prints SQL `||`, which is NULL-propagating; it is a function call,
  not a rewrite rule, so it is out of scope.

## Known gaps of the pivot model

- The theorem is about the group by that the rule builds, not about the SQL text. That the text of
  a condition or a FILTER clause means what the model says is only tested, by comparing it for the
  fixture's cases and running them on Trino.
- `filteredTemplate`, which inserts FILTER clauses into the SQL text of an inlined function, is not
  modeled. The fixture has functions with one aggregate call, with and without a clause of their
  own; `PivotAgreementTest` runs library functions with several calls on Trino and compares them
  with the engine. In a template that has a call with `within group` or `over`, every call still
  reads NULL in place of the other rows' columns, which is right only for an aggregate of a column
  that skips NULLs.
- An aggregate is a function of its rows in the order of the input. Trino promises no order, so the
  theorem says nothing about which order an `array_agg` of a group has.
- Items that read a column outside every aggregate call, and an unknown function that may be an
  aggregate, whose columns the rule replaces by `if(cond, k, null)`, are not modeled.
- The names of the columns are compared for the fixture's cases, not proved.
- A column that only the text of a function names, as `sql"count(*) filter (where u = 'x')"` does,
  stays an implied grouping key on Trino, as the rule doesn't parse the text. The engine and DuckDB
  read the clause and leave the column out, so the rows differ. Passing the column as an argument,
  or a `group by`, avoids it.
- Values are equal only when they are the same value: no collations, padding, NaN, or casts of a
  listed value to the type of its key.
- A pivot that lists no values isn't rewritten, and Trino reports it. So is a pivot without a group by over an
  input of unknown columns.
- DuckDB rejects a value listed twice, and only Trino takes an expression over several aggregates;
  the fixture names these cases, and the test checks that they fail.

## Known gaps of the name lookup model

- Tie order is replayed but not proved: within one file, and between same-named files of
  different folders, the newest registration wins; the proofs cover only strictly smaller
  basenames. `findFirstAnywhere` breaks basename ties in hash-map order, so the fixture accepts any
  tied candidate.
- Relation symbols are assumed well formed: `resolveTableRef` also leaves `from x` unresolved
  for a model whose type is not a relation, a table value whose expression is not a row array, or
  an alias whose tree is not a relation, which the model does not distinguish.
- CTE and flow-stage names (`Typer.prepare`) precede `resolveTableRef`; the model proves that tier
  (`resolveRelation_local`) but the fixture replays only `resolveTableRef`.
- Out of scope: GenSQL's second resolution (val substitution that ignores columns, and a lookup
  that falls back to any package), qualified expression names (`t.col`, type members, mixin
  method order), and function-call resolution through `FunctionInliner`.

## Known gaps of the filter pushdown model

- Only the join case of `PushDownFilters` is modeled: the conjunct sits directly over one join.
  Projections, aggregations, windows, set operations, and the walk that moves a conjunct through
  several nodes are out of scope.
- The equalities to constants the pass infers inside inner join trees (`a = b` and `a = 1` add
  `b = 1`) are not modeled; the placement check tolerates the extra conditions.
- The model treats an outer join's ON condition as one condition; the pass also moves its
  equalities between the inputs into hash keys. The row replay checks that NULL keys never
  match, but the key extraction itself is not proved.
- Semi and anti joins are replayed by `DecorrelateConformanceTest`, since queries reach them only
  through IN and EXISTS subqueries; the replay writes them with EXISTS. Right semi and anti joins, the `Join` nodes `ReorderJoins` builds,
  and ASOF joins are out of scope.
- The engine never turns an outer join into an inner join under a NULL-rejecting conjunct, so
  the model has no such rule.
- A TRUE conjunct that reads no column is dropped (by the binder, or by the pass itself), so
  for those cases the fixture checks that no filter is left; a FALSE one stays and is checked.
- The binder binds a WHERE directly over an inner join into the join's conditions, so the
  fixture's queries project before filtering: every conjunct then reaches the pass as a filter.

## Known gaps of the NOT IN model

- The subquery's value is a column, and the target a term over the left input; the model has
  no casts, so `inKeys`' common-type casts are trusted.
- Tuple NOT IN (`(a, b) not in (subquery)`, `Planner.bindTupleInSubquery`) and NOT IN over a
  value list (`a not in (1, null)`, which binds to the same `InList`) are not replayed.
- The correlated case is replayed for one equality correlation only; the residual conditions
  `Planner.correlatedJoin` adds for other correlated predicates are a general `corr` in the
  proof.
- The uncorrelated binding's plan-time evaluation of the subquery is trusted: the model starts
  from the subquery's rows.

## Known gaps of the OR factoring model

- The engine's key is `ValueId` (`ExprId.scala` in wvlet-engine); the model trusts that conditions
  with equal ids have the same value (`FaithfulOn`). The test of that assumption is generated:
  `ExprIdTest` ("tell near misses apart") and `EngineExprIdTest` ("tell the bound forms of SQL near
  misses apart") build pairs that differ in one constant, type, unit, option, sign, or scale and
  check that their ids differ. The fixture still replays the collisions of the old text key, the
  signature now printed as `VExpr.display`: `InList.sig` (a NULL value, and values joined with
  commas) and `Const.sig` (the text `'null'` against a NULL); `FactorOrConformanceTest` replays the
  `coalesce` and LIKE cases the model cannot state. No decision reads display text
  (`DisplayTextTest`).
- Expressions are deterministic and total in the model: a volatile function (`random()`) has no
  `ValueId`, so it is common to no two branches, and the model has no errors (division by
  zero, failed casts) whose evaluation order factoring could change.
- The binder factors conditions it hands to the shared planner code (with subqueries) on
  compiler expressions (`Planner.factorOr`), keyed by their SQL text with the whitespace inside
  literals kept. Its key used to be `exprName`, which names `l.v` and `r.v` alike
  (`oldExprName_drops_qualifier`). The replay runs each traced condition over a join, where `b`
  and `c` are such columns, through this copy of the rule. Lateral unnest ON conditions and ASOF
  join conditions use the same key but are not replayed.
- The engine keeps a bound `between` as one conjunct; the model splits every `and`, which has the
  same value.

## Known gaps of the decorrelation model

- Correlated scalar subqueries have their own model (below).
- The subquery is `from rs where ...` (with `select c` for IN): `planCorrelated` rejects other
  shapes, and the model has no projections, so an IN value is an inner column, and casts to a
  common key type are trusted.
- Which conjuncts are local is decided by the columns they read; the engine decides by binding
  each conjunct over the subquery's input, with inner names resolving first. The fixture's
  tables have distinct column names, so name shadowing is not replayed.
- The mark needs every correlated condition to be an equality (the engine rejects others); the
  model takes the keys as `outer = inner` pairs and does not replay the rejection.
- EXISTS in a select item parses in neither Wvlet nor SQL, so the mark's flag is replayed through
  WHERE conditions only.
- Uncorrelated EXISTS is decided at plan time and uncorrelated IN is the same semi join; one
  uncorrelated IN is replayed, and the NOT IN model covers the plan-time value sets.

## Known gaps of the scalar subquery model

- The fixture's values are replayed as select items of a plain projection (and through WHERE
  conditions). A select item of an aggregation (`select a, count(*), (select ...) ... group by a`)
  or next to `unnest` still fails to bind (`ColumnNotFound`), and is not replayed.
- The aggregate is a function of the group's rows, so the model trusts the engine's aggregate
  functions and `emptyGroupValue`'s plan-time evaluation over no rows; the fixture replays seven
  aggregates and expressions.
- The correlations are `outer = inner` equalities on columns; the planner rejects other
  correlations, and the model does not replay the rejection. Casts to a common key type are
  trusted.
- An item without an aggregate call over several matching rows is an error in SQL, which the
  engine doesn't raise. `planItem_sound` excludes it, and the fixture has one row per key.
- `Planner.decorrelateScalar` tells aggregating items from the others by
  `AggContext.callsAggregate`, set while binding. The model takes that as given;
  `ScalarSubqueryEmptyTest` checks it.
- The local/correlated split of the subquery's WHERE is `Decorrelate.holds_split`'s; the model
  starts from the key pairs and the local conjuncts.

## Known gaps of the L-Store catalog model

- The commit protocol below the record is not modeled: every model starts from one sequence of batches, and `Requests.lean` assumes that put-if-absent makes it. That a batch lands once when several committers put at the same seq, that a lost race is replayed and validated again at `seq + 1`, and that a lost answer is resolved or reported `Unknown` rest on `LogCommitFaultTest`, which runs four committers against dropped answers, delayed and duplicated puts, and crashes.
- No model has every operation, so a transaction that mixes operations of two models is only tested. `Commit.lean` has tables, their appends, and schemas. `SetSchema` is in `Schema.lean` (column ids and widenings, without the check of the base version), `RetireFiles` / `RetireAll`, clones, and partition sets in `PartitionSets.lean`, `RewriteFiles` in `Rewrite.lean`, `AddDeletes` in `DeleteFiles.lean`, workspaces in `Workspace.lean`, restores of tables in `Expiry.lean`, and `SetHorizon` in `Horizon.lean`. A drop in `Commit.lean` leaves the rows of the table's files, which the code does not change either.
- Snapshots and branches are modeled by the versions that they keep (`Expiry.lean`, `FullRoots.lean`, `Horizon.lean`) and merge (`MergeBase.lean`), not by name: that a snapshot's or a branch's name is free is only tested. `SetProperties` is not modeled.
- `Commit.lean` names a table that the same transaction created by the id `(seq, transaction, ordinal)` it will get. The log writes `[0, 0, ordinal]` there, so that the id doesn't depend on which transactions are accepted before it; resolving that is not modeled.
- The conditions of a commit are modeled apart from the operations of `Commit.lean`: `NoFileChangeSince` and `NoMatchingFileSince` in `DeleteFiles.lean`, `Rewrite.lean`, and `Pruning.lean`, `NoPathChangeSince` and `ReusesObjects` in `Workspace.lean`.
- Reading through a root is modeled (`Roots.lean`, `FullRoots.lean`, `ColumnarRoots.lean`); how a node finds the newest usable root, and the encoding of roots, are not.

## Known gaps of the federated pushdown model

- Eager aggregation is modeled over one join of two inputs with one aggregate at a time (several aggregates are one product monoid); the runner looks through a tree of inner joins and filters, treating the rest of the tree as the other input, and keeps the conditions above the aggregated input over its keys. Which partial aggregations are worth pushing (estimates) is outside the model.
- The model's partial row keeps all columns of its representative; the runner's keeps only the keys, which is all the conditions, grouping, and items above read.
- Which expressions a connector runs with the engine's meaning (`portable`) is a parameter: dialect semantics (NaN, collation, decimal scale, time zones) are the correctness rules' and the cross-engine conformance suite's.
- Projections, limits, sorts, aggregations, unions, and column pruning inside a part are not modeled; the plan has scans, filters, joins, and remote parts only.
- A conjunct that reads both inputs of an inner join stays above, and LEFT joins stay LEFT: the engine's `PushDownFilters` (its own model) handles both after the cut.
- Local files staying on DuckDB in a DuckDB-only statement is not modeled; every file is on the engine.
- Semi and anti joins are `exists`/`in` subqueries in the runner's plans: a conjunct next to one already filters its left input, and a conjunct holding a subquery stays where it is. Asof joins take no conjuncts.

## Known gaps of the OLTP model

- Each committed transaction takes its own version; a group commit is consecutive versions in one append, and a transaction with no writes takes a version too (the fixture has none: the engine may answer read-only transactions without the sequencer).
- Resolvers record only committed writes. A FoundationDB-style resolver that records the writes of every transaction it accepted, even one another resolver rejected, only rejects more; that is not modeled.
- The check and the log append are one step; a crash between them is the epoch model's, whose entries are opaque and not tied to commit versions.
- A delivery replaces the node's log with a prefix of the writer's log; incremental appends and truncating a node's tail from an older epoch are the implementation's.
- `Compaction.lean` models which entries a merge keeps, and `read_per_key` why sorting them by key is safe (a merge must keep each key's entries in order); duplicate writes of a key in one version must keep their order too.
- One non-unique index per table; unique indexes and their constraint checks are not modeled.
- The mirror over files (`Mirror.lean`) models one table, one commit per seq, and non-null keys. L-Store's rule for several transactions of one batch (`AddDeletes` before `AddFiles`, another order deferred to the next batch) and null keys, which no delete matches, are the implementation's.
- The log on an object store (`ObjectLog.lean`) starts from a serial log: that a conditional create lands once, and how a lost answer is resolved, are not modeled here or in `LogCatalog/Commit.lean`, which also starts from one sequence. `ObjectCommitLogTest` and `LogCommitFaultTest` test them. An append holds one version.
- The archive in `feed` is one contiguous range of the log's versions; a hole between segments (`CORRUPTED_LOG_RECORD`) is `LogArchive`'s check, and that the archive agrees with the log is the epoch model's `acked_in_later`.

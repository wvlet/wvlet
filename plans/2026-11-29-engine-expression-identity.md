# Engine expression identity: typed keys instead of `sig`

## Goals

- Two expressions are treated as one only when that is proved. What can't be proved is different: a missed match costs speed, a false one returns wrong rows (#2640).
- A function whose state isn't part of its identity doesn't compile, or is in a small reviewed list.
- Printed text (`VExpr.sig`, generated SQL) is for people. No decision about rows reads it.
- This note settles the design of PRs 2-5. It contains no production code. PR 1 (nested constants in `valueSig`) is separate.

## Background

Claims are from reading main at 2cbcfe8e0 or from throwaway prototypes; each says which.

### Three notions of "same" exist today, and all three are wrong somewhere

- **`sig`** (text): the binder and most optimizer passes. #2640 and PR 1 are its bugs.
- **`==`** (case classes): common subexpressions, partial aggregates, windows, plan keys. It compares closures by reference, and nested constants by Scala's `==`, where `List(1) == List(1.0)`.
- **SQL text of the unbound expression** (`exprText`, `exprKey`): ORDER BY, GROUPING SETS, and the planner's copy of FactorOr. The original proposal covers none of these.

### Queries that return wrong rows

Found while checking the sites. All run on main at 2cbcfe8e0, with the same SQL run by the bundled duckdb_jdbc as the reference. Not fixed here. `t(k, s)` is `(1, 'a b'), (2, 'a  b'), (3, 'c')`; the second string has two spaces.

| # | Query | Engine | DuckDB | Cause |
|---|---|---|---|---|
| W1 | `select k, replace(s, 'a b', 'z') from t order by replace(s, 'a  b', 'z'), k` | k = 2, 3, 1 | 1, 3, 2 | `printSql` collapses whitespace inside string literals, so the sort key is read as the select item |
| W2 | `... group by grouping sets ((s = 'a b'), (s = 'a  b'))` | one key twice | two keys | the same, in `expandGroupingSets` |
| W3 | `select k, j, coalesce(k = 1, false) from u order by coalesce(j = 1, false), k`, and the same pair in GROUPING SETS (`u` is `k, 4 - k as j`) | sorted by k = 1 | sorted by j = 1 | the SQL generator prints `f(x = 1)` as `f(1)`, so different calls have one text |
| W4 | `where ((coalesce(k = 1, false) and s = 'a b') or (coalesce(j = 1, false) and s = 'c')) and true = (exists (select 1))` | 1 row | 2 rows | the same text, in `Planner.factorOr` |
| W5 | `select case when k > 0 then [1] end, case when k > 0 then [1::double] end from t`, and the same with maps | `[1]`, `[1]` | `[1]`, `[1.0]` | `CommonSubexpressions` uses `==`. With `common_subexpressions` off it is right |
| W6 | `select list_transform([1], lambda y: random()) from t` | one value for all rows | one per row | `isDeterministic` looks for the name `random`, and a lambda body is not a child |

- The causes of W1-W4 and W6 are from reading the code the query goes through; W5's is confirmed by turning the toggle off.
- PR 1 changes `valueSig` and doesn't reach W5, which uses `==`.
- For W5, aggregates over the same two arguments are right, because they match by `sig`, which prints `1.0`. On Scala.js it prints `1` for both.

### What the prototypes showed about the proposal

- **The census was low.** The macro reported through compiler warnings, and some were dropped: `tuple_in` appeared only when its file was compiled alone. `random` and `uuid` were not instrumented, so "the macro called them pure" was not tested. Writing results to a file instead gives **139 sites on 2cbcfe8e0: 90 capture nothing, 7 only declared values, 9 values beyond their declared key, 33 values with no key**. There were 142 on 71c0f4fe5, not 139.
- **Global state is invisible, as claimed.** A lambda reading a global counter or `System.nanoTime()` passes as pure, and so do `random` and `uuid`.
- **The macro has other holes.** It accepts a lambda that reads a parameter through an object, or a class, declared inside the method. It rejects a local `def` that captures nothing, which is safe.
- **It compiles on all three platforms** (engineJVM, engineJS, engineNative, same sources).
- **"Values carry their runtime type" doesn't hold on Scala.js.** `Seq(1.0)` holds a value whose class is `java.lang.Byte`, as `Seq(1)` does, and `-0.0` prints `0`. The bits of `-0.0` differ, as on the JVM.
- **"Log every disagreement" would log nothing.** A structural id beside `sig`, over one run of `engineJVM/testOnly wvlet.lang.engine.*` at fb8785462: 416,480 comparisons at the instrumented `sig` sites, none where they disagree. The existing tests can't accept PR 2 by themselves.
- **`==` disagrees with the id often.** At the common-subexpression site, 2,978 comparisons (233 distinct) are different by `==` and equal by id, mostly `make_timestamp` and `round`. Switching these sites changes plans. The other direction had 825: W5 from my probe queries, and node classes the prototype didn't know (`FusedDecimalMul`, `SharedRef`), which is why `id` must be abstract.
- **"Volatile expressions never match by value" is too strong.** The engine and DuckDB both return true for `sum(random()) = sum(random())`, and the binder's second pass must find the calls of its first. The same holds for "`opaque` equals only itself": a value bound twice would not be found (`Unknown window call`).

## Design

Lane: Express. Docs only; the user pre-approved the PR and its auto-merge.

### Two relations, one id

- `VExpr.id: ExprId` is abstract, so each of the 23 `VExpr` classes must define it. It is (tag, parameters, ptype, children). There is no public constructor and no `toString` that a decision could use.
- **`ExprId` answers "is this the same call?"** Only the binder uses it, within one scope: aggregate calls, group keys, window calls. Volatile calls may match here, as they do now.
- **`ValueId.of(e): Option[ValueId]` answers "does this have the same value?"** It is None when any part is volatile or opaque. Every optimizer, planner, and executor site takes `ValueId`, so it can't forget the check. Many sites call `isDeterministic` separately today.
- `AggCall`, `WindowCall`, `SortKey`, and `FrameSpec` have ids too. `==` and `hashCode` of `VExpr` stay as they are; no matching site may use them after PR 4.

### Values (`Identity[P]`)

| Case | Decision |
|---|---|
| NaN | Canonical bits (`doubleToLongBits`): one NaN, equal to itself |
| `0.0`, `-0.0` | Different, as `1 / x` tells them apart. Costs a missed match; grouping of values is not affected |
| Decimals | Unscaled value and scale: `1.0` and `1.00` differ |
| Numbers | Runtime class and value. On Scala.js `1` and `1.0` in a list are one value, which is sound there: no evaluation can tell them apart either. A top-level constant's ptype still differs. Ids are never compared across platforms or stored |
| Lists, maps, intervals | Element by element, with types. Map order counts, since results show it |
| IN lists | Unordered set of value ids, so `(1, 2)` and `(2, 1)` match. That is a new match: PR 4, not PR 2 |
| Arrays, functions, `Any`, unknown classes | No compile-time instance. `Const.value` and `InList.values` are `Any`, so they take one runtime function that falls back to reference equality, never to `String.valueOf` |
| `Materialized` | Equal by reference (`eq`). Today it prints `identityHashCode`, which isn't unique |
| Scalar subqueries | Already constants when bound; they compare by value |
| Null, type | A NULL keeps its ptype |

### What is left out of an id

- `ColRef.name` (the index and ptype stay), spans, caches.
- Physical flags: `IsNullExpr.deferred`, `InList.substringRegions`, `CaseWhen.maskNulls` and `selectConsts`, `AggCall.dictionaryFilter` and `routedFilter`.
- `PerDictEntry`, `PerSharedDictEntry` have their inner expression's id, as their `sig` now; `FusedDecimalMul` has the id of the two products it replaces. `BuildKeyMatch` and `SharedRef` equal only themselves and are never bound twice.
- Derived by hand in each class, with a test that changes each constructor field and expects a different id unless the field is in the exclusion list. A derivation macro would save about 23 short methods and hide the exclusions.

### Functions (`RowFn.of`)

- **Parameters are passed, not captured:** `RowFn.of(name, args, out, volatility, params)(prepare)(call)`. `prepare(params, argTypes)` builds what is needed once (a parsed format, a threshold, a translation map), and `call(state, row)` runs per row. Both must be literal lambdas that capture nothing. This is stricter than the proposal and removes "declared but not read, read but not declared" altogether. 14 of the 42 undeclared captures are only argument types, which `argTypes` covers, as the arguments are in the id.
- **The macro rejects** captured locals and parameters, `this`, references to objects or classes declared inside a method or class, and anything but a lambda literal. It adds the call site (file and offset) to the id, so two definitions that share a name never match. #2640's "the name identifies the function" is otherwise an unchecked assumption.
- **It can't see global state.** `volatility` is a required argument (`Pure`, `PerQuery`, `Volatile`), and a test evaluates every registered function twice on the same rows and fails when a `Pure` one differs.
- **Volatility is inherited:** a function that holds a bound lambda body is as volatile as the body. This fixes W6; a name list can't.
- **`RowFn.trusted(id, reason)`** is for functions with state that isn't data. A test holds the list. Expected entries: the five lambda and tuple sites below.
- **`RowFn.opaque`** equals only its own instance, and may be used only where the result isn't bound again. The proposal's version would break the binder.
- The fields of `RowFn` keep their positions, so GPU and other patterns keep compiling. `DateBucket` becomes a parameter that `WindowPartitions` reads, and `GpuExprs` reads `date_part`'s unit from the parameters instead of calling the function on a probe date.

### Lambda bodies and tuple IN

- A lambda is bound once its element type is known, which may be per row batch, so a bound body can't always be the key. The key is the lambda's structural key (not printed SQL), as `KeyedFn.textOf` does now: no spans, strings with lengths. The lambda's scope holds only its parameters, so equal text over equal argument types is equal, **unless the body has a subquery**.
- Subqueries, in a lambda or a tuple IN, resolve table names in the CTEs in scope. Equal text under two CTE scopes can read different rows. Today this can't merge them, since passes that work across scopes use `==` and closures are compared by reference. **Moving those passes to ids is what would make it wrong**, so the key also holds the identity of the CTE environment. By reading; not reproduced.

### Unbound expressions

- ORDER BY, GROUPING SETS, and `Planner.factorOr` run before binding and need a key of the compiler expression. It is the same structural key (`SourceKey`): all fields including argument names, without spans or parentheses, never generated SQL.
- It treats `x` and `t.x` as different, as the text does.

### Hashing and planning cost

- `id` is a lazy field with a hash computed from the children's hashes. Equality tests the reference, the hash, then the structure, so a hash collision can't merge expressions. `CommonSubexpressions.HashedKey` becomes unnecessary.
- The prototype, with no caching, took 0.46 µs per id and 0.26 µs per `sig` (560,228 of each, in the test run above; a rough probe, not a benchmark). `sig` is also rebuilt at every use. PR 2 measures with the plan-only profile, and PR 4 decides.
- `ValueCounts.estimates` lives in the catalog across queries. It caches only expressions with a `ValueId`, so that no id keeps a query's objects alive.

## Every undeclared capture (42 of 139 sites)

The 33 without a key, and the 9 beyond their key. None was found to merge different values today (by reading each). "Why it is safe" must become true by construction in PR 3.

| Why it is safe today | Sites | n | In PR 3 |
|---|---|---|---|
| Argument types only | `string_interpolation`, `string_concat`, `timestamp_diff`, `add_interval` (constant), `date_sub`, `date_add`, `epoch`, `dayname`, `monthname`, `isoyear`, `strftime`, `last_day`, `map` (its size), `printf` (types, and a template that is also an argument) | 14 | `argTypes` |
| Name and argument types | `year`/`month`/... (2 sites), `strptime` (name, zone of the format argument), `extract`, `cast_<type>` | 5 | params |
| The name alone | `struct` field, `range`, `rendezvous_sample`, `rendezvous_row_hash` | 4 | params |
| A function passed in by the registration of one name | `dbl`, `listFn`, `isnan`-like (2 sites), `regexFn` (without options, and with declared options) | 6 | inline helpers, so that the lambda is literal |
| A constant argument that `withConstants` adds | `round`-like (3 sites), `date_diff`, `translate`, `date_part` (other units) | 6 | params |
| A unit that `DateBucket` holds as the key | `date_part` (year), `date_trunc` | 2 | params |
| The lambda's text and argument types | `bindLambdaCall` (2), `zip_with` (2) | 4 | `trusted` |
| The subquery's text, in one binding scope | `tuple_in` / `tuple_not_in` | 1 | `trusted`, with the CTE environment |

- `withConstants` covers a top-level `RowFn` or one under casts, as the item says. No builder nests a capturing one elsewhere today. Nothing prevents it, so PR 3 deletes it.
- `printf` looked the most suspicious: it keeps the types from before its arguments are cast to text. Every type that is cast is then printed by `%s` from that text, so equal arguments give equal results.
- The 7 sites that declare everything, and the 90 that capture nothing, change form only. `random` and `uuid` are among the 90 and become `Volatile`.

## Every match site

**Binder: `ExprId`, scope-local**

| Site | Now | Move in PR 4 |
|---|---|---|
| `AggContext.addCall`, `Binder.matchKey`, `WindowCollector.ref` | `sig` | 4a |
| `AggContext.outputSchema` | uses `sig` as the column **name** | 4a: a positional hidden name, since equal display text would be two columns of one name |
| `PlannerAggregations`, target of a shared IN subquery in `baseKeys` | `==` | 4a |

**Optimizer and planner: `ValueId`**

| Site | Now | Move |
|---|---|---|
| `FactorOr` (`Normalize`), its BETWEEN test | `sig` | 4b; Lean `FaithfulOn` is about this one |
| `SharedScans` (`same`, `totaled`, `distinctBy`) | `sig` | 4b |
| `SemiAntiProbe` key lists | `sig` | 4b |
| `PushDownFilters.inferred` (`existing`, `added`) | `sig` | 4b |
| `PushDownFilters.shared` (common conjuncts, distinct disjuncts) | `==` | 4c; works across CTE readers |
| `PushDownFilters`, window `implied` (exact, distinct) | `==` | 4c |
| `PushDownFilters`, "every conjunct stayed" | `==` | keep: only avoids a copy, and a miss is harmless |
| `ReduceWindowKeys`, `WindowPartitions.covered` | `==` | 4c |
| `AggregateWindows.sameCond`, `GroupKeySemiJoins.reduced` | `==` | 4c |
| `SharedGroups.merge` | `==` with names blanked | 4c |
| `CommonSubexpressions`, `Parallelizer.decompose` | `==` | 4c; W5; widens matching, so behind a toggle |
| `ShareSubplans.key` and `looseKey`, and their users (`DuplicateSubqueries`, scalar prefetch, HAVING totals, `AggregateWindows`) | `==` plus the bits of top-level floats, not of those in lists. Scan row filters also compare with `==` | 4d |
| `ShareSubplans`, sort of inner-join inputs and conditions | `toString` | 4d: orders only; `==` follows, so a miss at worst |

**Executor: `ValueId`**

| Site | Now | Move |
|---|---|---|
| `RoutedAggFilters` (filters, arguments) | `sig` | 4b |
| `WindowOp.callGroups`, `topNOf`, `WindowSpill` partition keys | `==` | 4c |

**Estimates and bookkeeping: can't change rows directly**

| Site | Now | Move |
|---|---|---|
| `literalCounts` (`JoinCondition`, `Filter`, `RuntimeBinder`, `remapCounts`), `ValueCounts.estimates` | `sig` | 4b; `inferred` reads a count to pick constants, so it is not only an estimate |
| `SharedResults.passingRows` | `==` | 4c |
| `SharedResults.readerFilters`, `Lowering` implied filters | `==` within one plan | 4c |
| Plan text, `details`, errors, operator `sig` uses | `sig` | 5: `display` |

**Unbound: `SourceKey`**

| Site | Now | Move |
|---|---|---|
| `PlannerSortKeys` (ORDER BY to select item) | SQL text | 1b; W1, W3 |
| `expandGroupingSets` | SQL text | 1b; W2, W3 |
| `Planner.factorOr` and `exprKeys` | SQL text | 1b; W4 |
| `KeyedFn.textOf` (lambda, tuple IN) | structural text | 3 |
| `PlanMemo`, `scalarResults`, `correlatedSubqueries` | node identity and copies | keep: identity only misses |

## Rollout

| PR | Change | Gate |
|---|---|---|
| 1b (new) | `SourceKey` for the three text sites, and `==` in common subexpressions refusing nested constants. Fixes W1-W5 without waiting for ids | W1-W5 as tests against hand-written DuckDB SQL; golden plans identical |
| 2 | `ExprId`, `ValueId` beside `sig`; the field-change test for all 23 classes; a generator of near-miss pairs (one constant, type, unit, option, sign, or scale changed). Tests log where `sig`, `==`, and id disagree | Generated pairs with different values always have different ids; each disagreement explained; plan-only profile recorded |
| 3 | `RowFn.of`, volatility, `trusted` list; migrate 139 sites; delete `KeyedFn` and `withConstants`. Fixes W6 | A capturing lambda, and one reading a local object, fail to compile on JVM, JS, and Native; `trusted` list reviewed |
| 4a-4d | Switch sites in the order above, one pass per commit | Golden plans identical or explained; engineJS tests; engineGpu compiles. 4c is behind a toggle, as it finds new matches |
| 5 | `sig` becomes `display`; `AggCall` and `WindowCall`; Lean text | A test fails on `display` used outside printing; `FaithfulOn` cites the generated-pair test |

- Plan-only profile: at most 3% slower per query at any step, or the step waits for a cached id.
- A site that becomes stricter (fewer matches) needs no toggle: turning it off would bring wrong rows back.
- **JS and Native:** every PR runs the shared tests on engineJS; Native compiles the macro and runs the id tests.
- **Lean:** the model doesn't change. Its assumption moves from "equal text" to "equal `ValueId`" in `FactorOr/Rule.lean` and the README, with an executable check.

### Open PRs

- #2643, #2644, and #2645 merged while this was written; the census and W1-W6 were rechecked with all three in (2cbcfe8e0).
- #2624, #2627: no added line touches `sig`, `RowFn`, `KeyedFn`, or plan keys. #2642 adds a `VExpr` class in a test (`HookKey`), which needs an id if it merges before PR 2, and no matching.
- Optimizer work doesn't pause. Until PR 3, a new `RowFn` uses `KeyedFn`. Until PR 4 lands, a new pass uses `sig`, with a test that compares two expressions differing only in a constant.

## Alternatives and Why Not?

- **`==` everywhere:** merges `0.0` and `-0.0`, and `[1]` and `[1.0]` (W5); tells equal functions of two bindings apart.
- **Quote `sig` better:** each new field and function must remember to print itself. #2640, PR 1, and W1-W4 are the same mistake in three printers.
- **The bound lambda as its key:** it doesn't exist at plan time for lists of unknown element type.
- **Serialize captures at run time:** compiler-generated field names, and unavailable on JS.
- **An allowlist of pure calls in the macro:** would catch global state, but rejects most of the 90 sound sites.

## Open questions for the user

- **PR 1b:** may a session fix W1-W5 now, before the ids?
- **W6:** wait for PR 3, or have a small fix that treats lambdas over `random` and `uuid` as volatile?
- **`0.0` and `-0.0`:** keep them different, as designed here? DuckDB showed both as `0.0` in one SELECT and apart across a join, so it is no reference.
- **`0.46 µs`, 3%:** is that budget right?
- **PR 4c:** should it ship the wider matching (on by default after an A/B), or keep exactly today's matches?

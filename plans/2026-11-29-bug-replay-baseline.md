# Bug replay set and baseline

How well do today's gates find wrong results? This is the baseline for the query-correctness goal (M0): known wrong-result bugs and hand-written mutants, put back one at a time with `replay/run.py`. [`replay/README.md`](../replay/README.md) explains how to run it.

## Result

- **Of 23 bugs, 15 are found only by the tests their own fix added**, and #2377 also only by a docs-freshness check. The other 7 are found only by tests added after the fix, mostly for sibling bugs. No bug is found by a test that existed when it was fixed. That is expected, since a test that could see it would have failed before, so read those 7 as "a later test would see it coming back".
- #2649 and #2650, fixed while this ran, were replayed on db501fa1b: #2649 is found only by its own tests. #2650 is found by its own tests and by three `EngineSqlArgumentsTest` tests (#2661) that check the `Binder` line the patch has to restore, not the wrong rows; on 84fb16bd4, before #2661, it was found by its own tests only.
- **Mutants: 27 of 35 fail some test, 8 survive.** Three survivors are equivalent, so the score is 27 of 32 (84%). Four of the 27 are killed only by plan text or signature unit tests, and a fifth (`side-05`) by a plan assertion before its row comparison ran. Without those five it is 22 of 32 (69%).
- Found on the way: a wrong result still on main (`UBIGINT` Parquet columns).

## Method

- Base: f2449fe33 for the 23 bugs and 35 mutants of the main tables. It predates `VerificationModesTest` (#2657), so those numbers don't include it.
- Main fixed #2649 and #2650 during the run and changed the code under three patches: `2339-or-factoring-names` (#2662, the factor key is structural now), `2650` (#2661, #2663) and `null-07` (#2649, which moved the NULL check into `DependentGroupKeys.uniqueOn`). These were rewritten, and they and `2649` were replayed on db501fa1b. The committed versions of these four and of the open test apply to current main but not to f2449fe33. The main tables give f2449fe33 results of the earlier versions; the two bases are never added up.
- On db501fa1b six `EngineFunctionArgumentsTest` tests fail without a patch (fixed by #2673), and were ignored.
- Gates: `langJVM`, `engineJVM`, and `runnerJVM` with `testOnly *`, 4 CPUs, machine shared with other work. A patch of `wvlet-engine` skips `lang`. JS and Native were not run. Mutants stop at the first gate that detects them.
- A bug counts as **detected** only by a test its own fix didn't add. Excluded: the fix's test classes and names, and the goldens it regenerated. Spec files it added are removed, and the failing classes are run again without them: suites that read all of `spec/basic` (`EngineOptimizerToggleTest` has 177 tests) otherwise fail on the bug's own spec. A control run without the bug drops tests that fail because the spec is gone.
- A test that fails on the unpatched base is ignored. Failures of a class with three or fewer count only if they fail again when the class runs alone; larger sets are not rerun. A patch that doesn't apply or build, or a class that gave no result, is reported as such and never as a detection or a pass.
- sbt stops a class at a test that errors, so its later tests don't run. The runner used for most results didn't notice: in 11 patches some tests of such a class never ran. The four bugs among them, whose verdict or detector list could change (#2339 correlated NULL check, #2371, #2631 printing, #2649) were replayed with a runner that runs those tests one by one; no verdict and no detector changed. The other seven are mutants that were killed anyway, so their list of detectors may be incomplete.
- Every bug patch fails its own tests, so each one restores some wrong behavior of its PR. #2183, #2631 (printing), #2643, and #2645 were first written too broadly: tests that had passed while the bug was on main failed, such as `stdlib_string.wv` for #2643. They were rewritten and replayed; #2645 switches off the decisions its fix added, because the exact reverse no longer builds. #2650's db501fa1b version had the same problem: since #2661 the engine rejects a named argument, so the patch also restores the `Binder` line of #2650's time. This is a check to repeat for every new patch: if an unchanged test from before the fix fails, look at the patch first.

## Bugs

| Bug | Found by tests added later (else: own tests only) |
|---|---|
| #2183 SELECT folding (a subset of its mis-folds) | `UnknownColumnOperatorsTest` (#2520), `WindowFoldingTest` (#2645) |
| #2314 NOT IN over an empty set |  |
| #2318 IN list signature | `ExpressionIdentityTest` (#2647) |
| #2321 shared CTE filters | `FactorOrConformanceTest`, `InListTest` (#2318, #2397) |
| #2335 literals print alike | `EngineExpressionIdentityTest`, `ExpressionIdentityTest` (#2640, #2647) |
| #2339 OR factoring names |  |
| #2339 correlated NULL check |  |
| #2371 outer join over an aggregation | `UnionAllPipelinesTest` (#2400), a plan assertion |
| #2375 `regexp_extract` NULL |  |
| #2377 `to_int` rounds | only `StdLibDocFreshnessTest`, which fails on any stdlib edit: not counted |
| #2408 nanos row groups |  |
| #2466 volatile sharing |  |
| #2621 sample rows differ by reader (approximation) |  |
| #2628 Trino samples |  |
| #2629 trailing tokens |  |
| #2630 UUID scans |  |
| #2631 set operations, parsing |  |
| #2631 set operations, printing | `HiveSqlGeneratorTest` (#2638), printed SQL only |
| #2636 narrow integer casts |  |
| #2640 expression identity | `EngineFunctionArgumentsTest`, `RegexOptionsTest` (#2643) |
| #2643 regexp options |  |
| #2645 window folding |  |
| #2647 nested constants |  |
| #2649 nullable unique keys (db501fa1b) |  |
| #2650 named arguments (db501fa1b) | `EngineSqlArgumentsTest` (#2661), which tests the restored `Binder` line: an artifact of the patch |

The dates come from the first commit that contains each test's name. For #2318, #2321, #2335, #2371, and #2640 the detecting test class is absent from the fix's parent commit. `spec/basic`, TPC-H, TPC-DS and toggle tests detected none of these bugs once each bug's own specs and goldens were set aside.

## Open bugs

Not patches: a reproduction under `replay/open/` or in an item.

- New: `UBIGINT` Parquet columns are read as signed (item "UBIGINT Parquet columns are read as signed"). `k < 5` returns 4101 rows where DuckDB returns 5. `open/ReplayUnsignedParquetTest` reproduces it on db501fa1b. Not documented as a known gap. It was found while probing the surviving mutant below.

## Mutants

Detected: key 8 of 10, NULL guards 8 of 9, join side 3 of 5, residual 4 of 5, pruning 4 of 6. The eight survivors were probed with a query each, run on the base and on the mutant:

| Survivor | Verdict | Evidence |
|---|---|---|
| `key-06` `IS DISTINCT FROM` without its negation | gap | `count(*) filter (where a is distinct from b)` and its `is not distinct` twin share one value (3 and 1 become 3 and 3) |
| `key-09` `sum(distinct)` merged in shared groups | gap | IN-subquery ranking by `sum(distinct ...)` returns other regions when groups overlap |
| `null-02` strict on an empty IN list | gap | a left join filtered by `not (x in (empty subquery))` returns 4 rows instead of 25 |
| `prune-04` pruning on UINT64 | gap, tied to an open bug | rows change: `k < 5` gives 5 instead of 4101, but the unmutated 4101 is the `UBIGINT` bug and 5 is right. No test fails either way |
| `side-03` full join treated as a semi join | gap | a full join over a duplicated input returns 125 rows instead of 500 |
| `residual-02` unmatched-only flag | equivalent | its only caller, `markUnmatchedLeftProbes`, already requires an empty residual |
| `side-04` dependent keys of a padded input | equivalent | a padded row has every column NULL, so its key still determines the rest; a probe showed no change |
| `prune-06` volatile conjunct dedup | equivalent | `==` tells `random()` calls apart: each call in the text binds its own row function, compared by reference. The passes that copy a conjunct (`inferred`, `shared`, and a filter's own conjuncts moving down) skip non-deterministic ones, so one volatile conjunct can't reach `filter` twice. Rerun on 3a2aeb557: not detected; `random() < 0.5` twice, over nested selects, a CTE, and a join, keeps ¼ of `lineitem` on the base and on the mutant |

Killed only by plan text or signature tests, on every gate: `key-04`, `key-05` (`ExpressionIdentityTest`), `key-07`, `key-08` (golden plans and a signature test). `side-05` fails `EngineRuntimePlanTest` at a plan assertion; its DuckDB row comparison comes after and wasn't reached. The other kills come from runs that stopped at the first detecting gate, so their full list of detectors is unknown.

### Rerun on all gates (2026-12-15)

The seven mutants whose detector lists could be incomplete (`null-04` to `null-07`, `prune-02`, `residual-01`, `residual-04`) were rerun on every gate, without `--first`, with the current runner. The base was 3a2aeb557, on spark1 (aarch64). `null-04` to `null-07` were rewritten for current code: the same change, with moved context. All seven are still detected, and each by tests that compare rows, so none changes class:

| Mutant | Engine, runner | Detecting classes, most first |
|---|---|---|
| `null-04` | 21, 0 | `BooleanNumberTest`, `EngineDecorrelateTest`, `NotInConformanceTest`, `MetamorphicOracleTest` |
| `null-05` | 22, 0 | as `null-04`, and `GeneratedQueryTest` |
| `null-06` | 22, 0 | `BooleanNumberTest`, `SubstringInListTest`, `FactorOrConformanceTest`, `NotInConformanceTest`, `GeneratedQueryTest`, and five more |
| `null-07` | 3, 3 | `EngineNullableKeysTest`, `EngineOuterCountsTest`, `LogWarehouseTest`, `LogSchemaWarehouseTest`, `PlanExecutorWvletWarehouseTest` |
| `prune-02` | 360, 11 | `LocalClusterConformanceTest`, `EngineTPCDSTest`, `EngineOptimizerToggleTest`, `HttpClusterTest`, and more |
| `residual-01` | 66, 2 | `BooleanNumberTest`, `SemiReduceConformanceTest`, `SelfJoinAggregateConformanceTest`, and more |
| `residual-04` | 101, 10 | `EngineOptimizerToggleTest`, `VerificationModesTest`, `SemiAntiProbeConformanceTest`, `LocalClusterConformanceTest`, and more |

The numbers count tests, from main as of 2026-12-14. Many of these tests were added after the first run, so the lists are longer than they would have been on f2449fe33.

## Limitations

- The set is 18 evidence PRs plus #2643, #2645, #2647, #2649, and #2650. `2621` is an approximation (time-seeded draws instead of the original code path). Where #2339 and #2631 fixed two things, each is its own patch.
- The mutants were written by someone who knew the tests, mostly on the engine's optimizer and runtime. The SQL generator and typer have none. Read the score as a floor for these classes, not as a number for the whole compiler.
- "Own tests" is decided by the catalog of test names and files of each fix. A fix that only changed an existing test's data (as #2621, #2629, #2643, and #2645 did) can't be told apart automatically; their detections were checked by hand.
- Two tests failed once and passed again: `ThreadPoolRunnerLoadTest` (in a discarded run, under load) and one in `ParquetFolderTest`. They were not counted.
- JS and Native could detect more. Results are one run per patch.
- The patches reconstruct the bugs on current code and can be narrower or broader than the originals. Five (#2183, #2631 printing, #2643, #2645, #2650) were corrected after tests that predate the fix failed; the others had no such failure.
- Patches rot. The runner says `doesn't apply`, never "detected", when one stops.

## Proposed changes to the Definition of done (not applied)

1. **Replay.** Define "generic checks": a test the fix didn't add, not a sibling's regression test, not a regenerated golden or snapshot, and not `StdLibDocFreshnessTest`. By that definition **0 of 25** bugs are found today by a check written before the bug was known. Keep the milestones' per-bug acceptance, and count per milestone instead of setting one target for the whole set.
2. **Mutation score.** Keep 90%, but count a kill only when rows or a model disagree. That baseline is 69% (22 of 32, `side-05` unresolved), not 84%.
3. **Survivors.** Add tests for the proven gaps (`key-06`, `key-09`, `null-02`, `side-03`; `prune-04` with the `UBIGINT` fix) before the score is used as a gate.
4. **Cost.** The flake criterion ("no flaky failures in 100 main runs") needs a list: `ThreadPoolRunnerLoadTest` failed here under load.
5. **Verified share.** Not measured here.

# Differential conformance of the engine on generated queries

## Goals

- Find wrong rows nobody wrote a test for. The [replay baseline](2026-11-29-bug-replay-baseline.md) found that no check written before a bug was known catches it (0 of 25).
- Generate queries over tables of edge values, run them on wvlet-engine and on DuckDB, and compare rows. The expected rows never pass through the parser, binder, or SQL generator under test.
- A failure is a report an agent can act on: reduced query and data, seed, both results, one replay command.

## Background

- `EngineConformance` generates DuckDB's SQL from the plan the engine runs, so a misparsed query gives the same wrong rows on both sides (#2629, #2631). It compares exact numbers as doubles within 1e-9, and `compare` returns a DuckDB rejection as matched (`assertMatches` refuses it).
- uni 2026.3.19 has `Gen.recursive`, `Shrink.tree`, and `ResultCompare`. `ResultCompare` treats `1` and `1.0`, and `0.0` and `-0.0`, as equal, so values must be tagged by class first.
- Oracle: duckdb_jdbc 2.0.1.0, which the engine's JVM tests already load. CI runs them in the "Scala 3" job, which took 10m19s on main today.
- A throwaway probe on 2f210d8a (924 queries on a 6-row Parquet table of edge values, hand-written flow and SQL) settled feasibility. Compiling and running on the engine took about 2 to 2.5 ms per query on a Mac, JIT warm-up included; DuckDB 0.5 ms. These are local times, not CI's.
- The probe found differences within minutes. Each still needs its SQL rule checked and a reduced repro before it is called a bug:
  - Floating point: `-0.0 = 0.0` is false, also in group-by, joins, and rank. `min` over NaN, -Infinity, and 0.0 returns NaN.
  - Division: `x / 0` is NULL where DuckDB 2.0.1 returns Infinity or NaN. `x % 0` is NULL where DuckDB fails on integers and decimals. [DuckDB's docs](https://duckdb.org/docs/2.0/sql/functions/numeric.html) say the error is new in 2.0 (`error_on_division_by_zero = false` restores NULL), so this one is a choice of rule rather than a plain bug. They don't state whether 0.0 equals -0.0.
  - Overflow and range: INT32 arithmetic widens to 64 bits; decimals past 38 digits are returned; `cast(... as decimal(10,2))` keeps values that don't fit; `sum(bigint)` fails past 64 bits where DuckDB widens.
  - Types: `sum(date)` and `avg(timestamp)` return numbers. DuckDB rejects the first and returns a timestamp for the second.

## Design

Lane: Standard — a new gate in CI, several PRs, and rules for what counts as a difference.

**What a run looks like**

- PRs run `GeneratedQueryTest` in `engineJVM` with fixed seeds. Locally, `WVLET_DIFF_CASES=100000` runs longer with a fresh seed, which is printed first.
- A failure prints the reduced flow, SQL, data, both results, the seed, and `WVLET_DIFF_SEED=<n> ./sbt "engineJVM/testOnly *GeneratedQueryTest"`. The same report goes to `target/generated-queries/`.

**Independence**

- A small typed AST in test code, with no Wvlet plan or expression class in it. Three printers that share no code: fully parenthesized DuckDB SQL for the oracle, SQL with only the parentheses precedence requires, and Wvlet flow.
- The oracle SQL writes out what DuckDB could choose a default for: every NULLS FIRST/LAST, window frame, and literal type. Literals other than integers are cast from strings.

| Path | Compared with the oracle | Checks |
|---|---|---|
| Flow → Wvlet compiler → engine | rows | WvletParser, typer, binder, optimizer, execution |
| SQL → SqlParser → engine | rows | SqlParser, and the same layers below it |
| Flow → GenSQL → DuckDB | rows | WvletParser, typer, SqlGenerator. Not the engine |
| Damaged SQL on both | both reject, or same rows | Text the parser drops. Wvlet rejecting what DuckDB accepts is counted and reported, but doesn't fail: the parsers' syntax differs |

- Not independent: all of them share the AST's meaning of a query and the reader of results. DuckDB also writes the Parquet files, so a writer or reader bug on both sides would hide; the inline tables, printed by us, cover part of that.
- DuckDB is not assumed right. On a difference the oracle query runs again with DuckDB's optimizer off; if DuckDB disagrees with itself, the report says so. Every reported bug names the SQL rule or documentation it breaks.

**Data**

- Per type (boolean, int, bigint, double, decimal(18,4), decimal(38,10), varchar, date, timestamp): NULL, duplicates, both extremes, zero, neighbors of powers of two and of the 2^53 limit. NaN, infinities, and -0.0 for doubles; empty, blank, accented, and 4-byte strings; 0001-01-01, the days around 1970, leap days, and 9999-12-31.
- Tables of 0, 1, and about 20 rows, with few distinct key values so that joins and groups match. Each runs inline and from Parquet. Later PRs add several row groups, folders, and columns only Parquet has (UBIGINT, nanosecond timestamps, UUID).

**Queries**

- Filters, projections, all join kinds, group-by with FILTER and DISTINCT, HAVING, set-operation chains, IN/NOT IN/EXISTS/scalar subqueries, windows, ORDER BY with LIMIT.
- Near-miss pairs: an expression next to a copy with one thing changed (a constant, its type, cast against try_cast, NULLS FIRST, a frame, a regex flag), in places where the engine may share them.
- LIMIT only under an ORDER BY of every output column. No volatile functions, sampling, or order-dependent aggregates. `sum` and `avg` of doubles get only finite values that add exactly, because their order isn't defined.
- Expressions that can fail appear only alone, in one select item without a filter or join, because engines may evaluate a filter before or after the failing row. The one exception is a cast next to its `try_cast` twin, in one select list without filter or join: when the cast fails, both engines must fail; when no value makes it fail, rows compare. Elsewhere generated expressions can't fail.

**Comparison**

- Column count, column type class, then rows. Classes must match: integer (any width), decimal, double, string, boolean, date, timestamp. A hugeint also equals a decimal of the same value, as decided in #2669, because the engine has no hugeint. Integers and decimals are exact. Doubles are exact too, with the sign of zero, except for results of named functions (`avg`, division, and others as needed), which may differ by 1e-9 relative. There is no absolute tolerance. The type class also covers all-NULL columns, which values can't.
- Rows are a bag; under ORDER BY in key order, with ties as a bag. This uses `ResultCompare` with tagged values.

**Outcomes, all counted apart**

- Compared with rows; compared but empty; both reject; unsupported; timed out (10 s, then cancelled); one side fails; rows differ. The last two fail the test. A timed-out query runs once more, alone, and fails the test only if it times out again; it is never a match.
- *Unsupported* means a feature on a short list, with a reason and its status: `NOT_IMPLEMENTED`, or the exact `INVALID_ARGUMENT` message where the engine uses that. Any other engine or compile error where DuckDB returns rows is a failure.
- Floors on non-empty comparisons per feature and path, which only go up. No seed is skipped, and no difference is masked after the fact.

**Known differences**

- A known difference is (1) a reason and a link to its item or documentation, (2) a fixed query with both results, checked on every run to still differ in that way, and (3) a narrow rule in the generator that avoids it. When the engine is fixed, (2) fails and the entry and rule must go.
- Avoiding at generation, rather than accepting mismatches, means a listed difference can't hide another. Each entry is added only with your approval, so the suite lands with the entries you approve from the probe's list and those PR 1 adds.
- Intended differences and open bugs are two lists. An open bug is not recorded as intended.

**Cost**

- A case is one generated query on every path and both storages: four engine runs and two or three on DuckDB, so roughly 12 ms on a Mac by the probe's numbers. PR 1 measures it in CI before the count is fixed; about 1,500 cases in 60 s is the first guess. 3 minutes is the limit for everything in this plan. No new CI job.
- Fixed case counts per feature, not a time budget, so a slow runner changes the time and not the coverage.
- DuckDB runs with one thread, both engines in UTC. Flake check: 20 local runs in fresh JVMs before merge, with identical reports.

**Showing that it can fail**

- In CI: faults seeded in the test's own printers (a dropped filter, a join kind, NULLS FIRST, a missing DISTINCT, a wrong literal type) must each be reported, with the expected outcome.
- By hand: all 25 bug patches and 35 mutants in `replay/`, running only this suite, with the case budget CI uses. The plan file gets the full table, including those not found and why. `replay/run.py` gets a filter by test class, with its baseline kept per filter, and reads the suite's report. A bug counts as found only by *rows differ* or *one side fails*: a floor, a known-difference check, or a time-out never counts. No generator rule may be written from a patch's own test query.
- Targets: #2629 (damaged SQL), #2631 (set-operation chains), #2640 (near-miss pairs).

**PRs, each merged only when you approve it**

1. AST, three printers, edge data inline and in Parquet, comparison, outcomes, reducer, seeded faults. Queries: filter, project, aggregate, join, ORDER BY.
2. Set operations, subqueries, windows, near-miss pairs, damaged SQL. The filter of `replay/run.py`. Replay of all patches and mutants, with the results.
3. Parquet layouts and Parquet-only types; the suite under the verification modes (local only). Replay of #2371, #2408, #2630, #2636.
4. `EngineConformance` on the same comparison. Measured first: how many existing queries an exact comparison flags, by cause. You decide on those before anything changes.

**Wrong results it finds**: reproduced, checked against the SQL rule, one item each, reported. No engine fix in these PRs, and none started without asking.

**Rechecked claims of the launch item**: `EngineConformance` still returns "matched" for rejected queries, with a message. `RunnerSpecWvletEngine` still lists 15 skips, `map.wv` and `string-concat.wv` among them. Those two and the coverage totals are a separate small PR after this one; they need no generator.

**Not in this work, proposed as items**: TLP/NoREC, rule ablation, SQL Logic Test import, other dialects, nested types, and JS/Native.

**Decided by the user (2026-11-29)**

- Four PRs in this order, each merged only after asking.
- Wrong results still on main land as listed open bugs, with each list approved in its PR.
- Doubles compare exactly, with named exceptions.
- Damaged SQL that only Wvlet rejects is reported, and doesn't fail.
- Fresh damaged SQL that only Wvlet accepts is reported, and fails only on different rows or types, crashes, time-outs, or words added at the end. The fixed seeds stay strict.
- Heavy runs stay out of the regular PR checks (after #2704 measured 189 s in CI): PRs run a quick subset, and a separate workflow runs everything. This replaces the 3-minute budget and "No new CI job" under Cost.

## Alternatives and Why Not?

- **Generate Wvlet plans and print both queries with GenSQL.** Less code, but it shares the binder and generator with the engine, which is what hid #2629 and #2631.
- **One SQL printer for both engines.** Cannot test precedence (#2631), and leaves flow untested.
- **Mask known mismatches when comparing.** Cheaper, but one mask over division would also hide a wrong join beside it.
- **uni's `fuzzGen` loop.** It stops at the first failure and doesn't count outcomes. The suite uses uni's `Gen`, `Shrink.tree`, `Reduce`, and `ResultCompare` with its own loop.
- **DuckDB SQL from a library such as SQLsmith.** Generates valid SQL, not Wvlet flow, and doesn't control edge values or reduce across both languages.

## Results of PR 1

- 1,500 seeds, about 30 s on a Mac with other work running, JIT warm-up included. Each route and storage returns rows in at least 900 of them; about 25-30% of the results are empty, 3-4% hold only NULLs, and 4% fail on both sides.
- After the review made the suite stricter (below), 20,000 fresh cases (seed 933959558021708) gave no unexplained difference after the rules of `KnownDifferences`. That says little about shapes PR 1 doesn't generate.
- 8 runs in fresh JVMs gave identical reports, apart from times (the flake check plans 20).
- 18 differences on main, with 27 fixed queries and one item each, are in `KnownDifferences`. Wrong rows among them: HAVING without GROUP BY in SQL, -0.0 against 0.0, MIN and MAX with NaN, NaN in lists, COUNT DISTINCT of NaN, AVG of timestamps, and casts to narrow decimals.
- One bug of DuckDB 2.0.1: `right join ... limit 4` returns 5 rows with its optimizer on. The engine was right. Such queries are counted as "DuckDB disagrees with itself", and the fixed seeds must have none.
- A review found ways the suite could have claimed evidence it didn't have: a second, different Wvlet run counted as DuckDB's disagreement, any rejected query counted as "both fail" when DuckDB failed, untyped columns matched every type, and the feature floor was derived from what was generated. All are closed, with floors per feature in `FeatureFloors`.

## Results of PR 2

Replay of the suite alone, untuned, on fcae44539 (the code before the review fixes and the rebase), 3,700 fixed seeds. Found means that rows differ, or that one side fails. Every missed patch had zero such cases, so the base was clean. "Another check of the class" failed in the missed runs: one known-difference entry recorded a wrong text at that commit.

- **Bugs: 5 of 25 found**, with the three targets: #2629 (by damaged SQL), #2631 (parsing half; the printing half is missed), and #2640. **Mutants: 15 of 35** (equivalent survivors included in the 35).
- #2640 is found only through window NULLS FIRST: it has the same 122 cases and first seed as the mutant `key-03`. The mutants of its other parts, `key-01` (function closure keys), `key-04` (IGNORE NULLS), and `key-05` (try_cast), are missed. Read the target as met in part.
- With the 300 seeds that PRs run, 4 of 25 bugs and 9 of 35 mutants would be found (by the first failing seed; #2629's damaged texts fail at about 20% of seeds). The rest wait for the nightly run.
- Where a reason is given below, it is from what the generator can't produce; "likely" and "not established" were not investigated.
- A seeded fault changes the query, a mutant changes the engine: all 22 faults are noticed, but only these mutants.

| Patch | Result | Evidence, or why it is missed | In the PR run |
|---|---|---|---|
| 2183-select-folding | missed | not established | |
| 2314-not-in-empty | found | rows differ 12, damaged: other rows 1 | yes |
| 2318-in-list-sig | missed | not established; likely needs IN lists that share one printed form | |
| 2321-shared-cte-filters | missed | no CTEs are generated | |
| 2335-literals-print-alike | missed | not established; likely needs constants that print alike | |
| 2339-correlated-null-check | missed | not established | |
| 2339-or-factoring-names | missed | not established; likely needs OR branches that share a conjunct | |
| 2371-outer-join-over-aggregation | found | rows differ 4, one side fails 17 | no |
| 2375-regexp-extract-null | missed | not established | |
| 2377-to-int-rounds | missed | `to_int` is not generated | |
| 2408-nanos-row-groups | missed | needs Parquet layouts (PR 3) | |
| 2466-volatile-sharing | missed | volatile functions are excluded | |
| 2621-sample-rows-differ-by-reader | missed | sampling is excluded | |
| 2628-trino-samples | missed | Trino | |
| 2629-trailing-tokens | found | damaged: only DuckDB rejects 785 | yes |
| 2630-uuid-scans | missed | needs UUID columns (PR 3) | |
| 2631-set-operation-parsing | found | rows differ 206, damaged: other rows 9 | yes |
| 2631-set-operation-printing | missed | not established | |
| 2636-narrow-integer-casts | missed | no narrow integer casts (PR 3 replays it) | |
| 2640-expression-identity | found | rows differ 122 | yes |
| 2643-regexp-options-ignored | missed | regex options are not generated | |
| 2645-window-folding | missed | not established | |
| 2647-nested-constants | missed | no nested constants | |
| 2649-nullable-unique-keys | missed | no declared unique keys | |
| 2650-named-arguments | missed | named arguments are not generated | |
| key-01-rowfn-closure-key | missed |  | |
| key-02-window-frame | found | rows differ 12 | no |
| key-03-window-nulls-first | found | rows differ 122 | yes |
| key-04-window-ignore-nulls | missed |  | |
| key-05-try-cast | missed |  | |
| key-06-distinct-from-negate | missed |  | |
| key-07-like-negate | missed |  | |
| key-08-in-list-negate | missed |  | |
| key-09-shared-groups-distinct | missed |  | |
| key-10-const-type | missed |  | |
| null-01-rejects-null-or | found | rows differ 26 | no |
| null-02-strict-empty-in-list | missed |  | |
| null-03-not-in-null-target | found | rows differ 8 | no |
| null-04-not-in-correlated-null-target | found | rows differ 12 | no |
| null-05-not-in-correlated-null-value | found | rows differ 40, damaged: other rows 1 | yes |
| null-06-in-list-null-value | found | rows differ 38 | yes |
| null-07-outer-counts-nullable-key | missed |  | |
| null-08-deferred-null-check | found | rows differ 60, damaged: other rows 1 | yes |
| null-09-self-join-null-value | missed |  | |
| prune-01-le-bound | found | rows differ 21, damaged: other rows 1 | yes |
| prune-02-ge-bound | found | rows differ 36 | no |
| prune-03-negative-zero | missed |  | |
| prune-04-unsigned-long | missed |  | |
| prune-05-key-filter-range | missed |  | |
| prune-06-volatile-conjunct-dedup | missed |  | |
| residual-01-exists-without-residual | found | rows differ 28 | no |
| residual-02-unmatched-only | missed |  | |
| residual-03-outer-to-inner-tree | found | rows differ 160, damaged: other rows 1 | yes |
| residual-04-exists-correlation | found | rows differ 40, damaged: other rows 1 | yes |
| residual-05-factor-or-rest | missed |  | |
| side-01-full-join-pushdown | found | rows differ 108, damaged: other rows 4 | yes |
| side-02-right-join-preserved-input | found | rows differ 96, damaged: other rows 1 | yes |
| side-03-full-join-as-semi | missed |  | |
| side-04-dependent-keys-padded-input | missed |  | |
| side-05-asof-right-filter | missed |  | |

Fresh damaged SQL: 10,000 fresh seeds gave 25 damaged texts that Wvlet accepts and DuckDB rejects, in shapes not listed (`join` without ON, an empty `group by`, `select` as an operand). 10,000 fresh generated queries gave no unexplained difference.

## Amendment: close the gaps of the replay

Lane: Standard — direction chosen by the user after PR 2 ("Close the gaps"). Merge is asked.

**Why the shapes in scope were missed** (from the code and the patches, read after the untuned replay)

- The engine matches expressions by `sig` in few places: aggregate calls, group keys and the items that read them, window calls, the branches of an OR, conditions of scans and CTEs read twice, and their estimates. Common subexpressions compare with `==`. PR 2 put near misses mostly in select lists, where no signature is read.
- `key-01`, `key-05` to `key-10`, #2318, #2335, and the cast and closure parts of #2640: no two aggregates, keys, or OR branches of one query differ in one thing only. `key-04`: no IGNORE NULLS. `key-06`: no IS DISTINCT FROM. `key-09`: no aggregation read both in FROM and in an IN subquery.
- `key-05` shows only when the cast fails, and only where calls are matched, so a select list can't show it.
- #2318, #2321, #2335: lists differing only in NULL or in where one text ends, and text that reads like another constant, aren't generated.
- #2321: no CTE. #2339 (OR): no near miss between columns of one name in two relations, in an OR beside a subquery. `residual-05`: no OR whose branches share a conjunct.
- #2631 (printing): the flow printer puts every operand in braces, and braces are printed as parentheses.

**Design**

- A second family of queries (`SharingGenerator`) with its own seeds. Seeds 0 to 3,699 keep their queries, so the untuned score can be repeated, and their floors stay.
- It puts an expression and near misses of it into each place where something may be merged: aggregates and FILTER, group keys, windows, OR branches (also in ON and beside a subquery), readers of one CTE, subqueries over one table, one aggregation in FROM and in IN.
- A near miss changes one thing at any depth: a constant, its type, NULL against the text `null`, an item of a list, the column's relation, a negation, DISTINCT, a filter, a function's option or unit.
- New nodes: CTEs (the oracle writes the body at every reader), FILTER, IS [NOT] DISTINCT FROM, IGNORE NULLS, LIKE ESCAPE, set operations written as one flow pipeline. Each has three printers and a seeded fault.
- A cast that may fail may also be the argument of `min` or `max` beside its `try_cast`, without keys, filter, or join: every row is read there, as in the select list.
- The score is reported apart: the shapes were chosen after reading the misses and adjusted while watching single patches, so it doesn't estimate what the suite finds in unknown bugs.

**Not covered**: what the plan excludes (volatile functions, Parquet layouts, declared keys, nested types, Trino), `x = null` of flow in a correlated filter (#2339), named arguments (#2650).

## Results of closing the gaps

Replay on d4f5862c4 of the suite alone, 5,700 fixed seeds, every patch. **Tuned**: the shapes were chosen after reading the misses, and shapes and weights were adjusted while watching single patches (key-05, key-09, null-09, #2318, #2339, and others). The score says that these patches would be noticed if they came back. It doesn't estimate what the suite finds in unknown bugs; the untuned score (5 of 25 bugs, 15 of 35 mutants) is the only such number.

| | Untuned (PR 2) | Tuned | Tuned, with the seeds PRs run |
|---|---|---|---|
| Bugs | 5 of 25 | 11 of 25 | 6 of 25 |
| Mutants | 15 of 35 | 25 of 35 | 10 of 35 |

- The seeds of PR 2 find the same 5 and 15 as before; everything else is found by `SharingGenerator` alone. The PR columns are from the first failing seed (300 and 40 seeds), and count #2629 by its damaged texts. Later commits of the PR change no fixed query.
- **#2321 is found only in part.** Its two halves were replayed apart: the IN-list half gives 58 failing cases, the CTE half (conditions of readers matched by signature) none. The shape of a CTE read twice exists, but doesn't reach that match. The patch's own comment names subquery rows held by a tuple IN, which the generator doesn't produce.
- **Thin**: key-05 and key-09 are found by one seed each, key-04 by four, null-09 and #2339 (OR) by two. A change of the generator can lose them; the floors count features, not these.
- #2640 is now found through all its parts (closure keys, window NULLS FIRST, IGNORE NULLS, casts): key-01, key-03, key-04, key-05.
- Eight patches had stopped applying after #2679: only their context was refreshed, the changed lines are the same.
- Cost in CI: the class of the PR run took 21.7 s on da633439f (one run; 26.8 and 25.1 s on earlier commits with more work, 15.3 s on main). The full run took 4.7 minutes for the fixed seeds and 15 for 20,000 fresh ones.
- A first full run in CI ran out of heap: the suite's compiler kept every query. It died while reducing a failing case, which its log doesn't name. The same 20,000 seeds give no failure with a 16 GB heap, so that case was probably the error itself. The compiler is now renewed.
- Differences found: IGNORE NULLS inside a call's parentheses is dropped (wrong rows), lpad and rpad count UTF-16 units. From damaged SQL: NULL IN (), SELECT (*), and a reduced repro of a correlated scalar subquery of several rows. One item each, none fixed.

| Patch | Untuned | Tuned | Failing seeds (PR 2's / new) | In the PR run |
|---|---|---|---|---|
| 2183-select-folding | not found | not found |  |  |
| 2314-not-in-empty | found | found | 3 / 2 | yes |
| 2318-in-list-sig | not found | found | 0 / 5 |  |
| 2321-shared-cte-filters | not found | found (IN-list half only) | 0 / 17 | yes |
| 2335-literals-print-alike | not found | found | 0 / 5 |  |
| 2339-correlated-null-check | not found | not found |  |  |
| 2339-or-factoring-names | not found | found | 0 / 2 |  |
| 2371-outer-join-over-aggregation | found | found | 6 / 0 |  |
| 2375-regexp-extract-null | not found | not found |  |  |
| 2377-to-int-rounds | not found | not found |  |  |
| 2408-nanos-row-groups | not found | not found |  |  |
| 2466-volatile-sharing | not found | not found |  |  |
| 2621-sample-rows-differ-by-reader | not found | not found |  |  |
| 2628-trino-samples | not found | not found |  |  |
| 2629-trailing-tokens | found | found | damaged 826 | yes |
| 2630-uuid-scans | not found | not found |  |  |
| 2631-set-operation-parsing | found | found | 110 / 18 | yes |
| 2631-set-operation-printing | not found | found | 0 / 11 | yes |
| 2636-narrow-integer-casts | not found | not found |  |  |
| 2640-expression-identity | found | found | 31 / 65 | yes |
| 2643-regexp-options-ignored | not found | found | 0 / 42 |  |
| 2645-window-folding | not found | not found |  |  |
| 2647-nested-constants | not found | not found |  |  |
| 2649-nullable-unique-keys | not found | not found |  |  |
| 2650-named-arguments | not found | not found |  |  |
| key-01-rowfn-closure-key | not found | found | 0 / 17 |  |
| key-02-window-frame | found | found | 3 / 0 |  |
| key-03-window-nulls-first | found | found | 31 / 44 | yes |
| key-04-window-ignore-nulls | not found | found | 0 / 4 |  |
| key-05-try-cast | not found | found | 0 / 1 |  |
| key-06-distinct-from-negate | not found | found | 0 / 7 |  |
| key-07-like-negate | not found | found | 0 / 27 |  |
| key-08-in-list-negate | not found | found | 0 / 16 |  |
| key-09-shared-groups-distinct | not found | found | 0 / 1 |  |
| key-10-const-type | not found | found | 0 / 7 |  |
| null-01-rejects-null-or | found | found | 7 / 7 |  |
| null-02-strict-empty-in-list | not found | not found |  |  |
| null-03-not-in-null-target | found | found | 2 / 19 |  |
| null-04-not-in-correlated-null-target | found | found | 3 / 0 |  |
| null-05-not-in-correlated-null-value | found | found | 10 / 0 | yes |
| null-06-in-list-null-value | found | found | 10 / 53 | yes |
| null-07-outer-counts-nullable-key | not found | not found |  |  |
| null-08-deferred-null-check | found | found | 17 / 31 | yes |
| null-09-self-join-null-value | not found | found | 0 / 2 |  |
| prune-01-le-bound | found | found | 11 / 12 | yes |
| prune-02-ge-bound | found | found | 18 / 5 |  |
| prune-03-negative-zero | not found | not found |  |  |
| prune-04-unsigned-long | not found | not found |  |  |
| prune-05-key-filter-range | not found | not found |  |  |
| prune-06-volatile-conjunct-dedup | not found | not found |  |  |
| residual-01-exists-without-residual | found | found | 8 / 61 | yes |
| residual-02-unmatched-only | not found | not found |  |  |
| residual-03-outer-to-inner-tree | found | found | 40 / 17 | yes |
| residual-04-exists-correlation | found | found | 10 / 22 | yes |
| residual-05-factor-or-rest | not found | found | 0 / 19 |  |
| side-01-full-join-pushdown | found | found | 29 / 3 | yes |
| side-02-right-join-preserved-input | found | found | 25 / 3 | yes |
| side-03-full-join-as-semi | not found | not found |  |  |
| side-04-dependent-keys-padded-input | not found | not found |  |  |
| side-05-asof-right-filter | not found | not found |  |  |

Still missed, with the reason where it is known:

- Excluded by the plan: #2466 and prune-06 (volatile functions), #2621 (sampling), #2628 (Trino), #2647 (nested constants), #2649, null-07, and side-04 (declared keys; side-04 was judged equivalent in the baseline), side-05 (ASOF). Parquet layouts and types are PR 3: #2408, #2630, #2636, prune-04.
- prune-03 (negative zero): comparisons of -0.0 are a known difference, which the generator avoids. residual-02: equivalent (baseline). null-02: changes only an empty list without NULL, which the generator doesn't write.
- #2339 (null check): `x = null` of flow. #2650: named arguments. #2377: to_int. Not generated.
- Not established: #2183, #2375, #2645, prune-05, side-03.

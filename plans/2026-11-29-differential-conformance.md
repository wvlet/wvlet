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

# sqllogictest corpora of SQLite and DuckDB

## Goals

- Check the engine against queries and expected rows that others wrote. The generated queries share our idea of which shapes matter; these don't.
- Expected rows come from the files, so they pass neither through our parser nor through DuckDB.
- A failure is a file, a line, the SQL, both results, and one replay command.

## Background

- SQLite's files are taken from `apache/datafusion-testing` at 64e2529880 (MIT by its `data/sqlite/NOTICE.txt`): 595 files, 5.6M queries, 810 MB. DuckDB's `test/sql` (MIT), at the tag of the DuckDB we run, v2.0.1, is PR 2.
- They aren't SQLite's word everywhere. DataFusion's maintainers replaced about 56K results by DataFusion's own error messages, retyped the columns of 174K queries, and replaced 2,251 results by another database's. Comments in the files say where.
- SQLite divides integers as integers. DuckDB 2.0.1 and Wvlet return doubles, so files disagree with both.
- Compiling on several threads of one JVM isn't safe: names are interned in an unsynchronized map and compared by identity. A run with 4 threads broke one compiler for 1,999 queries. The same table keeps every name for the life of the JVM: on spark2 a worker held 5 million after 11 minutes, about 700 MB, and on x64 three workers of 2 GB ran out of heap. So a worker runs at most 16 files. Filed as an item; not fixed here.

## Design

Lane: Express — test code and a workflow only; the requirements and merge authorization come with the work item. Accepted differences are the exception: each one is asked for.

**Running a file**

- DuckDB runs the statements. Before the next query its tables are written to Parquet and handed to the engine. The engine runs the query as SQL.
- A query is skipped, with the reason counted, when it names a relation that isn't what the file says: a view, a table whose types Parquet changes, or anything a statement touched that DuckDB rejected (or accepted, when an error was expected).
- A directive the parser doesn't know skips the rest of the file, because it may change what later records mean.
- `FLOAT` in SQLite's DDL becomes `DOUBLE` for DuckDB: SQLite's has 8 bytes.

**Outcomes, all counted apart**

- Compared; empty; only NULLs; rejected, exception, and skipped by reason; timed out. Only compared is evidence. Rejections and exceptions don't fail by themselves: a query that stops working lowers its folder's floor.
- Failing: rows differ; the same values in a column of another type class; only the file differs (DuckDB returns the engine's rows); timed out.
- DuckDB is asked only when the engine isn't the file's, so a disagreement between the file and DuckDB is seen only then.
- An accepted difference is a narrow rule with a reason, a ceiling that only goes down, and the maintainer's approval.

**What runs where**

- PRs: a fixed sample of every folder, in the repository, in one JVM.
- Weekly (the user's choice, 2026-11-30: it takes a runner for hours) and on dispatch: everything, fetched by git at the pinned commit, on several JVMs of one job. Not part of "CI passed".

**Pull requests**

1. Parser, runner, SQLite. 2. DuckDB's files and their dialect. 3. `replay/run.py` runs the suite; the table of which bugs and mutants it finds.

**DuckDB's files**

- Their letters give no types, so typed rows come from DuckDB: its text must be the file's, and its rows the engine's. A renderer of our own for nested values and intervals would be the code under test twice.
- Differences are listed one by one with a hash of both results. Narrow rules, as for SQLite, can't separate 2,300 differences of about 80 causes without hiding new ones.
- Files of others may name any path: DuckDB reads and writes the run's folder only.

## Alternatives and Why Not?

- **Ask DuckDB for every query.** Doubles the time, and a file that agrees with the engine needs no second opinion.
- **Give the engine a view's rows as a table.** The view's body would run on DuckDB only, and the query would count as evidence for it.
- **Take SQLite's results back out of DataFusion's comments.** They have no types; 1% of the queries.
- **Vendor the corpus.** 91 MB compressed.

## Results of the replay

Every known bug and mutant of `replay/`, put back one at a time and judged by each suite alone (`replay/run.py --logic-tests`). “Sample” is what a PR runs. A patch that a suite's sample finds isn't run on that suite's whole corpus.

- Hosts: both DGX Sparks (aarch64), bugs on one and mutants on the other, 2026-11-30. x64 wasn't replayed.
- Commits, before the rebase: samples at 8351a654c (`2711-scalar-subquery-constants`, `prune-06`, `residual-*`, and `side-*` at 8869e8e33), whole corpora at 8869e8e33. 8351a654c's results were judged again by 8869e8e33's rule; no verdict changed.
- **Partial: SQLite's whole corpus.** Stopped on purpose after 13 of 32 bugs and 12 of 35 mutants, in name order; it found none of the 25. The rest are marked “not run”: neither found nor missed. A run took up to about 30 minutes, and the weekly workflow runs this corpus on the unpatched code anyway. DuckDB's whole corpus ran for every patch its sample missed.
- The flow suite of SQLite's files (`sqlite-flow`) wasn't replayed.

| | Patches | Found by any | SQLite sample | DuckDB sample | Only DuckDB's whole corpus |
| --- | ---: | ---: | ---: | ---: | ---: |
| bugs | 32 | 6 | 1 | 3 | 2 |
| mutants | 35 | 13 | 3 | 5 | 7 |

Found (the first wrong result of each was checked by hand):

| Patch | SQLite sample | DuckDB sample | DuckDB whole |
| --- | --- | --- | --- |
| bugs/2629-trailing-tokens | not found | found | not run |
| bugs/2631-set-operation-parsing | found | not found | found |
| bugs/2636-narrow-integer-casts | not found | found | not run |
| bugs/2640-expression-identity | not found | not found | found |
| bugs/2643-regexp-options-ignored | not found | found | not run |
| bugs/2711-scalar-subquery-constants | not found | not found | found |
| mutants/key-01-rowfn-closure-key | not found | not found | found |
| mutants/key-03-window-nulls-first | not found | not found | found |
| mutants/key-07-like-negate | not found | not found | found |
| mutants/null-01-rejects-null-or | not found | not found | found |
| mutants/null-03-not-in-null-target | not found | not found | found |
| mutants/null-06-in-list-null-value | not found | found | not run |
| mutants/null-08-deferred-null-check | not found | not found | found |
| mutants/prune-01-le-bound | found | found | not run |
| mutants/prune-02-ge-bound | found | found | not run |
| mutants/residual-01-exists-without-residual | not found | not found | found |
| mutants/residual-03-outer-to-inner-tree | not found | found | not run |
| mutants/residual-04-exists-correlation | found | not found | found |
| mutants/residual-05-factor-or-rest | not found | found | not run |

Not found by the samples or by DuckDB's whole corpus:

| Patch | SQLite whole | Note |
| --- | --- | --- |
| bugs/2183-select-folding | not found |  |
| bugs/2314-not-in-empty | not found |  |
| bugs/2318-in-list-sig | not found |  |
| bugs/2321-shared-cte-filters | not found |  |
| bugs/2335-literals-print-alike | not found |  |
| bugs/2339-correlated-null-check | not found |  |
| bugs/2339-or-factoring-names | not found |  |
| bugs/2371-outer-join-over-aggregation | not found |  |
| bugs/2375-regexp-extract-null | not found |  |
| bugs/2377-to-int-rounds | not found |  |
| bugs/2408-nanos-row-groups | not found |  |
| bugs/2466-volatile-sharing | not found |  |
| bugs/2621-sample-rows-differ-by-reader | not found |  |
| bugs/2628-trino-samples | not run |  |
| bugs/2630-uuid-scans | not run |  |
| bugs/2631-set-operation-printing | not run |  |
| bugs/2645-window-folding | not run |  |
| bugs/2647-nested-constants | not run |  |
| bugs/2649-nullable-unique-keys | not run |  |
| bugs/2650-named-arguments | not run | fewer queries compared in DuckDB's whole corpus |
| bugs/2711-constant-correlation-keys | not run |  |
| bugs/2713-exists-mark-over-aggregate | not run |  |
| bugs/2713-exists-over-aggregate | not run |  |
| bugs/2713-volatile-value-over-no-rows | not run |  |
| bugs/2714-activate-is-null | not run |  |
| bugs/2714-flow-is-null-item | not run |  |
| mutants/key-02-window-frame | not found |  |
| mutants/key-04-window-ignore-nulls | not found |  |
| mutants/key-05-try-cast | not found |  |
| mutants/key-06-distinct-from-negate | not found |  |
| mutants/key-08-in-list-negate | not found |  |
| mutants/key-09-shared-groups-distinct | not found |  |
| mutants/key-10-const-type | not found |  |
| mutants/null-02-strict-empty-in-list | not found |  |
| mutants/null-04-not-in-correlated-null-target | not run |  |
| mutants/null-05-not-in-correlated-null-value | not run |  |
| mutants/null-07-outer-counts-nullable-key | not run |  |
| mutants/null-09-self-join-null-value | not run |  |
| mutants/prune-03-negative-zero | not run |  |
| mutants/prune-04-unsigned-long | not run |  |
| mutants/prune-05-key-filter-range | not run |  |
| mutants/prune-06-volatile-conjunct-dedup | not run |  |
| mutants/residual-02-unmatched-only | not run |  |
| mutants/side-01-full-join-pushdown | not run |  |
| mutants/side-02-right-join-preserved-input | not run |  |
| mutants/side-03-full-join-as-semi | not run |  |
| mutants/side-04-dependent-keys-padded-input | not run |  |
| mutants/side-05-asof-right-filter | not run |  |

# Faster engine logic tests

## Goals

- Cut the time of `SqliteLogicTest` and `DuckDBLogicTest`, the two longest single engine tests on CI (50s and 54s in #2723's run), without running fewer queries or comparing less.

## Background

- JFR profiles of both tests (46s and 26s on a Mac under load) show that much of the time isn't the engine:
  - About 24% of `SqliteLogicTest`'s Java samples (and a similar share of a DuckDB worker's) are in the compiler's `RemoveUnusedQueries`. It runs on every compilation and walks every node of every standard-library file, only to ask whether the file has a type, model, or flow. The answer doesn't change until the file is parsed again.
  - 10-15% is DuckDB listing its tables and views, asked again for each query and before each statement, although statements change them, and few queries do (`read_csv` with `store_rejects` creates tables).
  - A DuckDB worker JVM lives 8-9s, and about a tenth of that is loading native libraries.
- The compilations of every other test, the REPL, and the language server pay the first cost, too.

## Design

Lane: Express — an internal change with the same results. Merging is asked for at the end: no merge authorization exists for this PR.

- A compilation unit remembers whether it has definitions, with the plan instance the answer is of: the plan is also replaced outside of parsing (the preprocessor, the language server), and by a reload.
- The logic-test runner keeps DuckDB's lists of tables and views until a statement other than one INSERT or a query that creates tables runs, or anything on the connection fails or times out. A failure matters because it can abort a transaction, in which DuckDB lists nothing, and the runner stops there.
- DuckDB's sample runs in two JVMs instead of five, with C1 only. SQLite's stays in the test JVM with C2: C1 alone doubles its time, and a second JVM costs 45% more CPU. The whole corpora keep their settings.
- Evidence: each query's outcome and detail is the same before and after, and new tests fail when a kept answer isn't dropped.
- The other slow engineJVM tests are a follow-up.

## Alternatives and Why Not?

- **Smaller samples on PRs.** Reduces coverage, which was not approved.
- **Threads in one JVM.** Compiling on several threads of one JVM isn't safe.

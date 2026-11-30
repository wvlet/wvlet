# Quick engine tests

## Goals

- Make engineJVM's tests quick enough to iterate on: keep what each test is important for, and drop or shrink the rest.

## Background

- On #2728's CI run the engine's classes took about 330s; 25 tests and one class of 561 tests take most of it.
- `EngineOptimizerToggleTest` (59s) runs 313 queries with each of 187 optimizations off.
  - Disabling one changes the plan in only about 370 of 54,043 runs over spec/basic, and 302 of 4,488 over TPC-H. About 120 toggles change no plan there: most runs repeat a run already made.
  - 90+ toggles change only how operators execute. Each lists a test of its own in `noPlanChange`, and `VerificationModesTest` turns them off together ("unoptimized") and in three random halves.
  - A toggle that changes a plan only on one query is where a wrong result can hide, so those runs matter.
- `JoinSpillTest` (27s; 84-145s on this Mac, mostly kernel time for small spill files, probably an endpoint-security extension inspecting them) is the main test of grace joins: deadlocks, leaks, lost rows. Its scale isn't what matters: 5 plans are each run on 4 engines with 200k rows.
- `EngineRemoteFilesTest` (24s) is the only test of changed files, retries, cancels, and redirects. Its time is sleeps and, on CI, what looks like TCP delays.
- Rows written by others (SQLite, DuckDB) find what our own tests can't. They also run whole every week, and the generated queries every night.

## Design

Lane: Standard — it changes what PRs check.

Keep every run (important, or cheap):
- Golden plans, verification modes, conformance with the Lean models, every remote-file test, every cancel and cleanup test.

Same checks, less waste (implemented and measured):
- `EngineRemoteFilesTest` 17.6s to 10.1s on a Mac: a clock that tests advance instead of sleeping, and no Nagle delay (its effect on CI is not measured yet).
- Toggle test 49s to 42s: `sql` templates and DuckDB's answers kept. Runs of the old code spread 43-54s.
- Spill tests compare row multisets by hashes instead of sorted strings: `JoinSpillTest` 92s to 83s in one run.

Shrink (approved 2026-11-30, with the merge held):
- Toggle test: run a query only where turning the toggle off changes its plan. Toggles of execution, which no plan shows, are off in 20 or so groups, the rows and columns of a grid, so that each runs off with any other one on. The verification modes alone never turn six of them off, and cover such pairs by chance.
- `JoinSpillTest`: builds of few keys. Most of its time was partitions split again: one query joined 3,800 to 7,700 partitions of a few rows. The paths without stages run on one query instead of five.
- `WindowOpTest`: 5 rank bounds instead of 11, and half the rows for running frames.
- `BloomFillTest`: the end-to-end rows on one query instead of three.
- The old per-toggle runs stay behind `WVLET_ENGINE_VERIFY=all`.

The SQLite and DuckDB samples and the generated queries stay whole on PRs.

Evidence: code broken on purpose fails the new tests wherever it failed the old ones.

## Alternatives and Why Not?

- **A nightly job with every toggle run.** Not chosen: the opt-in run is enough.
- **Skip a toggle's run of a query that didn't read the toggle.** Queries read 58% of the toggles, mostly eagerly.

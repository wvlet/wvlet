# Rerun the engine's tests in verification modes

## Goals

- Find wrong rows that depend on how a query runs, by rerunning the queries we have in other execution modes, as DuckDB's `test/configs` and DataFusion's hash-collision job do.
- Compare raw engine values: `EngineConformance` prints nested values as text, which hid that `[1]` and `['1']` were mixed up.

## Background

- `EngineOptimizerToggleTest` turns off one optimization at a time and compares with DuckDB only, so it can't see two optimizations interacting, nor values that print alike.
- Every mode below uses settings that exist: `OptimizerOptions`, `withSpillThreshold`, `withCatalog`, the `wvlet.engine.*MinRows` properties, and the open `TableSource` trait. Production code doesn't change.
- `TaskRunner.default` reads its parallelism once per JVM, so thread counts other than 1 (`parallelize` off) need a run with `WVLET_ENGINE_PARALLELISM` set.

## Design

Lane: Express — tests and docs only.

- A mode is a set of disabled optimizations, system properties, and a spill threshold: again (the control), parallel at any size, sequential, spill (past 256 KB, and from the first batch; for TPC-H the latter only in the full run, since it takes most of a minute), no pruning, unoptimized, and random halves of the optimizations by seed. TPC-H also runs over small row groups, PLAIN strings, folders of files, and batches of 61 rows without statistics.
- Each result is compared with the default mode (column types, value classes at every depth, decimal scales, the sign of zero; only doubles may differ, by 1e-9) and with DuckDB.
- A query in error counts as skipped only when DuckDB rejects it too. Empty results, and queries compared with the default mode alone, are counted apart. Floors on the compared counts keep queries from silently moving to the skips.
- Decomposition: each select item, or aggregate with its group keys, alone equals its column of the whole query. Items that make rows (`unnest`) stay in every part.
- Each mode is checked to take effect: it spills, changes TPC-H plans, or stores the tables as it says.
- PRs run 3 random seeds. `WVLET_ENGINE_VERIFY=all` runs 20, adds TPC-DS, and reruns every query the conformance classes compare in every mode.

## Alternatives and Why Not?

- **A mode per JVM, by environment variable only.** Would need more CI jobs; switching modes inside one JVM costs about a second per mode.
- **Turn every optimization off, one by one, with raw values too.** `EngineOptimizerToggleTest` already takes minutes; combinations find more per second.

## Modes that need a hook

None of these is added here.

| Mode | Smallest hook | Cost on hot paths |
|---|---|---|
| Forced hash collisions | A hash mask, read once from a system property into a `static final` field, applied in `GroupTable.fmix`, `LongGroupTable.hash`, `LongJoinTable.hash` (both call `fmix`), and `LongIntMap.mix`. `RowKeyFilter.mix` needs it only for Bloom false positives | On the JVM the JIT folds `x & -1` from a static final field, so nothing is left; Scala.js and Native keep one AND per hash. The masked run must also keep partition counts valid, since the top bits pick the partition. Every caller of the `inline` hash is recompiled, so it needs a benchmark A/B |
| Constant vectors | A constant `Vec` class. The engine has none, and `Vec` is sealed, so a test can't add one | High: every `match` on `Vec` gets a case, and kernels read arrays directly. Not worth adding for tests alone |
| Dictionary vectors | None for scans: the layouts switch dictionary pages on and off, and the toggles switch `dictionary_entry_scans` and `lazy_dictionary_strings`. For every string column of intermediate results, a wrapper operator added by `Planner` after each operator, behind a test option | None when off (the wrapper isn't planned) |
| Statistics verification | A test-only operator above each scan and join, planned behind an `OptimizerOptions` field like `validatePlans`, which checks `noNulls`, `columnRange`, and `uniqueKeys` against the rows | None when off: one check per operator at plan time. Checking `uniqueKeys` holds the keys in memory |
| Print, then reparse | No production hook: `WvletGenerator` and `SqlGenerator` print relations, and tests can compile the text again. It needs a list of relations the printers can't express, which belongs to the SQL generation item | None |
| Batch size inside operators | Make `Batch.DefaultSize` a `def` reading a property once; sorts, windows, and generated tables cut their output by it. The layouts only set the size of scan batches | None measurable: it is read once per operator output, not per row |
| Parallelism per engine | Pass a `TaskRunner` to `WvletEngine` and through `Planner` instead of `TaskRunner.default` (7 call sites) | None |

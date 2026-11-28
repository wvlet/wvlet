# Draw a random sample for `sample n` in the wvlet engine

## Goals

- `sample n`, `sample reservoir(n)`, and SQL `tablesample reservoir (n)` return n rows drawn uniformly from the whole input, as the docs say. Today the engine returns the first n rows without saying so, which biases any estimate made from the sample.
- Keep `sample n` on a large plain table close to the cost of the limit it replaces.

## Background

- Why it is a limit: the first engine PR (#2200) planned it that way; #2288 moved it to the runtime binder and #2299 deleted the old planner. No ADR or design page gives a reason; the tests only pin it.
- DuckDB returns exactly n rows (all of them when the input is smaller), in no particular order, and different ones per run.
- Percentages are a separate path (`Planner.sampleFilter`, one generator seeded with 0). Checked on a 4M-row Parquet file: four runs of `sample 10%` kept 400772, 401032, 401434, and 400908 rows. The filter's one generator is shared by the parallel scan parts, so the likely cause is thread timing (read from the code, not isolated). The method is ignored: DuckDB's `reservoir(10%)` is exact, `bernoulli` is per row, and `system` takes whole blocks.
- A percentage given by an expression (SQL only, e.g. `tablesample bernoulli (50 + 25)`) keeps every row.
- The SQL parser reads any integer as a row count: `tablesample bernoulli (10)` is 10 rows, with a TODO noting that Trino means 10%. DuckDB reads `system (10)` as 10 rows and rejects `bernoulli (10)`.
- SQL `using sample` is not reached by the parser, so it isn't part of the goal.
- Scan parts (Parquet row groups, generated blocks) carry exact row counts only when the scan has no filter; with one, they count rows before it. Iceberg tables and dataset folders carry none.
- Scan pipelines emit parts in order. A parallel aggregation's group order can change between runs (`PartialAggSkip` documents it).
- Rendezvous samples are already deterministic by key hash and are not affected.

## Design

Lane: Standard — it changes query results.

- User flow: someone exploring a table types `from orders sample 5` and gets 5 orders from across the table; rerunning the cell gives the same 5. To get the old first rows, they write `limit 5`. Nothing to configure or recover.
- **Fixed seed, over the input's order.** The same input in the same order gives the same rows, so reruns over scans, filters, projections, and sorts with no ties are stable. Over a parallel aggregation, or anything else whose row order varies between runs, the rows can differ. The docs say so, and that a file layout, platform (JVM, JS, Native), or engine version may change the rows. No `seed =` syntax in this PR.
- **Each sample in a query draws its own rows**: the seed mixes in the sample's place in the query. Otherwise two tables of one size would be sampled at the same positions.
- **A row count means rows for every method**: `bernoulli (n)` and `system (n)` draw n rows uniformly, like `reservoir (n)`. The Trino percentage reading stays the parser's TODO.
- **Output in input order.** The choice is random; the order is not shuffled, so `order by x` then `sample 5` stays sorted.
- **One blocking operator on the calling thread** (Algorithm L: about n·ln(N/n) draws, not one per row). Scans below it run in parallel and arrive in part order; the passes that rebuild physical plans (parallelizing, column pruning, join prefilters) each need a case for it, or everything below it would run sequentially. Per-part reservoirs are not needed: the per-row work is nearly nothing.
- **Skip scan parts.** The chosen positions depend only on n and the row count. When the input is a plain scan (or projections over one) with no filter, row filter, or runtime filter, and whose parts carry counts, the positions are drawn first and only the parts holding one are read. Same rows either way, so it goes behind a toggle (`sample_scan_parts`, listed in `OptimizerOptionsTest` and `noPlanChange`). A file with one row group gains nothing.
- **Exception to the toggle rule in design/engine.md:** the correctness fix itself has no toggle, since turning it off would bring back wrong samples. The ADR records it.
- **Cost accepted:** over a filter, join, aggregation, or Iceberg table the whole input is read, where the limit stopped early. This is inherent to a uniform sample.
- **Memory:** holds at most n rows, reserved from the query's memory budget; past the limit the query fails with RESOURCE_EXHAUSTED. No spill.
- **Optimizer:** the runtime plan's `Sample` node carries a row count or a percentage. Filters, sharing, and runtime join filters already stop at it. Row estimates (`Stats`, `RankFilterRows`, `CardinalityEstimator`) only cap a limit today, so each needs min(n, input rows), or a join over `sample 5` would be planned for the whole table. Golden plans stay identical. The GPU planner doesn't know the node, so it runs on the CPU. Shared Scala, so JVM, JS, and Native.
- **Tests:** exact counts, rows a subset without repeats, small inputs returned whole, `sample 0`, the same rows across runs and with the toggle off, filters above staying above, rough uniformity over many inputs, and DuckDB row-count conformance. Also on JS. Shared tests check counts and subsets, not which rows. A plan check confirms the scan below still runs in parallel and a filtered scan skips no parts. No Lean model or golden plan covers sampling; benches for the skipped parts run on the Sparks.
- Docs: the `sample` section says which rows are repeatable; `design/engine.md` gets a bullet; an ADR records the fixed seed.
- The playground tutorial's "Sample rows" section stays as it is; showing `sample n` there is offered after this lands.

## Alternatives and Why Not?

- **New rows on every run, as DuckDB does.** Closer to DuckDB, but notebook reruns change and rows can't be pinned or compared with a toggle off. A `seed =` option would cover both later.
- **Top n by a random key, using the sort operator.** Reuses parallel sort and spill, but buffers the whole input below the spill threshold to keep five rows.
- **Draw within the first rows or blocks only.** Keeps the early stop but stays biased.
- **Only document that the engine takes the first rows.** `limit n` already does that; the user of `sample` gets a wrong estimate silently.

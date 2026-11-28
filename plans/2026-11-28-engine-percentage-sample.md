# Percentage samples in the wvlet engine

## Goals

- `sample p%` keeps each input row with probability p, and separate samples in one query draw independently of each other.
- Every reader of one sampled relation in a query sees the same rows, whether the relation is a CTE or a model. Today model readers don't.
- `tablesample bernoulli ((50 + 25))` samples 75% instead of silently keeping everything. (The bare `(50 + 25)` is a syntax error in the SQL parser, found during implementation; the parser is unchanged.)
- The docs say what the sampling method does in the engine.

Whether two runs of a query return the same rows is not a goal; it is the open question under Design.

## Background

- A percentage is a filter over one generator seeded with 0 (`Planner.sampleFilter`). Copies of that filter in the parallel scan parts share the generator. `sample n` (#2615) is a separate operator with a fixed seed.
- Measured on 2026-11-28 with a throwaway test, at parallelism 18, on a 4M-row Parquet file of 122,880-row row groups:
  - `sample 10%` kept 401139, 401074, 400355, and 400444 rows in four runs. The single-part `lineitem` test table kept 6120 each time. This fits draws shared across threads, but a run of the same file at parallelism 1 has not isolated it.
  - A sampled **model** joined to itself on its unique id kept 40276, 40087, and 40173 of about 400K rows: its two readers draw separately. A sampled **CTE** kept about 400K, because it is computed once.
  - Two separate 10% samples of the single-part `lineitem`, joined on its key, kept 6120 of 6120 rows: both replay the same draws. Independent samples would share about a tenth.
  - `bernoulli`, `system`, and `reservoir` at 10% of `lineitem` all kept 6120 rows: the method is ignored.
- DuckDB: `reservoir(10%)` of 10,000 rows gave 1000, `bernoulli` about 1000, and `system` takes whole vectors. A run draws new rows unless `repeatable` is given. It rejects percentages outside 0 to 100, and an expression as the size.
- The docs call `reservoir` the default, say it guarantees the exact number of rows, and call `system` faster because it samples blocks.
- In the parser, `sample 50%` has no method and `sample 50.5%` has `system`. Engine methods that behaved differently would therefore make those two differ for no reason a user can see.
- Models are expanded at each reference, and nothing shares their plans: plan sharing (`ShareSubplans`) covers subqueries and refuses samples.

## Design

Lane: Standard — it changes query results.

- User flow: someone estimates a ratio from `from lineitem sample 1%`, or joins a sampled model to itself. They get about 1% of the rows, spread over the table, and the model's readers agree. Nothing to configure. To keep whole keys across relations, `sample rendezvous` stays the tool.
- **One generator per scan part, in place of a shared one.** The seed mixes the query's base seed, the sample's place in the query, and the place of the part: which union input and part, or which tail range of an outer or spilled join. No two of them replay each other's draws. It stays streaming and parallel, holds no rows, and needs no coordination between threads. A dedicated operator replaces the filter, so that passes over filters don't evaluate or merge a condition that has state.
- **Readers of a model agree because they replay the same draws.** They need the same parts in the same order, so a pipeline with a percentage sample isn't cut into row ranges of one batch (`slice_single_batch_probes`), which only some readers would do. A sample below an operator that reads its input sequentially (unnest, as-of join) still runs over parts.
- **Limit of that guarantee:** readers can still differ when the rows below the sample arrive in another order or grouping for each of them, such as over a parallel aggregation, a join whose build spilled in one of them, or a union that one reader runs in a pipeline and the other doesn't. A CTE read more than once is computed once, so it has no such limit unless `share_ctes` is off. The docs say so and point to a CTE.
- **Stability across runs (question 1).** The draws per part are needed for the readers above, so the only choice left is the base seed, and neither choice adds work per row:
  - *Fixed:* a rerun over plain scans, filters, and projections gives the same rows; over a parallel aggregation or a spilled join it may not. Recommended, because it adds no work per row and matches `sample n`; the docs promise no more than that. Same as `sample n`, and tests and toggle comparisons can pin rows. Repeating a query does not give a fresh sample, so it can't show sampling error.
  - *New per query:* reruns draw new rows, as DuckDB does. `sample n` would then repeat its rows and `sample p%` would not.
- **Method (question 2).** Recommended: each row is kept independently for every method, so a percentage means one thing, `50%` and `50.5%` agree, and no block clusters bias the estimate. The count is then approximate for `reservoir (p%)` too, and `system` skips no reading; the docs are corrected for both.
- **A percentage expression is evaluated when it is constant**; one that isn't, or is NULL, fails instead of keeping every row. `bernoulli ((50 + 25))` becomes 75%.
- **A percentage outside 0 to 100 (question 3).** Today the engine keeps every row for `sample 150%`; DuckDB rejects it. Recommended: fail, for literals and expressions. It goes beyond the request.
- **No toggle**, as for `sample n`: turning it off would bring the wrong samples back. Percentages get their own numbering, so `sample n` in the same query keeps its rows.
- Row and distinct-value estimates, column pruning, join prefilters, and the parallel pipeline each get a case for the new operator, so work above a sample stays parallel and estimates don't change. The GPU planner doesn't know the node, so it runs on the CPU.
- Tests cover a sampled model under unnest and as-of joins, outer and spilled join tails, and the count and spread, independence of two samples, model and CTE readers, expressions, and range errors, on the JVM and the shared ones on JS and Native. Cost: no throughput comparison has been run; it is measured against main on the Sparks before merge. The 4886 pinned in `EngineRuntimePlanTest` becomes a range.
- The ADR for #2615 is extended by a new one, and `design/engine.md` and the `sample` docs are updated.

## Alternatives and Why Not?

- **Share a sampled model's result among its readers.** Covers every input, including parallel aggregations, but models have no sharing today, and it holds the sample in memory. A CTE already gives it.
- **Exact `reservoir (p%)`, as the docs promise.** Needs the rows held until the count is known, or DuckDB's separate reservoir per 100,000 rows; a fixed number per block is also not an independent draw per row. Offered in question 2.
- **Block-wise `system (p%)`.** Could skip row groups, but rows stored together are kept or dropped together, which skews estimates on clustered tables. Offered in question 2.
- **Run samples on one thread**, as DuckDB does with `repeatable`. Reproducible over plain scans without part seeds, but it serializes the scan.
- **Hash row values, as rendezvous does.** Independent of order, but identical rows are all kept or all dropped.

# ADR: Percentage samples draw per scan part, with a fixed seed

Date: 2026-11-28 · PR #PRNUM

## Context

`sample p%` was a filter over one generator seeded with 0, shared by every parallel scan part. The rows varied between runs, the two readers of a sampled model drew different rows, and two samples read sequentially drew the same ones. The method was ignored, and a percentage expression kept every row.

## Decision

- Each copy of the operators of a pipeline draws from a stream of its own (`PipelineStream`): one per part of a scan, and one per range of an outer or spilled join's tail. It stays parallel and holds no rows.
- The seed is fixed per sample of a query, as for [`sample n`](2026-11-28-engine-row-sample.md). Readers of a model agree because they replay the same draws, so sharing their results isn't needed.
- Every method keeps each row independently. `50%` has no method and `50.5%` has `system` in the parser, so methods that differ would make those two differ.
- A percentage must be a constant from 0 to 100.
- No `Optimization` toggle, as for `sample n`.

## Consequences

- `reservoir (p%)` keeps about p%, not an exact count, and `system (p%)` skips no blocks.
- The readers of a model, and reruns, can differ where the rows below the sample come in another order or grouping: over parallel aggregations, joins that spill, and unions that only one reader runs in a pipeline. A CTE read several times is computed once.
- A pipeline with a percentage sample doesn't run over row ranges of one in-memory batch (`slice_single_batch_probes`), and an unnest or as-of join over one reads its input in parts.
- Alternatives: share a sampled model's result (covers every input, but holds it in memory), and a new seed per query (`sample n` and `sample p%` would differ on reruns).

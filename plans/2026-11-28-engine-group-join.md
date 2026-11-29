# Group join: count into the join's build rows

## Goals

- Stop hashing the same key twice when a count groups by the build key of the outer join directly under it (TPC-H q13: customer left join orders, grouped by `c_custkey`).
- Decide by measurement. Either result gets an ADR; a no-go ends the work, and the COUNT pushdown below becomes a separate proposal.

## Background

### What the profiles say

- Groupjoin (Moerkotte & Neumann, VLDB 2011; Fent & Neumann, VLDB 2021) keeps aggregate states in the join hash table. Wvlet has no such operator.
- SF10 on spark1, tree `a8f49a1e8`, 20 cores, engine only, async-profiler `cpu` at 500 us over 40 runs (20 for TPC-DS), shared host with load 11-14. Shares are of all non-DuckDB samples, JIT and GC included. Raw files: `spark-ts:~/wvlet-gpu-bench/results/groupjoin`.

| Query | Aggregation share of CPU | Groupjoin pattern | Verdict |
| --- | --- | --- | --- |
| H q13 | 32% (HashAgg 27.5, PartitionedAgg 4.6; includes the small second aggregation) | right join, `count(*)` by the build key | candidate |
| H q3 | ~1.5% | groups by the probe key, decimal sum | no: scan's join-key filter already removes the rows |
| H q18 | 29% | the large aggregation runs below the join | no |
| DS q23 | 37% | the large ones group by `ss_customer_sk` over a date join | no |
| DS q54 | ~0.1% | decimal sum by the build key | no |

- Only these five were profiled. Among single-key aggregations directly over a join, in the golden plans, q13 and q13-opt are the only ones with a count on the build key.
- 32% is an upper bound. A groupjoin still updates a counter per matched row and scans the build rows once.

### DuckDB

- No groupjoin in `main` (`ef9639c`). Issue #1810 (2021) was closed as not planned. PR #24543 (merged 2026-08-12) began as an evaluation of a physical GroupJoin and shipped plan rewrites instead, because the useful plans "do not require a new physical operator".

| DuckDB rewrite | Gate | Reported | Wvlet |
| --- | --- | --- | --- |
| Reuse an aggregate across a semi join | exact match | q18 -4% (SF10) | has it (#2468) |
| Reuse MIN/MAX through a CTE | duplicate-insensitive | q2 -44% (SF100) | `aggregate_windows` |
| COUNT below a LEFT/RIGHT join | >= 4x collapse by key NDV | q13 -16% (SF10) | **missing** |
| One-sided eager group-by | fewer lower keys | DS q4, q11, q74 1.8-2.2x (SF100) | `eager_aggregation` |

### The spec's q13 is not TPC-H's

- `spec/tpch/q13.wv` runs `count(*)` (`wvlet-stdlib/module/standard/array.wv` defines `count` that way). TPC-H asks for `count(o_orderkey)`: 0 for a customer without orders, not 1. Not changed here; the A/B covers both.

## Design

Lane: Standard — a new executor path with a go/no-go decision.

- Toggle `group_join`. Right joins, one build key, and that key is the only group key. Calls: `count(*)` and `count(x)` of a plain probe column. Only Projects of plain columns may sit between. No unions, no nested right or full joins.
- Chosen at run time after the build: unique keys, no NULL build key (two would be two groups), in memory, not spilled, and the counters' reservation granted. Otherwise today's plan runs. Golden plans don't change.
- One shared `long` counter per build row, updated atomically by the parts. The tail emits each build row once: an unmatched row counts 1 for `count(*)` and 0 for `count(x)`, so marking matches is not needed.
- Counters use a child memory context released by the pipeline's `done` hook. Each probe batch checks for a kill, as parts emit nothing.
- Land if q13 CPU is at most 0.85x in a one-JVM A/B and beyond its own A/A spread, with both SF10 suite totals within A/A noise and result contents checked.

## Alternatives and Why Not?

- **COUNT below the outer join, as DuckDB does.** A plan rewrite with no new executor path, but it still hashes 15M orders into 1M groups. Not measured here.
- **Per-worker counters.** No atomics, but 240 MB on q13 and a merge.
- **Inner joins, sums, min/max.** No profiled query gains, and they need overflow checks, NULL tracking and match marks.

## Result: COUNT pushdown prototype (chosen first)

- `outer_count_pushdown` (`runtime/OuterCounts.scala`), as DuckDB's rewrite. With a declared unique key the outer aggregation becomes a projection. Only q13 and q13-opt change among the golden plans.
- The estimator keeps 30% for NOT LIKE, which blocked q13. The gate takes the complement of the LIKE estimate, as DuckDB's PR does.
- SF10, spark1, 15 runs per arm, 8 alternating rounds, load 10-12, final build: q13 wall median 0.861 (0.829-0.906), CPU median 0.897 (0.868-0.986). A/A (`folder_file_scans`): wall 0.987 (0.928-1.060), CPU 0.982 (0.936-1.059). Three earlier rounds of an earlier build at load 11-17: CPU 0.977, 0.954, 0.869.
- The 0.85x CPU gate is not met. The wall ranges don't overlap A/A; the CPU ranges overlap in one round.
- q13's rows matched DuckDB's (`WVLET_ENGINE_BENCH_CONTENTS=1`, the earlier build).

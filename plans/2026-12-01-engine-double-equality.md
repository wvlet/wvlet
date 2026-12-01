# Engine: doubles equal as in SQL (`-0.0`, NaN)

Status: approved 2026-12-01. PR 1 (#2765) added the guards. PR 2 makes the zeros equal.

## Problem

The engine compares doubles with `Double.compare` and groups them by their bits, so `-0.0` sorts below `0.0` and equals only itself. SQL and DuckDB treat the two as one value. `where x = 0` on a double column drops rows holding `-0.0`, which ordinary arithmetic makes (`0 * -1`, `-x` at zero). Decimals, and so Wvlet's fractional literals, aren't affected.

45 query shapes, each over `-0.0` and over NaN, against DuckDB (2026-12-01, d49215ceb..#2764):

| Wrong today | Shapes |
| --- | --- |
| `-0.0` | `=`, `<>`, `<`, BETWEEN, IN with expressions, CASE, NULLIF, IS DISTINCT FROM, join on an integer expression; GROUP BY (one key, several, ROLLUP), DISTINCT, UNION, EXCEPT; window PARTITION BY and rank; top-N ties; inner, left, range, semi, NOT IN, EXISTS joins; list equality; a cast to varchar prints `0.0` |
| NaN | `min` / `max` (global, grouped, window) ignore NaN where DuckDB's `max` is NaN; `count(distinct)`, grouping by a list, and `list_distinct` count each NaN apart; `list_contains` with NaN fails |
| Right today | `count(distinct)` and INTERSECT over `-0.0`; comparisons, GROUP BY, sorts, and joins over NaN |

## Decision

Equality and order are DuckDB's: `-0.0 = 0.0`, NaN equals NaN and is above every number. The two zeros stay different values: `atan2(x, -1)`, a cast to text, and `should be exactly` tell them apart.

- One definition, `Doubles` (in `vector/`), replaces every `Double.compare` and bit comparison: `compare` by `<`, `>`, and `==`, with NaN last; `keyBits(x) = doubleToLongBits(x + 0.0)`, which maps `-0.0` to `0.0` and every NaN to one, for hashing and grouping.
- A group shows the value of its first row, as it does for any key now. Which of the two zeros that is isn't specified.
- What identifies a literal or an expression keeps bits: `SourceKey`, `ShareSubplans`, `ExprId`, `ValueText`.

## Sites

- Comparisons: `Kernels.compare` in `VExpr.scala` (column with constant, column with column), `ValueOps.compare` (also lists and mixed types), `SortOp`, `SortSpill`.
- Keys: `GroupTable.DoubleStore` (GROUP BY, DISTINCT, set operations, hash joins, window partitions, spill routing).
- Boxed keys, compared by `equals`: `count(distinct)`, `mode`, lists and maps, `list_distinct`.
- `min` / `max` and the window deque, which use primitive `<` (NaN only).
- `ScanFilters`: `x < 0.0` no longer needs to become `x <= 0.0`. To check before coding: whether uni's dictionary and Bloom filter lookups of `=` compare bits. If they do, `= 0.0` can't be pushed until uni is fixed.
- Runtime filters and spilled joins: `RowKeyFilter`, `BloomFill`, `RuntimeFilter`, `JoinSpill`.
- GPU: cudf already merges the zeros; `GpuStreamTest`'s rows get a case.

## The risk: rewrites that assume equal keys are equal values

Today equal keys have equal bits, so some rewrites are sound that won't be afterwards. `where atan2(x, -1) > 0` above `group by x` must not move below it once the group holds both zeros. Guards exist in `WindowPartitions`, `WindowSemiJoins`, `ReduceWindowKeys`, and key inference in `PushDownFilters`. They are missing in:

- `PushDownFilters`: conjuncts moved below `Window` (plain partition columns), `Distinct`, and `Aggregate`
- `WindowPartitions.determines`, through declared keys
- `DependentGroupKeys`: an expression dropped as determined by a double key
- `EagerAggregation`, `eager_distinct`, and `OuterCounts`: pre-aggregation by a double that a key or join condition above reads in an expression
- Found by the audit: INTERSECT and EXCEPT (filters pushed into both inputs), `DependentGroupKeys.uniqueOn` by a double key (which `CollapseWindowFrames` and lookups read), `AggregateWindows`, `LateColumns`, the keys-only form of `SelfJoinAggregate`, `InSubqueryAggregates`

Audited, no guard needed: implied and inferred join equalities, `GroupKeySemiJoins`, and `ReduceSemiJoins` (they only compare); grouping sets from finer ones (keys are computed per row first); `CTEJoinKeys` and `DimensionGroupIds` (string and integer keys only); correlated conjuncts (outer columns are never replaced by inner ones). `WindowFilter` in Lean takes "has one value per partition" as given, so it stays true

A filter that only compares the key (`x = c`, `x < c`, IN, IS NULL) has one value for both zeros and may still move, so common plans keep their pushdown. A filter that computes with a list, map, or struct key (`list_contains(tags, 'a')`) no longer moves. One helper decides it, `EqualKeys`. Lists, maps, and structs count as inexact too, as they may hold doubles.

## PRs

1. **Guards.** The helper, the missing guards, the audit, and a test per site that the plan keeps the filter. Semantics don't change yet, and no golden plan may change. Corrects the floating-point bullet of `design/engine-optimizer.md`, which states the future behavior as today's.
2. **Equality.** `Doubles`, comparisons, sorts, keys, boxed keys, scan filters, in one PR: in parts, `=` and GROUP BY would disagree on main. `EngineDoubleEqualityTest` runs the probe's shapes against DuckDB, in memory and over Parquet, on one thread, in parallel, and spilled, and each PR 1 site with rows on which a missing guard shows.
3. **NaN** in `min` / `max`, `list_contains`, and what PR 2 leaves of boxed keys.
4. **Text.** `cast(-0.0 as varchar)`.

## Checks

- Mutants: each guard and each site removed in turn must fail a test.
- All engine tests on the JVM; the shared ones on JS and Native locally, as daily CI alone would be late. Generated queries with doubles including both zeros and NaN.
- Performance, on the Sparks: TPC-H and TPC-DS at SF10 against an origin/main worktree with an A/A, and a kernel probe of the comparison and the hash. TPC columns are decimals, so a bench over double columns (filter, group by, join, sort) is added. Stop and ask at a loss over 3% beyond the A/A.

## Alternatives

- Normalize `-0.0` where values are produced: loses the sign, and needs a pass over every Parquet column read.
- Document the difference: `where x = 0` stays wrong.
- A toggle: it would keep wrong results selectable, and double every kernel. Not proposed; the A/B uses a main worktree.
- Guards and equality in one PR: unreviewable, and a missed guard is a silent wrong result. Guards first means PR 2 can be reverted alone.

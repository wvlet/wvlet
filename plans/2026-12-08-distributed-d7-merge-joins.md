# Distributed D7: sort-merge and storage-partitioned joins

Goal milestone D7 of the distributed engine: a merge join operator, local and distributed; a sort-based exchange writer; storage-partitioned joins on Iceberg buckets and L-Store layouts. Owning pages: [`design/engine.md`](../design/engine.md) (joins, toggles) and [`design/distributed.md`](../design/distributed.md) (exchange, stages).

## When a merge join wins

- Both inputs already come sorted on the join key, so neither side is hashed or held: TPC-H lineitem by `l_orderkey` and orders by `o_orderkey` (q9, q18, q21 at SF100, where the orders build is 150M rows).
- The build is too large to hash in memory: a hash join spills (grace) and reads its partitions back, while sorted inputs stream.
- Distributed: reducers merge sorted runs from producers instead of building a hash table per bucket, and window and ORDER BY above get sorted input.

## Sortedness

- A source states its order only from metadata the writer recorded: Parquet `sorting_columns` on every row group (first column, ascending), with row-group ranges non-decreasing in part order. Footer min/max alone doesn't prove the rows inside a row group are sorted.
- `MorselOp` emits parts in part order, so filters and projections over a sorted scan keep the order.
- `MergeJoinOp` checks the key order of every batch it reads and fails the query on a violation, never returning wrong rows.

## PRs

1. **Local `MergeJoinOp`** (`merge_join`): inner, left, right, full, semi, anti; NULL keys never match (unmatched rows of outer sides are emitted); duplicate runs on both sides, a run spanning batches; residual and extra key equalities per pair. `TableSource.sortedOn(column)` from Parquet `sorting_columns`. Lowering picks it for an equi-join over integer or date keys when both inputs are sorted on the first key and the hash build is estimated larger than the spill threshold. The merge itself runs serially over parallel inputs.
2. **Parallel local merge join**: split both inputs into key ranges at row-group boundaries (part ranges), one merge per range. Then pick it for every sorted pair where it beats the hash join.
3. **Sort-based exchange writer**: each producer task writes its buckets' pages as sorted runs (Lean exchange model first if the page or spool layout changes); a distributed merge join consumes a k-way merge of the runs. The stage cutter picks it for large partitioned joins.
4. **Storage-partitioned joins**: both sides bucketed compatibly (Iceberg `bucket[N]` transforms with equal or dividing N, L-Store layouts) join bucket by bucket with no exchange, as Hive SMB and Spark SPJ do.
5. **Measure on the Sparks**: TPC-H SF10/SF100 q9, q18, q21 and TPC-DS q64, q72 on data written with `sorting_columns`, hash vs merge (one-JVM A/B of `merge_join`), local and on LocalCluster c2/c4. Record when merge join wins in the goal log.

## Gates

- `MergeJoinOpTest`: every kind against a hash join over random sorted inputs with NULL keys, duplicate runs, runs across batch boundaries, residuals, empty sides.
- `EngineOptimizerToggleTest` and `OptimizerOptionsTest` list `merge_join`; golden plans unchanged unless a TPC plan picks it.
- TPC-H 22 and TPC-DS 99 match DuckDB on LocalCluster c2/c4 with the toggle on.

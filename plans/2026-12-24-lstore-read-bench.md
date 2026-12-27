# Measure L-Store reads against plain Parquet

## Goals

- Know what a query pays for reading an L-Store table instead of the same Parquet files, and what delete files cost after keyed upserts, with commands anyone can repeat.
- Give the next change (faster reads of tables with delete files) its before numbers.

## Background

- Commits, opens, and expiry of L-Store are measured; reads aren't.
- A table without delete files (`LogTable`) is a Parquet file list planned from catalog statistics, so it should match a Parquet folder. A table with delete files (`DeletedLogTable`) has no statistics, no filters at the source, and one part per file, so one upsert slows every later read until a compaction.
- The user's bar (2026-12-24): TPC-H and TPC-DS SF10 totals within 5% of plain Parquet; at most 1.5 times the compacted table's time with 10% of the rows upserted.

## Design

Lane: Express. A benchmark only: no change to the engine, its formats, or its options.

- `engine-bench tpch|tpcds --lstore files` loads the tables into a database once, then runs each query on it and on its own data files read as a plain Parquet folder, alternating which goes first. The files are the same, so a difference comes from the catalog, the statistics, and planning.
- `--lstore source` compares with the original Parquet files instead, which adds the effect of how L-Store writes files.
- Neither side is told unique keys, since a plain folder has none.
- `engine-bench upserts` loads TPC-H `lineitem`, upserts a percentage of its rows picked by a hash of the key, and times a full scan, selective filters, a join, and an aggregation on the table with delete files, the same table compacted, and optionally the first with some optimizations off. It fails when their rows differ.
- The database can be on local disk or on an S3-compatible server; the added latency comes from a proxy outside the bench.
- Results are totals and per-query ratios over at least 5 interleaved rounds on one idle Spark. A query over the bar beyond the noise gets a cause, and a fix or an item.

## Alternatives and Why Not?

- **Compare with DuckDB only.** It shows the engine's gap, not L-Store's.
- **Two separate runs.** SF10 totals swing about 5% between runs, as much as the bar.

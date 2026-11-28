# Engine benches compare result contents with DuckDB

## Goals
- A bench claim that results match DuckDB rests on compared values, not on row counts.
- Off by default, with timings unchanged when off or on.

## Background
- The TSV, the log and the A/B report compare row counts only, and several notes read that as "rows match".
- The local harness of the 762bd319 baseline dumped rows and compared them in Python. Its dump ran inside the CPU, GC and allocation measurements, and its DuckDB dump warmed DuckDB before `duckdb_first_ms`.
- TPC-H q11's HAVING fraction is the SF1 constant, so q11 returns no rows at SF10 and SF100 and an equal result proves nothing.
- `WVLET_ENGINE_BENCH_ENGINE_ONLY` sets DuckDB's row count to the engine's, so it always "matched".

## Design
- Lane: Express (test and bench harness only, clear diagnosis; auto-merge authorized in the launch prompt).
- `WVLET_ENGINE_BENCH_CONTENTS=1`: each engine run (warm-up and timed, both A/B arms) is written to a file after its measurements end. DuckDB's rows are read, and the files compared, after the last query, so no reference rows sit on the heap during timed runs.
- Comparison: multiset of rows. DOUBLE/FLOAT columns: relative 1e-9 or absolute 1e-12; all other values exact (decimals by value, scale ignored; strings never read as numbers).
- Order: checked when the outermost query has ORDER BY. A different order passes as `match_ties` only when the sort-key sequences are equal; keys that aren't output columns give `order_unverified`, never a match.
- Both sides empty is `empty`, counted apart from matches. Any mismatch or comparison error fails the bench after its reports are written.
- Count-only fields are renamed to say so (`row_count_equal`, "row count only"); engine-only runs report no DuckDB count.
- q11's fraction is scaled by 1/SF where the bench loads the query; spec/tpch is unchanged. q11 timings at SF other than 1 are not comparable with earlier runs.
- Tests alter values, NULLs, row sets and order, and check each is caught.

## Alternatives and Why Not?
- Keep the Python comparator: not run by the bench or by CI, so it goes unused.
- Compare a digest: can't apply a float tolerance or show the differing row.

# The structure of the vector index

## Goals

- `apply nearest(...)` over an L-Store table with a vector index is at least 10 times faster than the exact scan, at mean recall@10 of at least 0.95.
- One immutable index segment per data file, as for the text index, so that an index is never stale.
- The structure is chosen by measurement, before a stored format exists.

## Background

- The engine's exact top 10 over 1M x 768 takes about 4.9 s on a DGX Spark. Most of it is reading the vectors: comparing floats that are already in memory takes 0.15 s on one thread.
- A query must search the segments of every data file, may keep only some rows by a filter, and may read the segments from object storage.
- The candidates are HNSW (a graph per file) and IVF (rows grouped into clusters) with a 1-bit code per dimension.

## Choice

IVF with 1-bit codes. Without a filter, both structures answer in 1 to 37 ms, far below the target of 0.49 s, so the choice rests on filters and on the costs around the search:

- **Filters:** at 1% and 0.1% of the rows, IVF takes 1 to 7 ms at any number of files. HNSW takes 9 to 486 ms, up to the target itself, since it walks through rows that the filter drops.
- **Building:** 13 to 36 s against 181 s at 10 files, and 7 to 9 s against 79 s at 100 files. At one file it depends on the size of the clusters: 31 s with 1000 rows per cluster and 192 s with 250, against 123 s.
- **Reading:** with the centroids in memory, a query of IVF without a filter reads 5 to 22 MB in two steps: the clusters, then the 8-bit vectors of the best candidates. HNSW reads 1,500 to 44,000 vectors at scattered places in 80 to 2,200 steps, each depending on the one before, so in practice it needs the whole 861 MB in memory.
- **Contract:** the clusters hold every row once. Visiting all of them and ranking every row exactly is the scan, so k rows come back whenever the scan has them. With a limit on the candidates, recall stays below 1 even when every cluster is visited (0.970 to 0.999 measured).

What it costs: without a filter and with everything in memory, HNSW is faster, 0.6 ms against 3.9 ms at one file and 3.2 ms against 8.2 ms at 10 files. They are equal at 100 files. At one file it is also faster with a filter that keeps 10%, 1.3 ms against 1.7 ms.

## Measurements

Fastest setting measured with recall@10 of at least 0.95, as mean latency (recall):

| Files | Rows kept | HNSW | IVF, 250 per cluster | IVF, 1000 per cluster |
| --- | --- | --- | --- | --- |
| 1 | all | 0.64 ms (0.962) | 4.81 ms (0.966) | 3.91 ms (0.954) |
| 1 | 10% | 1.28 ms (0.963) | 1.99 ms (0.957) | 1.71 ms (0.965) |
| 1 | 1% | 9.08 ms (0.985) | 2.00 ms (0.955) | 1.23 ms (0.971) |
| 1 | 0.1% | 36.08 ms (0.966) | 5.72 ms (0.991) | 2.09 ms (0.987) |
| 10 | all | 3.21 ms (0.967) | 8.97 ms (0.962) | 8.23 ms (0.955) |
| 10 | 10% | 6.35 ms (0.981) | 3.24 ms (0.959) | 3.38 ms (0.968) |
| 10 | 1% | 41.28 ms (0.998) | 3.28 ms (0.964) | 3.16 ms (0.987) |
| 10 | 0.1% | 216.38 ms (1.000) | 5.99 ms (0.982) | 2.40 ms (0.973) |
| 100 | all | 17.42 ms (0.981) | 17.69 ms (0.952) | 36.46 ms (0.985) |
| 100 | 10% | 54.04 ms (0.998) | 5.77 ms (0.952) | not measured |
| 100 | 1% | 242.36 ms (1.000) | 6.84 ms (0.977) | not measured |
| 100 | 0.1% | 485.58 ms (1.000) | 5.92 ms (0.962) | not measured |

Building, without the 8 s that rotating and rounding all vectors took for either structure:

| Files | Build, HNSW | Build, IVF 250 | Build, IVF 1000 |
| --- | --- | --- | --- |
| 1 | 123 s | 192 s | 31 s |
| 10 | 181 s | 36 s | 13 s |
| 100 | 79 s | 9 s | 7 s |

- Size: IVF 841 to 850 MB (codes 106, 8-bit vectors 731, centroids 2 to 11), HNSW 861 MB (graph 130, 8-bit vectors 731). The float vectors are 2,927 MB. Sizes on this page are in MiB.
- Read per query without a filter, at the settings above: 5.3 MB in 149 to 249 ranges at one file, 11 MB in 199 to 449 at 10 files, and 22 MB in 830 at 100 files with 250 rows per cluster. 50 to 100 of the ranges are candidates. The centroids aren't counted. Selective filters needed more clusters, up to 52 MB in 2,100 ranges.
- Baselines on one thread: float scan 145 to 149 ms, 8-bit scan 192 to 196 ms with recall 1.0, and an 8-bit scan of only the rows a filter keeps 31 to 35, 2.1 to 2.4, and 0.25 ms at 10%, 1%, and 0.1%.

How it was measured:

- 999,000 rows and 1,000 other rows as queries, from `Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M` (MIT, revision `4a9731217921bc476a0f03544f11f22ae4903fa5`), cut to 768 dimensions and normalized again. The dataset stays on the benchmark machine.
- A Java prototype outside the engine, on one DGX Spark that ran nothing else, with one thread to search. Each setting ran once. One file was built by 20 threads together, and many files by one thread each, so 10 files kept only 10 threads busy.
- HNSW: M = 16, efConstruction = 200, ef from 10. IVF: 0.5% to 100% of the clusters visited, and 50 to 200 candidates ranked again.
- Everything was in memory. Reading the final candidates' floats from Parquet isn't included.

Not measured:

- Cold latency. The bytes and ranges above are counts, not times.
- Filters at 100 files with 1000 rows per cluster: the run reached its time limit of 30 minutes. That size already lost to 250 without a filter.

## Design

- A segment holds the centroids, and per cluster the row numbers, 1-bit codes with their correction terms, and 8-bit vectors.
- The vectors are turned by a fixed rotation. A code holds the signs of a row's difference from its centroid, and the query is compared by counting bits.
- **The clusters of all files compete together.** A file without a near cluster isn't read beyond its centroids.
- The best candidates by code are ranked by the 8-bit vectors, and the best of those by the exact distance to the stored floats. The distances in the result are always exact.
- Rows deleted later and rows that a filter drops are skipped before the candidates are counted. When fewer than k rows remain, more clusters are visited, up to all of them.
- When a filter keeps few rows, comparing just those rows is the fastest and exact: 0.25 ms at 0.1% in memory. At 1% the clusters are about as fast.
- A file gets about as many clusters as the square root of its rows. This is a guess between the two sizes measured: 1000 rows per cluster won at 1M rows per file, 250 won without a filter at 10K, and they were close at 100K. The benchmark of the finished index checks it.
- More files need a larger share of clusters for the same recall: 5% at one file, 10% at 10, and 20% at 100 with 250 rows per cluster. Filters need more too, 10% to 50%, which costs little as dropped rows aren't compared. The default therefore depends on the segments and on how many rows pass, not on one fixed share.
- The lifecycle is the one that text indexes use (#3779). The column stays a list of doubles.

## Alternatives and Why Not?

- HNSW: above. A scan of the kept rows would repair its selective filters, but not its build time or its reads.
- Both structures: two stored formats to keep right, for a few milliseconds of a query that also reads rows from Parquet.
- One index for the whole table: every append would have to change it, so it could be stale.
- Only 8-bit vectors, scanned: recall 1.0, but 731 MB read per query.
- Codes only, without 8-bit vectors: a segment of about 110 MB, but the 50 to 200 candidates would be read from Parquet. Worth measuring once rows can be read by position.

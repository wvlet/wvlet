# Read globs and Iceberg tables on https and S3 by row groups, one version per file

## Goals

- `from 's3://bucket/sales/*.parquet'` and Iceberg tables on https and S3 scan their files' row groups in parallel, as local folders and tables do, instead of one thread reading one stream.
- Each data file is read at one version for the whole query. A file that changes mid-query fails the query, so a result never mixes two versions.
- An Iceberg filter on partition values or manifest statistics skips files before their footers are requested. The done-when of the object-store item needs this.
- A cancelled query stops all of its requests within about 20 ms, including those on uni's prefetch threads.
- PR 2 of `plans/2026-11-29-engine-object-store-reads.md`. Small reads (PR 3), gs/az, writes, and the SF1 bench over MinIO are not in it.

## Background

Checked against main 99c8a9898:

- **1. S3 globs:** still one thread. `ParquetFolder.mayReadAsFiles` is false for every `://` path, so the scan is one `ds.readBatches` stream through uni. S3 data files go straight to the store, not through a pinned `RemoteFile`.
- **2. Iceberg data files:** also one stream, on https and S3. On https (#2772 `WebStore`), data files are pinned. On S3 (`Snapshot`), only listings and `metadata/` files are pinned. Data files aren't.
- **3. Manifest pruning:** uni's `selectFiles` already prunes files by partition values and manifest statistics, and `DatasetFiles.scanSplits` uses it for local tables. Remote tables never reach `DatasetFiles`. On the single stream, uni prunes by the filter too, but it reads every selected file's footer up front (#2772 known limit).
- **4. Cancel:** data and listing reads on S3 go through `GuardedStore` → `RemoteCall.run`. But uni's prefetch threads (footers, manifests) carry no `QueryToken`, so a cancel doesn't reach a request in flight on them. It ends only when the request does.
- **5. Browser:** the playground reads https Iceberg tables today (#2743): `HeldTable` downloads every file of the table with the async reader before the query (64 MB and 1,000 files per table; needs CORS). Missing: S3, pruning before the download (every file is downloaded, also those a filter skips), and range reads. Range reads need either async engine scans or worker-side synchronous reads, which GitHub Pages can't enable (no COOP/COEP headers). This PR doesn't change the browser path; the PR description records the gap.
- Local folders and tables have two file-by-file paths. `ParquetFolder` reads one part per row group and opens every file's footer when the folder opens. `DatasetFiles` takes its statistics from the manifests and reads one part per file through uni, which applies deletes.

## Design

Lane: Standard. Remote reads are a security boundary (always-gate). The user's brief also reserves the merge decision.

- **User flow:** nothing new to type. The same queries return the same rows faster on many-file globs and tables. `explain` shows a parallel scan. A file that changes during the query is an error naming it, with no credentials or query string. Cancel returns at once.
- **One snapshot, one pin per file, per query:** the folder's listing comes from the source's own per-query `RemoteTable`. Today a listing opens a second one. The table keeps one `RemoteFile` per data file: a strong ETag with `If-Match` on S3, and the existing checks on https. That pin's size and ETag must match the listing's, so a file replaced between LIST and HEAD fails the query. Row-group parts and uni's reads through the table's store, used for deletes, share that pin. The S3 `Snapshot` routes data reads through it instead of straight to the store.
- **Iceberg (https and S3) → `DatasetFiles` with row-group parts:** planning statistics come from the manifests, with no footers. When splits are made, `selectFiles` prunes by partition values and statistics. Then only the selected files' footers are read. Each file that reads as a plain file (no deletes) becomes one part per row group that its statistics don't skip. A file with deletes stays one part through uni, as now. The scan is split whenever there is more than one part, so a one-file table splits too. Every part of a file carries the file's bucket id, so bucket joins (#3001, #3006) still pair parts. Local tables are unchanged.
- **S3 globs → `ParquetFolder` over pinned per-file sources:** a glob has no manifests, so its footers are opened in parallel when the query first lists it. Today `ParquetFolder.open` opens them one by one. Footers are cached by path, size, and strong ETag, so a repeated query reads none. Hive-style `key=value` folders give string partition keys, as remote datasets do today. Typing them as integer or date keys is a follow-up.
- **Footer reads:** they run in parallel (at most 16 at a time) through `RemoteCall`, from the thread that makes the splits. That thread runs under the query's token. Footers are memoized in the query's `RemoteTable`, so `scanSplits` and `bucketSplits` read each footer once, also on https files that have weak ETags.
- **Per query, never rechecked:** a remote folder is listed once per query. The 1-second folder recheck stays for local folders only.
- **Cancel:** the table's store takes the `QueryToken` of the thread that calls into uni and runs requests on uni's prefetch threads under that token. A cancel then reaches them too, without relying on when the table was first opened.
- **Policy unchanged:** every data file, footer, and redirect still passes `RemoteAccess.check` when it is opened. Credentials come from the AWS default chain only.
- **Toggle `remote_file_scans`** (on): off restores today's single stream, for A/B tests and as a way back. `forQuery` / `Planner.pinned` pass it to the per-query source, and it is listed in `OptimizerOptionsTest`. Local plans don't change.
- **Tests** run against `RangeServer` and its S3 mode:
  - Rows equal to the local files for globs and partitioned Iceberg, with more than one part, also for a one-file table.
  - Files that a partition filter rejects get no request.
  - A file replaced mid-query, or between LIST and HEAD, fails the query.
  - A stalled data read and a stalled manifest on a prefetch thread both cancel quickly.
  - A bucketed remote Iceberg join, and policy refusals.
  - JVM only, with JS and Native compiled. `design/engine.md`'s remote-files section is updated.

## Alternatives and Why Not?

- **Iceberg through `ParquetFolder`, as local tables are:** it opens every file's footer before any pruning. A remote table of 1,000 files costs 1,000 requests to plan.
- **Ask uni to split a dataset into row groups:** the engine already has both paths, and a uni change would delay the 2026-12-14 demo.
- **One part per file for Iceberg (plain `DatasetFiles`):** fewer requests, but a table with a few large files, the common shape, gets no parallelism.

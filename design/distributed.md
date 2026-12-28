# Distributed execution

Distributed execution runs one query over a coordinator and many workers. This page holds its contracts: serializable plan fragments, exchange files and operators, the in-JVM cluster, adaptive re-planning, multi-process workers, and durable mode. A PR that changes a contract revises its bullet here.

- A worker is the existing `WvletEngine`. A task runs one stage fragment over one slice of input on the morsel engine, with its spilling, runtime filters, and memory limits. There is no second execution engine.
- The coordinator owns the plan as a DAG of stages, cut from the `RuntimePlan` at exchange points, and re-plans stages that have not read any input (see [Re-planning](#re-planning)).
- Exchanges stream from worker to worker by default. Materialization is a property of an exchange (its [durability level](#durability-levels)), not of the schedule: a stage-by-stage schedule is only for jobs larger than the cluster.
- A query runs on the local engine unless its pruned input passes a size threshold and the cluster is expected to finish it sooner (see [Mode selection](#mode-selection)), or it is raced against a local run. Constructs the distributed planner doesn't support keep the whole query on one node.

## Plan fragments

The coordinator ships each task a serialized `RuntimePlan` fragment, never SQL text, so retries and re-planning decisions run exactly as planned. The codec covers:

- The `RuntimePlan` nodes of one stage, with exchange sources and sinks as leaves and roots.
- Expressions without closures: every `RowFn` / `KeyedFn` is a function name in a registry plus typed arguments. Constants carry their type (`Const.value: Any` alone does not round-trip).
  - Each `RowFn` carries an `FnRef` (`expr/FnRef.scala`), outside its equality, hash, and `ExprId`: `Scalar(name, args, index)` replays `ScalarFunctions.lookup`, and `Named(entry, params)` makes the function from a `RowFns` entry. `FnRef.resolve` gives the same behavior, `KeyedFn` key, element type, and volatility.
  - `Named` params are strings, numbers, booleans, `PType`, `Interval`, sequences of them, tuple-IN row values, and, for lambda entries (`expr/LambdaFns.scala`), the lambda body bound as a `VExpr`.
  - `Opaque(kind)` marks a function no entry makes. The only kind is `dynamic_lambda`: a lambda over a list whose element type is unknown at plan time (a column's list) binds its body on first use per element type, so a fragment holding one stays on one node.
  - Gate: `EngineFnRefRebindTest` runs spec/basic, TPC-H, TPC-DS, and lambda queries with every function re-made from its reference (`RebindAccelerator`, a test `PlanAccelerator`), and fails on an opaque kind outside its list, which only shrinks.
- Source descriptors in place of live objects: a Parquet file with its row-group range, an Iceberg data file with its delete files and snapshot id, an L-Store table version with its files, an exchange input (`SourceDescriptor.Exchange`: the producer stage, the mode, the column types, and the merge key column or -1), and a bucketed scan (`SourceDescriptor.Bucketed`: a source descriptor, its bucket column, and its bucket count, which the worker checks against the table it reopens; codec version 3). No `TableSource`, `SharedCTE`, or `ScanSplits` closure is serialized.
  - A source gives its values as `TableSource.descriptor` (`catalog/SourceDescriptor.scala`), and `SourceDescriptor.open` re-opens a source over the same data, with absolute paths, so a worker may run in another directory: a local Parquet file, folder, glob, Iceberg table, or fixed file list with the `ParquetSource` flags that decide how it is read; a local JSON or CSV file; a `tpch` / `tpcds` table at a scale factor. A source has none when a path doesn't identify its data: in-memory tables (`MemTable`, information_schema), downloaded or held files, remote files whose version isn't pinned, a warehouse table (`ManagedTable`) that isn't pinned, and the single-file parts a copy-on-write statement reads (`LogPart`, `MappedLogPart`). A fragment that scans one runs where the source is.
  - An L-Store table is described by the files of the version the query planned with (`SourceDescriptor.LStore`, `catalog/lstore/LogTableFiles.scala`; `distributed_lstore_tables`, on; codec version 6): each data file's catalog entry (size, rows, null counts, and integer and date bounds), whether it is read by column id, and the delete files that apply to it with their key columns. An MPC1 file outside the database also carries the columns it was added with, and every worker must reach its path. A table without files, or whose files the catalog prunes away, is `EmptyLStore`.
    - Workers never open the catalog, so a commit, compaction, or `alter table` after planning changes nothing they read, and a transaction block's staged files are read like committed ones. The coordinator has already pruned the files and chosen each file's delete files.
    - Each worker checks the size of every file it was given before its first read, once per query; on an object store, the reads of the file do (`log_footer_index_reads`, [engine](engine.md)). A file that is missing (expired) or has another size fails the query with `CORRUPTED_DATA_FILE`, without a retry. A replacement of the same size isn't detected, nor on an object store a longer one; L-Store never reuses a data file's path.
    - For a database on an object store, the descriptor also says its root and how to reach it (`ObjectDatabase`): the region and endpoint the server resolved, path-style or anonymous access, and the AWS profile's name, or the service URL for GCS and Azure. It never holds credentials: a worker signs with its own AWS environment and profiles, or the GCS or Azure default chain, and its own `RemoteAccess` policy applies.
    - Not described: `changes(...)` tables, and the net-change tables of incremental builds that show rows a delete file toggled.
    - `InputSize` sizes a `LogTable` from its catalog's row counts, so choosing a mode opens no footer. A table with delete files counts the rows they hide too, an upper bound; with `lstore_delete_file_scans` or `log_catalog_pruning` off, `auto` sizes it from its footers or counts it as unsized.
    - Gate: `ClusterLogTablesTest` (round trip, changes and lost files after planning, TPC-H), TPC-H from L-Store tables on worker processes in `MultiProcessClusterTest`, and the same from a real S3 API in `S3CompatibleClusterTest` (the CI job "L-Store on S3").
  - A Parquet file on https or S3, a glob on S3, or an Iceberg table on either, is described by the versions the query planned with (`SourceDescriptor.RemoteParquet`; `distributed_remote_files`, on; codec version 8): a single file's size, ETag, and modification time, or what the query listed of the glob, each file with its strong ETag, with the S3 settings the server resolved.
    - A worker opens it with no HEAD and no listing, and every read asks for the version (`If-Match`, and the answer's ETag, time, and total size are checked). A file replaced during a query fails it, also by one of the same size, and a file added to a glob isn't read. The descriptor carries the server's `--allow-remote` prefixes, which a worker checks each file and redirect against.
    - An Iceberg table is described by its `RemoteTableVersion`: the metadata file the query read, so a worker reads neither the version hint nor a listing and never a later snapshot; the SHA-256 of each metadata, manifest, and delete file read whole; and the versions of the files the server had pinned (delete files on S3 among them). A worker reads the manifests itself, and fails the query when a digest or version differs. The other data files are checked by the size their manifest gives, and by ETag within each worker, so a data file overwritten by one of the same size could go unseen between workers. Iceberg writers never reuse a data file's path.
    - Kept on the server: a file whose server sends neither an ETag nor a modification time, a glob on GCS or Azure or with `remote_file_scans` off (uni reads it as one stream), Iceberg tables on GCS and Azure, and remote CSV and JSON files.
    - Gate: `ClusterRemoteFilesTest`, `ClusterRemoteIcebergTest`, and TPC-H from Parquet files, and from Iceberg tables with delete files, on a real S3 API on worker processes in `S3CompatibleClusterTest`.
  - A Parquet file, folder, glob, file list, or Iceberg table on a local or shared file system is described by the versions the query planned with (`SourceDescriptor.Parquet.versions`, `catalog/LocalSnapshot.scala`; `distributed_local_versions`, on; codec version 9): the size and modification time of every file it may read, taken before planning reads any of them.
    - The planner pins each path once per query (`Planner.pinned`), so every stage, estimate, and footer read of the query, and a part of it that runs on the server, uses one version. Two paths that name one file at two versions fail the query (CSV and JSON files are read at the first one's version), but a path through a symbolic link or `..` isn't matched with another path to its file.
    - A worker lists nothing. It opens the files the descriptor names, so a file added after planning isn't read, and an Iceberg table opens at the metadata file the server read, so a later commit isn't read either.
    - Every read of a file, uni's included, is followed by a check that the file still has its version, and only then returns: checking before a read would miss a change during it. A mismatch fails the query without a retry. A new read site in `ParquetSource` must go through `reading`, and one through uni's dataset reader through the snapshot's `ObjectStore`.
    - Versions are compared across hosts, so hosts that hold separate copies of the files need modification times equal to the millisecond (`rsync -a`, `cp -p`). A worker can't tell another copy from a file changed after planning, so the error gives both versions and names both causes. A rewrite that keeps both the size and the modification time isn't detected.
    - Kept on the server: tables that uni reads from a file system but not from an object store, which are Iceberg tables with files outside their location and Delta tables that list `file:` URIs; and folders (Delta tables and the base folders of globs too) that hold links to other folders, whose files uni reads but the snapshot's listing doesn't enter.
    - A table of an Iceberg warehouse (`distributed_warehouse_tables`, on) is pinned as its folder is: the query reads a plain `ParquetSource` at the metadata file, with the unique keys that the table declares there, so the descriptor holds no more than for a path. `ManagedTable.read`, from which a write checks for conflicts, is taken before the pin, so a commit in between is a conflict and never a lost update.
    - A worker that doesn't have an Iceberg table's metadata file fails its task with `TableFolderMissing` (`TaskFailure.NoTableFolder`). The query runs again without that worker, and if another worker doesn't have the file either, but the server does and no row was returned yet, `MovableQuery` plans the query again without the cluster, at the snapshots of that time. So a query on a warehouse that only the server sees still works, and one on a table dropped meanwhile fails. The rows of a write are then written by the coordinator. A resumed query has no text to plan, so it fails. The cluster remembers the table's folder for 10 minutes (`HiddenTables`), in which queries on it are planned for the local engine at once. When a query runs several distributed queries, the first hidden table stops the others (`ClusterParts`), unless a row was returned already. Gate: `ClusterWarehouseTablesTest`.
    - A source of the catalog keeps the last version it pinned, with its footers and estimates, and the next query reuses it when a new listing shows the same files at the same versions, unless one was written less than 10 s before it was pinned.
    - A CSV or JSON file carries its size and modification time in `SourceDescriptor.Csv` and `Json` (codec version 10), and whether to read it in parts (version 13 for CSV, 14 for JSON), checked after each read (`TextSource.reading`, `TextInput.ofFile`). A CSV or JSON Lines file larger than `CsvLayout.PartBytes` splits into parts that tasks share, as row groups are; the descriptor carries the parts and the column types that the server found (version 15), so a worker reads only its tasks' parts of a plain file, and inflates a gzipped one once (once per task when the file was written less than 10 s before). A path that isn't a regular file, such as a pipe, stays on the server.
    - Gate: `ClusterLocalFilesTest` (each planned file overwritten, deleted, and replaced; files and commits added; a change in the middle of a scan), and TPC-H on worker processes in `MultiProcessClusterTest`.
  - With `distributed_shared_task_sources` (on), a worker re-opens each Parquet or L-Store descriptor once per query and shares the source with that query's tasks (`distributed/SharedSources.scala`, dropped when the query ends, at most 64 kept): the first task lists the folder and reads its footers and statistics while the others wait, so they are read once per worker and query instead of once per task. Sharing stops at the query, since another process's writes don't reach a worker's sources. Without it, each of a worker's tasks read all of TPC-H SF1000 lineitem's 500 footers twice before its first row (uni's dataset schema, then the per-file sources, whose footer cache keeps 256 files), about 5 s per stage that didn't shrink with workers. Two Sparks, on/off (two rounds, same rows): q6 10.0/12.9 s, q14 15.1/17.5 s, q1 18.7/20.5 s, q3 52.8/56.1 s. Sharing a source across queries too gave q6 7.2 s, but a worker can't see another process's writes; that was before the coordinator pinned the files it planned with. Gate: `SharedSourcesTest`.
  - With `parallel_folder_footers` (on), opening a Parquet folder parses its files' footers on the engine's task pool before checking that they share one schema, and a folder's row estimate reads them in parallel too (`ParquetFolder.open`). Without it, the first task of a scan parsed TPC-H SF1000 lineitem's 500 footers one by one, about 4–5 s, while the worker's other tasks waited on the shared source. Gate: `SharedScanSplitsTest`.
  - With `distributed_shared_scan_splits` (on), a shared folder of plain Parquet files also selects each scan's row groups once (memoized by its `ScanSpec`, `ParquetFolder.sharedPlanning`), reading its files' footers in parallel, as do its planning statistics; each task then takes its share of the same parts. Without it, every task selects row groups over all 500 lineitem files in turn before taking a twentieth of them, and the slots wait on the one that reads the folder's statistics: about 3 s at the start of every SF1000 scan stage, the same on one and two hosts, so q1 scaled 1.45x. The memo lives in the shared folder, so it ends with the query like the source. Gate: `SharedScanSplitsTest`.
  - `ScanSplits` and `ScanSpec` (with its `TaskRunner`) are made when a worker lowers its fragment, not held by `RuntimePlan`.
  - Gate: `EngineFnRefRebindTest` also opens every scanned source again from its descriptor, checks that it gives the same descriptor and schema, runs the query against DuckDB, and fails on a source class without one outside `inMemorySources`, which only shrinks.
- The settings that change results or plans: optimizer toggles, the session time zone, memory limits.
- The codec (`distributed/FragmentCodec.scala`, `FragmentWriter`, `FragmentReader`) writes a magic number and `FragmentCodec.Version`, then the plan tree: nodes and expressions by tag, types (`PType`, decimals with precision and scale), columns, constants and `InList` values as `SpillValues` (each value with its class), `Values` rows and `Materialized` vectors as `SpillBlocks` with their vector types, Parquet row-group filters (dates and timestamps as `java.time` values), `FnRef`s (decoding re-makes the function), source descriptors (decoding re-opens the source), and the flags that choose how an expression evaluates (`CastExpr.textBytes`, `InList.substringRegions` and `InList.asciiBytes`; since codec version 4). A row function's kernel (`Utf8Kernel`, `SubstringKernel`, `AsciiByteReaders`) is not encoded: decoding re-makes the function from its `FnRef`, and the worker's lowering sets the kernel again under its own toggles. Registry params keep `List` and `IndexedSeq` apart, since entries cast to them.
  - What can't leave its process is a reference into `LocalObjects`: a source without a descriptor, a `CTERef`'s `SharedCTE`, an `Opaque` function, a key-set filter (`ParquetFilter.In`), and an expression kind the codec doesn't know. `LocalObjects.none`, for a fragment bound to another process, rejects them. A stage cut reads a `CTERef` as its CTE's stage or as its body inlined (see [Stages](#stages)), so a cut plan holds none.
  - Not encoded yet: the settings above. An exchange input decodes to an `ExchangeInput` placeholder, which a worker binds to its task's buckets (`TaskBinder`); a stage's output partitioning and its task's buckets travel with the task, not in the fragment.
  - Gate: `EngineFnRefRebindTest` runs every plan of spec/basic, TPC-H and TPC-DS decoded from its fragment (in the same process, with a `LocalObjects.table()`), checks that it explains identically, and matches DuckDB; local references may only be of the kinds in `localKinds` (in-memory sources, shared CTEs, dynamic lambdas), which only shrinks. `FragmentCodecTest` (JVM and JS) checks each expression kind, byte-identical re-encoding, version rejection, and that a worker-bound fragment rejects local objects.

Coordinator and workers run the same build: a fragment carries the codec version, and a worker rejects another version. A fragment round-trips when its decoded plan explains identically to the original; the gate is a round-trip test over every spec and TPC query.

## Stages

`StageCutter` cuts a `RuntimePlan` into a `StagePlan`, producers before consumers, at exchange points. Each stage's plan reads its inputs through `ExchangeInput` scans and writes its rows into one `ExchangePartitioning` (hash on key columns, broadcast, or gather); the root stage gathers into the coordinator.

- Rows are hashed by key below aggregations, DISTINCT, partitioned windows (the keys every call partitions by), set operations, and hash and ASOF joins, so a task sees every row of its keys. Keys that aren't output columns are computed in the producer stage. Hash buckets are a power of two, at least the consumer's task count; consumer task j of T reads buckets b with b % T = j.
- A join whose output is per left row (inner, left, semi, anti, cross) may broadcast its right input instead and keep its left input in its stage. With `distributed_broadcast_left` (on by default), a join on keys whose output is per right row (inner, right, right semi, right anti) and that builds on its left input (`Join.buildLeft`) may broadcast that input and keep its right input in its stage (TPC-H q21's supplier ⋈ lineitem); with `distributed_verified_broadcast`, past `broadcastRows` only through the coordinator's check (`distributed_verified_broadcast_left`, below). A join never broadcasts the input whose unmatched rows it emits (a FULL join neither): every task would emit them. The input to broadcast is small when its estimated rows are at most `broadcastRows`; with `distributed_filtered_broadcast`, the estimate is after its filters and joins (`Stats.buildRows`, not the source's rows), and an input also broadcasts when its estimated bytes times the consumer's task count (each task reads it whole) are at most `broadcastBytes` (1 GiB). Broadcast candidates for D4's switch use the same estimate.
- Sorts, limits, samples, windows without a common partition key, keyless aggregations, graph operators, and other joins gather their input into one task.
- A stage whose rows can be in any task runs `tasks` tasks; one that must run in one task (a keyless aggregation, which emits a row over no input) runs one. A leaf's slice: a scan's parts (row groups) whose index modulo the task count is the task (`SlicedSource`), VALUES and gathered inputs in task 0 only. Only operators that emit nothing over no input may sit above a task-0 leaf in a stage of several tasks.
- `nearest` runs in the tasks of its scan, and one task ranks what they return (`distributed_partial_limits`). With `distributed_nearest_vector_index`, when the L-Store table declares an index for the search (`IndexedNearest.hasIndex`), `TaskBinder` gives each task whole files of about as many rows (`SegmentLookup.filesOfTask`), since a segment numbers the rows of a file, and the task's engine searches their segments.
  - The cut reads only the declaration, which the fragment carries (`LogTableFiles.indexes`), so that all tasks divide the files alike. Each task looks for the segments itself and scans the files that lack one.
  - Segments can appear or go between two attempts of a task, so such a stage must not be replayable.
  - A file is never split between tasks then, so a table of few files uses few workers, also when its segments aren't built yet.
  - `VectorSegments.lean` (`searchTasks_mem`, `searchTasks_length`, `searchTasks_all_eq_scan`) carries the rules of the local search over to the tasks. `VectorIndexClusterTest` checks them over random histories.
- A stage is replayable when it is only scans, VALUES, filters, projections, unnests, and unions without volatile functions. Aggregations and joins are not, until their output order is shown to be deterministic.
- Optional choices are toggles: `distributed_broadcast_joins` (below an estimated row count), `distributed_filtered_broadcast` (the estimate and byte limit above), `distributed_partial_aggregation` (count, sum, min, max, bool_and/or, any_value, and avg as a sum and a count, also run in the producer tasks; an avg of integers sums doubles, as locally, since their sum may overflow), `distributed_partial_limits` (LIMIT and top-N also run in the producer tasks), `distributed_nearest_vector_index` (above), `distributed_distinct_aggs` (an aggregation without keys whose DISTINCT calls share their arguments groups by those arguments first, with partial aggregation, and aggregates the groups, as `DistinctAggSplit` does locally; when another call has no partial form, one task still reads every row), `distributed_shared_stages` (below), and `distributed_exchange_column_pruning` (after shared CTEs are inlined, the plan is pruned again with union inputs and join outputs narrowed to the columns read above them, so an exchange carries only what its consumer reads; the local engine prunes CTE bodies and unions only when lowering).
- A shared CTE (grouping-set partials are one too) that is read more than once, and whose body does more than read scans, is one stage that every reader reads (`distributed_shared_stages`); otherwise each reader inlines the body. The stage's body is planned for its readers as the local engine plans a shared CTE (`distributed_cte_reader_filters`): it keeps the rows that all readers' filters agree on, and only distinct rows where no reader counts duplicates. A shared stage whose rows are spread over tasks is hashed by all its columns until a reader hashes it by others: the first such reader fixes its keys and reads it directly, as do broadcast and gather readers (a gather reads every bucket into task 0). Any other reader reads its buckets as spread rows and exchanges them again. A stage reads each producer once: a second read in the same stage reads a copy stage written the same way, so a consumer task's id names one read.
- Merge joins (`ClusterOptions.mergeJoins`, off by default, and `distributed_merge_join`): a partitioned join that the local engine would merge (both inputs sorted sources on an integer or date key pair, and a build estimated at least `OptimizerOptions.mergeJoinMinBuildRows` rows; `MergeJoins.key`) hashes both inputs as usual, with each `ExchangeInput` marked with its merge key. A producer task emits its rows in key order, so each (producer task, bucket) stream is sorted, and a consumer task's `ExchangeSource` reads all its streams at once, merged by the key (`SortSpill.Merge`, one `ExchangeReader` per stream with a share of the fetch bytes, a producer task's final acknowledgement sent after its last stream ends). `TableSource.mergeOrdered` tells the consumer's `MergeJoins.key` to merge at any size. With `distributed_sort_merge_join`, a partitioned join on column keys whose build is estimated at least `ClusterOptions.sortMergeRows` rows merges over unsorted inputs too: the producer fragment ends in a `Sort` on the key (spilling sorted runs). `sortMergeRows` is infinite by default: at TPC-H SF100 on 2 workers x 10 slots, sorting the exchanges of builds from 100M rows made q21 2.1x and q4 1.6x the hash joins' time, and won nowhere. Pages, sequence numbers and the pull protocol are unchanged; only the order of rows within a stream and the consumer's read order differ, so a sorted-source producer stays replayable (parallel scans emit their parts in order), and a sorting one is not, like any stage with a sort. A merged input is never a broadcast candidate. Off by default: on TPC-H SF100 with lineitem and orders sorted by order key (2 workers x 10 slots, 64 buckets), merging made q12 2.05x, q4 1.2x and q3 1.08x the hash joins' time and q9, q10, q18 and q21 even; a consumer merges about 60 streams per input row by row, where a hash join reads them in turn. Gates: `LocalClusterMergeJoinTest`, and the `tpch-merge` (2 tasks) and `tpcds-merge` (4 tasks) suites of `LocalClusterConformanceTest`, which merge every partitioned join on column keys.
- Bucket joins (`distributed_bucket_join`, on by default): a join whose two inputs read a join key pair of the same type from tables with Iceberg `bucket[N]` partitions of those columns with the same N (`TableSource.bucketCount`, from uni's `ParquetDataset.bucketCounts`) has no exchange. `StageCutter` wraps both scans in a `BucketedSource`, whose scan parts carry their file's bucket (`ScanSplits.buckets`, from each Iceberg data file's partition record), and `SlicedSource` gives task j the parts whose bucket modulo the task count is j, and the parts of NULL keys (bucket -1) to task 0, never cutting them into chunks. Both inputs of a key's rows are then read by one task, for every join kind. A key is traced to its scan through filters and projections that keep it and, with `distributed_bucket_join_chains` (on by default), through joins whose other input is a bucket join's or broadcast (to the left input of a join per left row, or the right input of one per right row): such a fragment holds each row in the task of its key's bucket, so a chain of joins on one bucket key (lineitem ⋈ orders, then semi and anti joins with lineitem, the shape of TPC-H q21) is one stage. A scan already read by bucket joins again only by the same column and N; one under a hashed or gathered input never does. A chain stops at a partitioned join with a table that isn't bucketed alike: at TPC-H SF100, q3 and q10 join orders to customer through a hash exchange first. `ClusterStats.bucketJoins` counts the joins with a bucketed scan in both inputs, and `engine-bench dist` reports them per query. Gates: `LocalClusterBucketJoinTest` (2, 3 and 8 tasks over 8 buckets, inner and outer joins, both Iceberg read paths, different bucket counts exchanging as before, and chains through broadcast, semi/anti and outer joins), and the `tpch-bucketed-c2`/`-c4` suites of `LocalClusterConformanceTest` (lineitem and orders bucketed on the order key, part and partsupp on the part key). On TPC-H SF100 with lineitem and orders in 64 buckets of the order key (spark1, 2 workers x 10 slots, mean of 2 alternating rounds), bucket joins take 0.69x the hash joins' time on q4 and 0.92x on q12, where the lineitem-orders join reads both scans.
- Tests: `StageCutterTest` (shapes and toggles).

## Exchange data

- A page is a header plus a `SpillBlocks` payload of engine vectors. The header holds a magic number, the codec version, query, stage, producer task, bucket, sequence number, row count, payload length, and a CRC32C of those fields and the payload, so a damaged key fails like a damaged row. A reader rejects a page whose checksum or version doesn't match (`ExchangePage`, `CORRUPTED_EXCHANGE_PAGE`). Arrow appears only at user-facing boundaries.
- Each producer task partitions its rows into B virtual buckets, fixed when the producer stage is planned. Consumers read sets of buckets, so the coordinator can map buckets to consumers late (see [Re-planning](#re-planning)).
- Sequence numbers count pages per (producer task, bucket) from 0 without gaps.
- A spool is one data file per attempt plus a bucket offset index (bucket, seq, offset, length for each page), never a file per bucket. Coordinator metadata and object counts stay O(producers + consumers). On an object store the file is a series of immutable segment objects, and the index the commit writes lists each page's segment. Under `none` the spool holds only overflow pages and is released by acks, so its index is never a recovery point.
- Attempt output lives under `<query>/<stage>/<task>/<attempt>/`. Only the commit marker is shared by attempts (see [Commit](#task-commit)).
- `ExchangeSink` copies each routed row once, into its bucket's page arrays (`BucketRows`, reused page after page). A batch of at least 65,536 rows (`BucketRows.ScatterRows`) is copied a column at a time across buckets (`distributed_exchange_scatter`): each column is read once in row order and written to every bucket's page, instead of once per bucket. The pages are the bytes the per-bucket copy writes (test: `ExchangeBufferTest`). Smaller batches, and runs cut short by a full page, keep the per-bucket copy. That copy reads a short row range, which is already cache-friendly, and gathering a small deferred batch first costs more than it saves. Then `ExchangePage.encode` writes the header and the `SpillBlocks` payload into one array. CRC32C is the JDK's hardware-assisted `java.util.zip.CRC32C` on the JVM and plain Scala on JS and Native (`Crc32cCompat`); both give the same values, so pages read the same everywhere.
- Code (`wvlet.lang.engine.distributed`): `ExchangePartitioning` and `ExchangeSink` cut a producer's rows into pages, `ExchangeBuffer` numbers, serves, spills, and releases them, `ObjectStoreSpool` and `LocalExchangeSpool` (JVM and Native) are the spools, `SpoolIndex` the offset index, `CommitMarkers` the markers, and `ExchangeReader` / `ExchangeSource` the consumer, reading a live attempt or a `CommittedOutput`. Tests: `./sbt "engineJVM/testOnly wvlet.lang.engine.distributed.*"`, and the shared ones on `engineJS`.

## Pull protocol

Consumers pull pages from producers over plain HTTP (Trino-style long poll):

- `GET /exchange/<query>/<stage>/<task>/<attempt>/<bucket>/<token>` returns pages with seq ≥ token, contiguous and in seq order, up to a byte limit. It waits up to a timeout when no page is ready yet, and answers with the next token and whether the task has finished with no page left.
- Tokens are per consumer task. A token acknowledges, for that consumer, every page below it; a page is released only when every consumer reading its bucket (all consumers of a broadcast) has acknowledged it. Re-sending the same or an older token returns the pages again, except under `none`, where a page already released answers *gone*.
- The consumer keeps `next`, the seq it needs. It accepts a page only when its seq equals `next`, skips a page below `next` (a duplicate after a retry, a replay, or an attempt switch), and refetches on a gap. This rule alone gives exactly-once, in-order pages; it relies on [deterministic output](#determinism).
- A consumer may switch to another attempt of a replayable task at any time (after a producer loss, or to a speculative attempt) and keeps its `next`.
- A failed fetch doesn't mean the attempt is lost: the consumer avoids it, waits one poll, and fetches from it again while the coordinator still names it (`LocatingProducers`), so a dropped connection costs one retry. After `UnreachableLeases` leases (60 s) of only failed fetches, the query fails with `WORKER_UNREACHABLE`, without a rerun, and names the worker and its address: the coordinator reaches that worker, so nothing else would end the wait. That is longer than a paused worker keeps its lease, so a lost worker's tasks run again first.
- Answers other than pages: *gone* when an acknowledged page was released (`none` level only; the query retries), *unknown attempt* when the attempt was lost (the consumer asks the coordinator for a live attempt or the committed output).
- A consumer that finishes sends a final acknowledgement, which releases the producer's buffers under `none`.
- Parallel reads (`distributed_parallel_exchange_reads`): a task leased after every task of every stage it reads committed (`TaskLease.inputsCommitted`) splits each exchange scan into a part per producer task (`ExchangeSource.scanSplits`), each with its own reader, so the operators above the exchange run on the morsel engine's threads. Only then: those threads are a fixed pool, and a reader waiting for a producer that needs them would deadlock. A producer task's buckets stay in one part, as its final acknowledgement covers them all; closing the scan acknowledges parts never started (a satisfied LIMIT). Any reader thread may run a queued leaf task while it waits for a lost producer's new attempt. Test: `ExchangeSourceTest`.
- Sizes (`distributed_sized_tasks`): unset `ClusterOptions` slots, tasks, and buckets come from the cluster (`ClusterOptions.resolved`): a slot per 2 of a worker's threads (at least 2), a task per slot of the cluster, and 4 buckets per task (a power of two, at least 16); otherwise 2 slots, 4 tasks, and 16 buckets. Test: `ClusterOptionsTest`.
- Starting a producer task's streams, a consumer asks for the first pages of all of them in one request (`PageFetcher.fetchStarts`), and fetches a stream on its own only past those pages. Each answer is the one a fetch from token 0 gives, so the accept rule and the exchange model don't change. A consumer reading many small buckets (a re-planned stage coalesced into few tasks) then pays a round trip per producer task, not per (producer task, bucket) stream.
- Code (JVM): `WorkerServer` serves `GET /exchange/<query>/<stage>/<task>/<attempt>/<bucket>/<token>?consumer=<id>&maxBytes=<n>` from the worker's `AttemptOutput`s, `POST …/<attempt>/starts?consumer=<id>&maxBytes=<n>` answers the first pages of the buckets in its body without waiting, and `POST …/<attempt>/done?consumer=<id>` is the final acknowledgement; `HttpPageTransport` is the client, and a worker it can't reach answers *unknown attempt*. Bodies are `ClusterWire` messages (a version, then the answer: pages as their checked bytes, *gone*, or *unknown attempt*).
- The servers send with `TCP_NODELAY` (`sun.net.httpserver.nodelay`, unless the process sets it), so the second write of a mid-sized reply doesn't wait for a delayed ACK. Test: `ClusterHttpDelayTest`.
- With `distributed_large_request_writes` (on, read by the worker), a request body over 64 KB is written in pieces of 64 KB (`ClusterHttp.largeWrites`) instead of the JDK client's 16 KB. A task's `complete` carries its Bloom filter of join keys, up to megabytes. In 16 KB pieces, the coordinator's receive queue overflowed now and then, Linux dropped a segment and its retransmission, and the task waited out the 200 ms retransmission timer. On one DGX Spark, 6,000 uploads of 4 MB dropped 37 segments in 16 KB pieces and 1 in 64 KB pieces, and ten runs of TPC-DS at SF10 had 29 stages with a task about 200 ms late with the toggle off and 4 with it on. The stalls left have the same cause. Separate 256 KB requests and send buffers of 64 KB to 256 KB dropped more. Not measured over TLS. Test: `ClusterHttpDelayTest`.
- With `distributed_packed_blooms` (on), a task's report sends each `KeyBloom` in a packed form when that is smaller: per non-zero word, the gap from the previous one and its bit positions (or the whole word past 8 bits). It loses nothing. Several reports of megabytes at once overflow the coordinator's receive queue, and each dropped segment waits 200 ms to be sent again. Shared filters, fragments, and the coordinator's journal keep the plain forms, so stored bytes don't change.
- With `distributed_sparse_blooms` (on), a build task keeps the hashes of its join keys while they are few (`KeyStatsCollector`, up to one per 8 words of the filter) and packs its report from them, instead of making a filter sized for the most rows the build may have, up to 128 MB per task. The report has the same bytes. The coordinator keeps such reports packed (`PackedBloom`) and merges them only when it filters a probe, or when they outgrow the filter, so a broadcast candidate that is broadcast costs little more than its keys. Test: `JoinFiltersTest`.
- With `distributed_local_page_reads` (on), an `HttpClusterWorker` reads its own attempts' pages in process (`PageTransport.direct`, as `LocalCluster` does), with the same answers as `WorkerServer`; only other workers' pages cross HTTP.
- With `distributed_blocking_page_reads` (on, read by the worker), a thread that needs another worker's pages reads them from the socket itself (`ClusterHttp.BlockingClient`, the JDK's `HttpURLConnection`). The JDK's `HttpClient` reads all answers of a client on one selector thread, so one core limited what a worker takes in, whatever the network. An interrupt doesn't end such a read, and its timeout limits each wait for bytes, not the whole answer: only worker tasks use it, which stop by a flag. The coordinator reads results on query threads that a cancellation interrupts, so it keeps the `HttpClient`. The first client sets `http.maxConnections` to 64 for the process, unless it is set, as the JDK's 5 idle connections per server are fewer than a worker's reading threads. It also wins over TLS, where the reading thread decrypts too. Two Sparks, 10 slots each, medians of five alternating rounds, same rows, on/off: q95 at SF1000 13.6/15.5 s (its join stage 5.7/7.7 s; 12.9 s without TLS), and TPC-H SF10 6.5/7.3 s for the sum of the queries' best times. Tests: `ClusterHttpDelayTest`, `ClusterTlsTest`.

## Multi-process workers

Workers in other processes use the same `ClusterCoordinator` and `ClusterWorker` as the in-process cluster; only the two interfaces go over HTTP (JDK server and client; no uni RPC).

- `HttpCluster` serves `CoordinatorApi` as `POST /cluster/<call>` (`CoordinatorServer`); `HttpClusterWorker` calls it with `HttpCoordinatorClient` and serves its pages with `WorkerServer`. Every request carries the cluster's shared secret in `X-Wvlet-Cluster-Token`; a request without it gets 401. `Authorization: Bearer` works too, for metrics scrapers. A `ClusterToken` read from a file (`WVLET_CLUSTER_TOKEN_FILE`) may hold several secrets: a process sends the first and accepts all, and reads the file again after a second, so the secret changes without a restart when every host accepts the new one before any sends it. With `WVLET_CLUSTER_TLS_CERT` and `_KEY` (`ClusterTls`), both servers speak HTTPS only and clients check the host name against `WVLET_CLUSTER_TLS_CA`; processes still know each other by the secret, not by client certificates. TLS is all or nothing: the coordinator refuses a worker whose address isn't `https` or whose certificate it can't verify there, and a worker whose URL and certificate settings disagree doesn't start. Renewed files apply to new connections. On TPC-H SF100 over two Sparks (10 slots each, three alternating rounds, same rows) TLS costs 1–4% in total: 43.0 s against 42.4 s for the sum of the queries' medians. Only `GET /health` and `GET /ready` need no token.
- Monitoring: heartbeats carry the worker's `WorkerLoad` (heap, exchange memory, spilled bytes). `ClusterCoordinator.status` lists workers (lost ones for an hour) and task counts, and `ClusterProgress` summarizes a query's stages: tasks by state, retries, output, median and maximum task time and input bytes (their gap is skew), and at most `ClusterStage.MaxNotableTasks` tasks, retried and running ones first. Summaries are computed under the coordinator's lock, when read and once as each query attempt ends. A worker's `GET /metrics` is a scrape, and its `/ready` holds while the coordinator answers its heartbeats.
- As a worker registers, `CoordinatorServer` fetches `/health` at its address, and refuses one it can't reach (`WORKER_UNREACHABLE`). That refusal isn't final, since a new pod's DNS name takes some seconds to resolve: the worker's heartbeat registers it again. Another build, or a certificate that isn't valid, ends a worker whose first registration finds it; later ones only log it. A worker must serve `/health` before it registers. Test: `ClusterReachabilityTest`.
- A worker registers with its build, slots, and engine threads (`WorkerRegistration`). The coordinator refuses another build, since fragments and pages have no format across builds. With `ClusterOptions.liveSizing` (for a cluster whose workers join and leave), each query's slots, tasks, and buckets come from the workers live when it is planned, and mode selection counts their threads; without it, `ClusterOptions.workers` fixes them.
- Memory over all workers: each heartbeat says what every query holds on the worker (its tasks' `MemoryContext`s and buffered output pages), and `ClusterCoordinator.limitMemory` fails, without a rerun, a query over `ClusterOptions.queryMemoryBytes` in total. A worker is short of memory while its queries hold more than 70% of its heap; after `lowMemoryKillMillis`, the query that holds the most on such workers fails, one at a time, and never the only one. Heartbeats sample, so a short peak between two goes unseen, and a silent worker's last report doesn't count as shortage. So each worker also limits what one query holds there, by default and without the coordinator: its tasks' contexts and its buffered pages share a `SharedMemoryLimit` of 70% of the worker's heap (`ClusterWorker.queryLimitBytes`), and the task that passes it fails the query. Tasks spill at a share of half the heap at most, so only what can't spill reaches it. Rows that a scan is decoding aren't counted. Test: `ClusterQueryMemoryTest`. The server passes `clusterMaxQueryMemory` and `lowMemoryKillerDelay`; `--max-query-memory` stays per process, as it also lowers the spill threshold there.
  - Measured on two DGX Sparks (one worker each, 10 slots, 6 GB heaps) on TPC-H SF100: two clients repeat aggregations of lineitem that don't fit, beside a client that runs a short query (`from part`, grouped by brand) again and again with 0.25 s pauses, for 75 s, one run per setting. No short query failed and every worker stayed up. "Kept running" is the build before a stopped query's tasks ended at once (Leases and retry):

    | Protection | Stopped tasks | Short queries | p50 | p95 | Largest | Heavy queries failed |
    | --- | --- | --- | --- | --- | --- | --- |
    | None | kept running | 10 | 1.45 s | 46.8 s | 46.8 s | 0 |
    | `--low-memory-killer-delay 5s` | kept running | 19 | 2.17 s | 24.3 s | 24.3 s | 6 |
    | `--low-memory-killer-delay 5s` | end at once | 36 | 1.35 s | 5.9 s | 8.4 s | 22 |
    | `--cluster-max-query-memory 3GB` | kept running | 16 | 2.87 s | 20.3 s | 20.3 s | 12 |
    | `--cluster-max-query-memory 3GB` | end at once | 60 | 0.97 s | 1.9 s | 2.1 s | 95 |

    The killer acts only after its delay, so a short query can still wait for some seconds; the limit fails a heavy query as soon as a heartbeat shows it over. Heavy clients retry at once, so more failures mean that each was stopped sooner.
- The coordinator reads the root stage to its end before it returns a row, so that a run can still fail and start over, and keeps the rows as a `SpooledResult`: up to `ClusterOptions.resultMemoryBytes` in memory and the rest in a spill file. `ClusterOp` and `RaceOp` close it with the query; `QueryCluster.execute` collects it into memory.
- A query fails once no worker has been live for `ClusterOptions.noWorkerMillis` of its run. With no live worker, mode selection keeps every query that isn't forced on the local engine.
- `ClusterWire` encodes leases, locations, heartbeats, statistics, errors (status code and message), and fetch answers. Each message starts with `ClusterWire.Version`, and coordinator and workers run the same build, as for fragments. A lease's fragment is encoded with `LocalObjects.none`: a query with a stage that can't leave the coordinator's process (`ClusterPlan.processBound`) runs on the local engine (`QueryCluster.accepts`).
- Damaged bytes of a message, page, fragment, or spool index end in `CORRUPTED_EXCHANGE_PAGE`: their decoders run in `WireInput.reading`, and check each length against the bytes left before they allocate. They also refuse a decimal, or a decimal type, whose scale is over 2048 either way (`PType.MaxDecimalScale`), since printing or adding it would make as many digits, and they read a map in time linear to its keys. Only a `KeyBloom` may take more memory than its bytes, up to `KeyBloom.LargeMaxWords`, as its zero words aren't sent.
- A worker spills an attempt's pages to its spool directory (`LocalExchangeSpool`) when consumers don't take them within `spillAfterMillis` of the buffer filling (`bufferBytes`); a fetch reads memory, then the spool, in seq order. With `distributed_concurrent_spool_reads` (on), `LocalExchangeSpool` reads a page at its offset of one shared `FileChannel` (`pread`), so many consumers' fetches from one spool read at once. Without it, reads take turns on one seek-and-read file, and at TPC-H SF1000, where most exchange pages spill, one HTTP thread at a time served a worker's spilled pages. Two Sparks, on/off: q5 110/270 s, q9 201/448 s, q21 150/315 s, q3 61/80 s, q18 even. Gate: `LocalExchangeSpoolTest` (eight threads read every page, on and off). The spool is deleted when the query ends.
- A worker process is `ClusterWorkerMain` (`wvlet cluster worker` on the JVM CLI). `WorkerLauncher` starts them as child JVMs on the coordinator's classpath (`LocalProcess`) or with `ssh -o BatchMode=yes <host> wvlet cluster worker …` (`Ssh`); `startAll` waits until all of them registered. A launched worker reads the token from the first line of its stdin, so it never appears on a command line, and exits when stdin closes, so stopping the launcher, or losing the ssh connection, stops it. Id and advertised host name default to the worker's own host and pid. Slots default to what a coordinator plans per worker (`ClusterWorkerMain.defaultSlots`): with `distributed_sized_tasks`, a slot per 2 of the worker's threads (`ClusterOptions.sizedSlots`), otherwise its CPU count. A worker with more slots than planned leases more than its share of a stage's tasks while the other waits: on TPC-H SF100 over two Sparks (20 tasks per stage), 20 slots per worker took 1.18x the time of 10. A worker that can't reach the coordinator keeps trying: its heartbeat registers it once the coordinator answers.
- Workers that the server starts and stops (`wvlet server --cluster-workers`; off without it). `WorkerScaler` compares the cluster with what `ScalingPolicy`, a pure function of the demand, the workers, and the time, wants, 5 times a second.
  - Demand: the task slots that running queries can fill now (`ClusterCoordinator.wantedSlots`: a query's queued and running tasks, at most the slots of the workers that its input can keep busy, `ClusterPlan.inputWorkers`: a query is cut for all live workers, so its tasks alone would keep every worker wanted), one worker for each job outside the cluster that could run if there were a live one, and one more than there are while jobs wait for the workers' memory. Slots of workers that operators started are subtracted.
  - The wanted number is the highest need of the last `idleMillis`, within the limits: it grows at once and shrinks late, so gaps between queries stop nothing.
  - Down: `ClusterCoordinator.retire` chooses the workers that hold the least and treats them as draining. Unlike a drain by signal it has no deadline, and the worker learns of it only when a heartbeat's answer releases it, so `recall` can keep one until then. It is the same step as a drain for the Lean model. Don't stop a launched worker with `Process.destroy`: it closes the worker's stdin, which ends it without draining.
  - Planning: with a `WorkerSupply`, a query is planned for the live workers or for its `inputWorkers`, whichever is more: as many as its input can give `minTaskBytes` per slot, up to the maximum. Otherwise a query that starts at 0 workers would be cut for one and never ask for a second. Mode selection counts `reachableThreads`, those the cluster can grow to. It also counts the time that the first worker takes to start ([Mode selection](#mode-selection)).
  - Failures: a start that fails, ends, or doesn't join in time is tried again after a pause that doubles. After 3 in a row, or 3 workers that end within a minute, `WorkerSupply.failure` is set: queries that need a worker fail with it, plans count only live workers, and starts go on. It is forgotten 30 s after the last one, once no worker is wanted or steady ones are enough. `noWorkerMillis` applies only without a supply.
  - `WorkerStarter` is what another way to start workers implements (`LocalWorkerStarter` uses `WorkerLauncher.LocalProcess`). Its workers must run the coordinator's build, join under the id they are given, and end when the coordinator releases them. Local ones divide the CPUs and half of the memory by the maximum, so in mode `auto` they never beat the server's own engine.
  - A local worker keeps the token it was started with.
  - [`EcsWorkerStarter`](../wvlet-server/src/main/scala/wvlet/lang/server/job/EcsWorkerStarter.scala) (`workers.jsonc`) starts a container per worker on AWS ECS, through the `EcsApi` that [pools](jobs.md#pools) use.
    - Everyone who may describe the ECS tasks can read a `RunTask` request, so it never holds the cluster token. The task definition injects that from a secret. It never asks for a public IP either.
    - `RunTask` runs in the background, so a failure shows as a worker that ended before it joined, with ECS's reason in `describe`. `isAlive` reads what the last `DescribeTasks` said, and a failed call says nothing.
    - `startedBy` is a hash of the coordinator's URL. Every 5 minutes, first as the server starts, containers with it whose `--id` the starter doesn't know are stopped, and never others. So two servers must not share a URL in one ECS cluster.
    - Nothing ties a container to the server's process, as stdin does for a local worker: `--max-silence-seconds` ends a worker whose coordinator doesn't answer.
    - A worker in a task with a network interface of its own advertises the private IP in the task's metadata (`EcsTaskAddress`), unless `--advertise` is set.
    - A release has no deadline: the worker exits by itself. SIGTERM comes only from Spot interruptions, operators, and `StopTask`, and its drain gets 110 s, less than Fargate's longest `stopTimeout` (120 s), so that the worker exits by itself. One that a query still needs then is a lost worker.
  - Gate: `ScalingPolicyTest` (simulated time) and `WorkerScalerTest` (0 → 4 → 0 worker processes under load without a rerun, failing starts, planning). For ECS, `./sbt "server/testOnly *EcsClusterWorkersTest *EcsWorkerStarterTest"`: 0 → 2 → 0 containers of `FakeEcs`, each a real worker process, one stopped and one killed under load. No test calls AWS.
  - Checked by hand on Fargate on 2026-12-26 (4 vCPU, 16 GB, no public addresses): 7 workers went from `RunTask` to running in 16 to 23 s, and joined within a second or two of that. A join of 21 s with a worker stopped in the middle (`StopTask`) reran nothing and took as long as without it. The worker left after 12 s with exit code 0. After `kill -9` of the server, the next one stopped the 2 workers left over within a second. The workers went to 0 one idle time after the last query.
- Tests: `MultiProcessClusterTest` runs TPC-H and TPC-DS against DuckDB on 3 worker processes, and halts the process that starts a leaf task's first attempt (`--halt-on-task`) in the middle of a query; the task runs again elsewhere and the rows don't change. `engine-bench dist --data <dir> --workers <list>` (`./sbt bench/pack`; `--help` lists its options) times TPC-H, or TPC-DS with `--suite tpcds`, on worker processes on several hosts against the local engine and checks that the rows match. With `--expected-rows` it checks them against DuckDB's, which `engine-bench duckdb-rows` wrote once; reports and `env.txt` go to `target/distributed-bench`.
- Tests: `HttpClusterTest` runs TPC-H (3 workers, every join partitioned, a 1 KB buffer so most pages are served from spools) and TPC-DS (4 workers) against DuckDB through HTTP workers in the test JVM; `HttpClusterFaultTest` kills an HTTP worker running a leaf task (it runs again) and one running a consumer task (the query runs again); `HttpClusterMembershipTest` checks live sizing, a cluster without workers, a worker of another build, that cancelling a query's token stops its tasks, stage and worker summaries through a lost worker, and the probe and metrics endpoints; `ClusterWireTest` checks each message.

## Backpressure and spill

Producers never block on slow consumers.

- Each attempt buffers unacknowledged pages in memory per bucket. When a buffer stays full past a short threshold, or the consumer stage isn't scheduled yet, the producer keeps running and moves its oldest pages to a spool (local disk, or the object store under `durable`); a new page always enters memory. A page produced below a token every reader already sent is released as it is made.
- A page keeps its seq in every tier. The page server reads memory, then local disk, then the object store, and answers in seq order whichever tiers hold the pages.
- A finished task holds no task slot; its remaining pages are served by the worker process, not the task. Under `distributed_exchange_spill`, they leave memory once the worker's buffers hold more than their share, and while over it a full buffer spills without waiting for slow consumers.
- Spill tiers: an attempt's spool is a `TieredSpool` of `SpoolTier`s in order: under `none`, local disk up to `ClusterOptions.localSpoolBytes` per attempt, then the object store when `ClusterOptions.exchangeStore` is set; under `durable`, the object store alone, written behind. Each page goes to the first tier with room and its `SpoolLocation` names the tier. `ExchangeBuffer` sees one spool below its memory, so the exchange model's single spool covers any number of tiers. A spool index (the recovery point) holds first-tier pages only until the index codec carries tiers.
- Worker memory (`distributed_exchange_spill`): a worker takes its share of the engine's spill threshold (1/N of the process for N in-process workers, all of it for a worker process). A quarter of it, or `ClusterOptions.exchangeMemoryBytes`, is for buffered pages (`ExchangeMemory`, also counted in the `MemoryPool`); each buffer is capped at that over the slots. The rest, split over the slots, is each task's spill threshold for its operators. Past the share, the worker spills finished attempts' pages to their spools, oldest attempt first. `LocalCluster` workers spool under the engine's spill folder, under `none` too; the folder goes with the cluster. Tests: `TieredSpoolTest`, `LocalClusterSpillTest`, and `ExchangeConformanceTest`, whose `none` walks spill across a disk tier and an object-store tier.
- Under `local` and `durable`, spooled output is a recovery point. Spool sizes reach the coordinator as early stage statistics.
- An edge whose producer would otherwise run ahead of a runtime filter (probe-side scans during a long join build) chooses per edge between waiting for the filter and spooling; this is an `Optimization` toggle.

## Durability levels

Chosen per query; the levels differ in what an acknowledgement releases and what a loss costs.

| Level | Pages live in | An ack releases | Lost consumer | Lost producer | Lost coordinator |
| --- | --- | --- | --- | --- | --- |
| `none` | memory, overflow on local disk | memory and spool | query retry (*gone*) | re-run, duplicates skipped | query fails |
| `local` | memory, write-behind to the producer's local disk | memory only | replays from the producer's spool | re-run from its splits, duplicates skipped | query fails |
| `durable` | memory, write-behind to the object store | memory only | replays from the object store | only running tasks are lost | resumes from committed stages |

- The table's re-runs and replays assume [replayable](#determinism) tasks.
- Write-behind is a tee off the consumer's critical path; it never delays serving a page from memory. Under `local` and `durable`, an ack releases a page's memory only after its write-behind copy is persisted.
- Spool data under `local` is served by each worker from its own disk; there is no separate shuffle service. Losing a worker under `local` means re-running its tasks; workers that may disappear (spot instances) need `durable`.
- A cluster runs each query at `none` or `durable`: the query's `ClusterPlan.durability` (set by [mode selection](#mode-selection)), or else `ClusterOptions.durability`. `durable` needs `ClusterOptions.exchangeStore`, an `ExchangeStore`: an object store, a root, and a segment size; a durable query on a cluster without one fails before any task runs. Query ids of a cluster with an exchange store carry a random prefix. Under `durable`, each attempt writes its pages behind to `ObjectStoreSpool` segments, writes its index, and commits with `ObjectStoreCommitMarkers` before it reports; the coordinator takes the marker's attempt as the task's, reading that attempt's statistics from its index when another attempt reported. `locate` answers `ProducerLocation.Stored` for a committed task whose worker is gone, and the consumer reads it from the store (`ExchangeStore.fetcher`, through `CommittedOutput`). A lost worker's committed tasks stay committed; its running tasks run again when they are replayable or no task reading them was leased, and otherwise the query runs again. Workers never delete durable spools: the coordinator waits for every task's commit before it returns the result, then deletes the query's prefix (`QueryJournal.purge`). Request cost: `ExchangeStore` sends every request through `CountingObjectStore`, which counts them by S3 price class (PUT-class with LIST, GET-class with HEAD, DELETE) with the bytes each way (`StoreRequests`, also `LocalCluster.counters`); `StorePrices` prices them for S3 Standard and S3 Express One Zone. An attempt costs two PUTs (its index and its marker) plus one per `segmentBytes` started (`StorePrices.attemptPuts`), and a join filter's build task one more for its keys; a query adds its epoch, plan and decision records, one marker GET per completion, and a LIST and a DELETE per object at the end. A consumer reading committed output from the store reads the pages of one fetch that lie at most `StorePrices.mergeGapBytes` apart in a segment in one ranged GET (`ObjectStoreSpool.readAll`, at most 16 MB): any gap on S3 Standard, where retrieval is free, and about 52 KB on S3 Express, where a GET costs as much as that many bytes retrieved. Tests: `ExchangeCostTest`. With `ClusterOptions.stageByStage` (it needs an exchange store, and applies to `durable` queries only), the coordinator queues a stage's tasks only once every stage it reads committed, so a job larger than the cluster never holds slots with consumers waiting for producers; consumers then read committed outputs, from the producer's worker while it lives and from the store otherwise. `LocalClusterDurableTest` checks that no task starts before every task of a stage it reads committed (and that streaming does start some), and `LocalClusterConformanceTest` runs its durable TPC-H suite stage by stage. Tests: `LocalClusterDurableTest` (commits and segments land in the store and are deleted after the query; a worker that dies after committing a task costs no re-run of it and no query retry) and the `durable` suites of `LocalClusterConformanceTest`.

### The exchange location of a server

`clusterExchange` in `server.jsonc` gives its cluster an exchange store shared with worker processes (`ExchangeStore.location`). Without it, nothing is `durable`.

- Location: `LogDatabases.operatorFolder` resolves the region and the endpoint in the server. `CoordinatorApi.register` answers with the location, and a worker has joined only if it registered with the same one: it opens the location with its own credentials, checks it (`ExchangeStore.check`), and registers again. No credential is ever sent. A worker without access exits with an error at its start. One that is already up, because it started before the server or the location changed, stays out of the cluster, logs the error, and tries again every 30 seconds.
- `ExchangeStore.check` writes, reads, lists, and deletes one object under `_probe/`, and refuses a store that ignores `If-None-Match`, on which commits rely. The server runs it before it listens.
- Schedule: a server's durable queries run stage by stage (`ClusterOptions.stageByStage`), and the coordinator reads the result once the last stage committed. A task that isn't replayable (a join, an aggregation, a sort) runs again only while nobody read it, so when stages stream, losing one restarts the query. Stage by stage, a lost worker costs only its running tasks. The schedule only delays steps that the exchange model allows at any time, so it adds no step to it.
- A server restart: see [Resuming the queries of a server](#resuming-the-queries-of-a-server).
- What still restarts a durable query: a task that runs out of attempts, or, when stages stream, one that isn't replayable and whose output was read. A task that fails for a fault of its worker moves to another one ([Leases and retry](#leases-and-retry)).
- Cleanup (`ExchangeCleaner`): a query's folder is deleted in the background when it ends, so that its rows don't wait for the deletes, except for its epochs, and again 10 minutes later with them, for what late attempts wrote. A running query renews `<query>/_alive` every 10 minutes, on a thread that no delete holds up. 10 minutes after the start, when the server took up the queries of its last run, and then every 15 minutes, folders named as a query (`q<hex>-<n>`) whose objects are all older than 1 hour are deleted, which covers a coordinator that died, or older than 3 days if the query has a record under `_server/`, since its server may start again and go on with it, as are those of queries that ended more than 10 minutes ago, which a server that stopped had no time for, and records under `_server/` whose query is gone. Nothing else under the location is touched, and servers may share one.
- Access: the location holds rows of every user's queries, so `WvletServerConfig.checkPrivateFolder` refuses one that `--allow-remote` covers, `--duckdb-external-access`, and an overlap with `jobLog`.
- A write runs at the durability of its query, and its files are committed as [Durable writes](#durable-writes) says.
- Gate: `WvletServerClusterTest` kills worker processes in each join, aggregation, and sort stage of a query on a server and expects the same rows from its first run, and does the same for [durable writes](#durable-writes); `LocalClusterDurableTest`, `ExchangeCleanerTest`.

## Determinism

A task is *replayable* when every attempt over its fragment and splits produces the same pages: same buckets, same page boundaries, same seq numbers, same rows in the same order. Attempt switching, re-running a lost producer under the consumer's `next`, and taking any attempt's pages before the commit all depend on it.

- `MorselOp` emits results in part order, and page cuts depend only on that order.
- Everything that decides a task's rows is in its fragment. A runtime filter from another stage reaches a task only through its fragment, so a task that started before a build finished runs without it in every attempt.
- A fragment is not replayable when its output depends on anything else: a non-deterministic function (`random`, `uuid`, …), or an operator whose output order depends on memory or spill timing. Its consumers never switch attempts mid-stream: when the attempt they read is lost, or another attempt commits, they restart from token 0 on the committed attempt (under `none`, the query retries).

## Task commit

- An attempt that finishes writes its offset index (under `local` and `durable`) and statistics (rows, bytes, and key ranges per bucket, heavy-hitter sketches) under its own prefix, then commits with `putIfAbsent` on the task's marker, naming the attempt. The first commit wins; a later one sees the marker and abandons its output, while a retried commit of the winner sees its own record and wins again. Under `durable` the marker is the object `<query>/<stage>/<task>/_commit`; under `none` and `local` it lives in the coordinator's memory with the same `putIfAbsent` rule.
- The coordinator reads the task's output and statistics only from the committed attempt. Duplicate, late, and speculative attempts never change it.
- Abandoned attempts' prefixes are deleted after the query, or by a sweep under `durable` (see [Coordinator recovery](#coordinator-recovery)).
- To re-split a task (out of memory, or skew), the coordinator first claims the task's marker with a *superseded* record, so no old attempt can commit, then schedules the finer tasks under new task ids. The finer tasks number their pages afresh, so a task is re-split only while no consumer has fetched a page of it; otherwise its consumers restart too.

## Distributed writes

The contract for `save to`, CTAS, and `append to` whose result is written by cluster tasks. `WriteCommit` (`distributed/WriteCommit.scala`) is the coordinator's side of it, and a `WriteTarget` is a folder or table that files are committed to. `save to` and `append to` a folder of Parquet files use it ([Parquet folders](#parquet-folders)), those of an L-Store table ([L-Store tables](#l-store-tables)), and those of a table in an Iceberg warehouse ([Iceberg tables](#iceberg-tables)). Every other write statement runs on the coordinator's engine, not on the cluster, and the query details say why (see [Scope of v1](#scope-of-v1)).

- The last stage of a write writes data files into the target's storage. A file is named `<write id>-<task>-<attempt>-<part>`, and `WriteCommit.start` never gives an attempt number twice in a write, also when the query runs again. So a late attempt can't overwrite a file that another attempt wrote.
- An attempt reports its files when it finishes, with its [task commit](#task-commit), and the first attempt of a task wins. The coordinator keeps the list, so a committed write task doesn't run again when its worker is lost. Two attempts may cut the same rows into different files, so the files of two attempts are never mixed.
- Once every task committed, the coordinator reads the target's version (`begin`) and publishes the committed attempts' files in one commit. It never lists the storage to find what to publish.
- Conflicts are checked from `begin`, not from the start of the query, as for a result that the coordinator writes: an append lands after any other commit, and a replace fails with `COMMIT_CONFLICT` when another commit changed the target since. A replace of an L-Store or Iceberg table whose query read that table is checked from the version the query read.
- A failure or a cancel ends the write until `begin`. After it, only the target decides the outcome.
- A commit whose answer was lost may be in the target. The commit records the write id, so the coordinator asks the target for it before sending the commit again, and deletes no file of the current run until it knows. A `WriteTarget` answers `Refused` only when the target itself said no; any other error counts as a lost answer. By the time `landed` answers, an earlier request must have landed or never land.
- `cleanup` deletes the files that the commit doesn't name and can't come to name. A late attempt may write one more file after it. No reader sees that file, and the target's own orphan cleanup removes it. That cleanup must spare the files of a running write, which no commit names yet, by their age.
- Another coordinator can finish a write whose query is `durable`: see [Durable writes](#durable-writes).
- Model: `WvletFormal/Exchange/Write.lean` proves that the target takes the write at most once, with the files of exactly one attempt per task, all of them readable; that a failed write leaves the target unchanged; and that a replace never drops a commit it didn't see. It shows that attempt names, publishing only committed attempts, keeping files while the outcome is unknown, and looking up a lost commit are each needed. `WriteConformanceTest` replays its traces against `WriteCommit`.

### Write tasks

- Toggle: `distributed_writes`. Without it, a write statement runs on the coordinator's engine.
- The planner is unchanged. A query whose whole plan runs on the cluster is a `WritingOperator`, and `TableWriter` has it write its rows (`writeRows`) instead of reading them. A query that the cluster runs only in part returns its rows, and the coordinator writes them.
- The tasks of the last stage get a `TaskWrite` in their lease: the start of their file names and a `WriteSink`, which casts the columns to the target's types and writes them. They send no pages, and `complete` carries their files. The number of tasks is known once the stage is queued (`WriteCommit.plan`).
- A query near the threshold of mode selection doesn't race a write: only the cluster runs it.

### Durable writes

A write under `durable` keeps its finished tasks when a worker is lost, and another coordinator can go on with it. The write id stays the same, and the target takes a write id once. Only an Iceberg table stores something new for it: the property `wvlet.write-id` in the summary of the write's snapshot.

- A write task stores its file list as `<attempt>/files` before its marker (`ExchangeStore.putFiles`). The marker decides whose files count, also when another attempt reports first.
- When the query starts, `decision/write` in its journal records the number of the write's next attempt, its target, and its `WriteSink`. Each epoch numbers attempts from its own range above that, so no name is used twice.
- `decision/publish` is recorded once: `publish` with the version that `begin` read, or `fail`. A coordinator sends the commit, or deletes the files of a failed write, only after reading what the record says (`WriteRecord`). After recording, it checks that nobody took the query over, as the record may be of a query that was deleted.
- After `publish`, several coordinators may send the commit. The target takes one: an L-Store log refuses a transaction id it has, only one rename of a folder's `commit/` succeeds, and a commit to an Iceberg table looks for the id in each table version it builds on. A refusal counts only if the write isn't in the target.
- The write is published before its query ends, since the end deletes the file lists.
- A query starts over under a new id only after `fail` is recorded in the old one. Otherwise a coordinator that was paused could publish the old files while the new run deletes them.
- A coordinator that couldn't end its query leaves the write's files as they are, since another one may name them. So does one that goes on with a write and fails before it has the record (`WriteCommit.isResumed`), and one whose own try to publish failed before the target could change (`PublishResult.NotSent`).
- A resumed statement never writes its rows another way: when the workers can't write its target anymore, it fails (`TableWriter.checkNotResumed`), as the write may have landed.
- To go on, the statement is compiled and planned again, so its privileges are checked again, and `TableWriter` makes the target anew with the old write id (`QueryProgressMonitor.resumedWrite`). If `landed`, it is done. Otherwise `ClusterCoordinator.resumeWrite` runs the rest of the journaled query. When the new `WriteSink` differs from the recorded one, as after a change of the table's columns, the write fails with `COMMIT_CONFLICT`.
- `WriteTarget.isResumable` says which writes another process can finish: those to folders, L-Store tables, and Iceberg tables, except a statement with a request id, and a `save to` of a table that its query reads, which is checked from a version that only the first process knows. The same holds for Iceberg tables: a replace that reads its target isn't resumable, nor is a `save to ... if not exists` in a REST catalog. These writes still keep their finished tasks when a worker is lost.
- Model: `WvletFormal/Exchange/WriteTakeover.lean` has any number of coordinators and proves that the write lands at most once, with committed attempts' files that stay readable, and that a refusal is final. A target may forget the ids of old commits, as an Iceberg table does when their snapshots expire. The model shows that the record, the target's check of the write id, and refusing to commit once an id may be forgotten are each needed.
- Tests: `ClusterDurableWriteTest` stops the coordinator after every task commit and after the decision, for each kind of write, and has a paused coordinator wake up after another one finished. `WriteConformanceTest` replays the model's traces. `WvletServerClusterTest` kills a real worker process at the start of a task in each stage that reads an exchange, the writing stage included, of a write to a folder, an L-Store table, and an Iceberg table, and expects each row once from the write's first run. It also kills one after its write task stored its files and before it reported them (`--halt-on-task <stage>.<task>:written`): another attempt writes the rows, and the coordinator deletes the dead attempt's files when the write ends.

### Parquet folders

`FolderTarget` is a new or empty folder, or for an append also a folder of Parquet files, on a local or shared file system.

- The coordinator makes a hidden folder next to the target, `.<name>.<write id>/`, after following the links of the target's name. If the target exists, it first moves an empty folder into it and deletes that, so a target on another file system (a mount point) fails before the query runs. Attempts write in the hidden folder's `attempts/`. To publish, it moves the committed files to `commit/` there and renames that folder to the target. A late attempt may still hold a file open in `attempts/`, so `attempts/` itself is never published.
- The rename is the commit. It fails on a folder with files, so of two writers that create one folder, the second gets `COMMIT_CONFLICT`. A `save to` never replaces files: a folder has no other atomic replace, and Iceberg and L-Store tables do.
- An append to a folder with files renames `commit/` to its sub-folder `append-<write id>/`, also in one step. Readers of the folder read its sub-folders, but a glob `<folder>/*.parquet` doesn't. Folders with partitions (`key=value/`) and Delta tables are refused.
- A published file is `part-<n>-<write id>.parquet`, in task order, which is how `landed` recognizes the write. A result without rows is one file with its columns.
- Only the coordinator creates the hidden folder, so a worker that doesn't see it doesn't share the path. Its task fails with `NoWriteFolder` before it reads anything, and the coordinator runs the query again and writes the rows itself, with the reason in the query details.
- Object stores have no atomic rename. A plain folder there stays unsupported, as every write to a remote path.
- A coordinator that dies leaves the hidden folder behind. Listings skip it, as they do every hidden folder. If no other coordinator finishes the write, a later one to the same folder deletes it when it ends (`FolderTarget.deleteAbandoned`): only a folder of exactly that name form, with nothing in it but what a write puts there, and without a new file for three days (`AbandonedMillis`).
- The age alone doesn't show that a write is over: a query may run for days before it writes, and a server that was down for longer still goes on with its writes. So the process that runs a write rewrites `alive` in the hidden folder every hour, and before a server keeps a record of the write, `resumable` there names the exchange location, with its endpoint, and the durable query. A folder with that file goes only when the later write's cluster has the same exchange location and no server has a record of the query there. Any doubt keeps the folder. A process that is suspended for more than three days counts as dead: its write then fails.

### L-Store tables

`LogTableTarget` is a table of an [L-Store](lstore-format.md) database, in a folder that every host shares or on an object store. The write id is the id of the one transaction that commits it, unless the statement runs under a [request id](lstore-format.md#request-ids): then that is the transaction's id, and the write id, new in each attempt, only names the attempt's staging record and files. Two attempts at once would otherwise overwrite each other's files. The files of the attempt that lost stay for `call remove_orphans()`.

- Tasks put their files into the table's folder, `data/<table>/<tx id>-<task>-<attempt>-<part>.parquet`. The lease names the database as a scan of its tables does: the region, endpoint, and AWS profile, never credentials.
- Files carry column ids, and the folder of a new table is named by its transaction. So the coordinator first stages the table's changes in a trial (`StagedChanges.trial`), which stores nothing, to learn the folder and the ids.
- To publish, it stages the same changes on the version that `begin` read, with `AddFiles` or a partition set of the committed files, and also `RetireAll` for a `save to`. When the table was replaced or created meanwhile, or a written column changed, the folder or an id differs and the write fails with `COMMIT_CONFLICT`. The coordinator's own `save to` a new table replaces one that was created meanwhile; this one doesn't. An `append to` or `save to ... if not exists` never replaces it, wherever it runs.
- The transaction is sent once. Its committer already retries, and a second request could add the files again if the first landed late. After a lost answer, the coordinator only looks for the transaction in the log.
- A task collects the statistics and the checksum of its files as it writes them. It starts another file at 128 MiB (`DatabaseSink.fileBytes`). A file for an object store is held in memory until it is put: its bytes count in the task's memory, and it ends early when that runs short.
- `call remove_orphans()` deletes the files that a dead coordinator or a late attempt left. It spares those younger than its grace period of three days, which a write must not outlast.
- A worker that doesn't see a database's folder fails its task with `NoWriteFolder`, and the coordinator writes, as for a Parquet folder.
- The coordinator writes the rows of a transaction block, of a table with constraints or column defaults, and of an `append to` with keys. These need the block's staged changes, or a check against the table's rows.

### Iceberg tables

`IcebergTableTarget` is a table of an `IcebergWarehouse`, in a folder that every host shares. The commit is uni's `IcebergFileCommit`: one snapshot of files that other processes wrote.

- Files carry the table's field ids, those of the fields inside lists, structs, and maps included, so the coordinator opens a commit before the query runs, which plans the ids, and writes nothing. A second run of the query keeps that plan.
- To publish, it opens a second commit on the table as it is then. An append lands after other appends. When the table was dropped, or its columns or their ids changed, the write fails with `COMMIT_CONFLICT`. A new table is committed with the first plan, which fails if another writer created the table meanwhile. As in the coordinator's own write, a lost race inside uni's commit is `NOT_IMPLEMENTED` with uni's message.
- A replace whose query read the table follows the [rules for reads of the target](engine.md#iceberg-writes-that-read-their-target), checked when it publishes.
- After a lost answer, uni looks for the snapshot in the table before it sends the commit again.
- A durable write commits with uni's `IcebergCommitId` (`IcebergWriteId`): the write id under the summary property `wvlet.write-id`, the table's UUID, and the table's last sequence number when publishing was decided, which is the version in `decision/publish`. Uni looks for the id in the metadata that each try builds on, so the table takes it once. The snapshot id is a hash of the property, so a catalog that drops summary properties changes nothing.
- Every snapshot takes the next sequence number. When one after the recorded number is missing, it has expired and may have been the write's: the write then fails and keeps its files, since committing could add the rows twice (`PublishResult.Unknown`).
- Once another coordinator may go on with a write, its target answers `NotSent` instead of `Refused` (`WriteTarget.share`): a paused coordinator may find the table changed back, and commit the files later.
- A resumed write to a new table commits only if its files are still there: an earlier process may have created the table with them, and a drop deleted them.
- A resumed write to a new table of a REST catalog stages the create again. When the catalog gives another folder each time, the sink differs, and the write fails with `COMMIT_CONFLICT` unless it had landed.
- A task sends each file's column metrics and split offsets with its name, so the coordinator writes the manifest without reading the files. It starts another file at 512 MiB (`IcebergSink.fileBytes`).
- Files go to `data/`. Those of a new table go to `data/_<write id>/`: uni refuses to create a table in a folder with Parquet files, unless a name in their path starts with `_`, so the files of a dead coordinator would block every later create.
- The coordinator puts a hidden marker file into the folder. A worker that doesn't see it fails its task with `NoWriteFolder`, and the coordinator writes, as for a Parquet folder. Dropping a table deletes the files of a running write with it, so a commit that doesn't find the marker is a `COMMIT_CONFLICT`, even when the table was created again with the same columns.
- A coordinator that dies leaves its files behind. No snapshot names them, and Wvlet doesn't delete them: another Iceberg engine's orphan cleanup does, but it may skip names that start with `_`.
- The coordinator writes partitioned tables, tables with constraints or column defaults for an append, and `save to '<folder>' with format: 'iceberg'`. It also writes the tables of a REST catalog with `storageCredentials: vended`: the storage keys that the catalog gives for a table stay on the coordinator.
- `IcebergRestTarget` is a table of a REST catalog with `storageCredentials: aws`. Workers write to S3 with the credentials of their own process: the lease names the region and endpoint, never credentials. The coordinator learns the folder of a new table by staging its create, and checks it against the remote-access policy before it stores the marker there. A worker that may not read the marker counts as one that doesn't see the folder. Files end at 128 MiB or when the task's memory runs short, as for L-Store. An existing table must keep its UUID, folder, columns, and field ids until the commit.
- Gate: `ClusterIcebergWriteTest`, `ClusterIcebergRestWriteTest`, `S3CompatibleClusterTest`, and `MultiProcessClusterTest` with a worker killed while it writes.

## Leases and retry

- Workers pull tasks from the coordinator and hold a lease renewed by heartbeat, using the lease and fencing model of `ItemStore` / `TaskQueue` / `TaskApi` (its Lean model is in [formal verification](formal-verification.md)). Tasks are sized from data (row-group bytes, measured bucket bytes), many more than workers.
- A lease call whose answer gets lost is made again under the same number (`LeaseCall`), and the coordinator repeats its answer. Otherwise the task would hang the query: its worker is alive and never heard of it. An earlier number leases nothing, as its request came late. Repeating an answer starts no attempt, so it adds no step to the Lean model; `LostLeases` in the [Quint spec](../formal/quint/README.md) shows that the query ends. Test: `LocalClusterDurableTest`.
- The result of a durable query waits for attempts that may still write to the store, but not for one whose worker is gone. Such an attempt isn't marked lost when the tasks that read it have committed, and its report never comes (`WaitsForGoneWorker` in the Quint spec).
- Unlike activity items, task attempts are idempotent: an expired lease starts a new attempt at once, and a straggler may get a speculative attempt while the first keeps running.
- A heartbeat from an attempt whose task committed or was superseded is answered with *cancel*.
- A worker stops a task by ending its `QueryToken`, not only between its output batches: an aggregation or a join build reads its whole input before its first batch, and would hold its slot and memory until then.
- A task that runs out of attempts fails the query.
- Silence: a worker's `heartbeat`, `lease`, `complete`, and `fail` calls renew its lease, and time the coordinator itself was paused doesn't count. After three missed heartbeats the coordinator connects to the worker's address (`PageTransport.probe`): refused means the process is gone, and the worker is lost at once; accepted means it may be paused, and it keeps its lease for `PausedLeases` leases; anything else leaves the lease as it is.
- Failed tasks (`TaskFailure`): the worker says whether its host may be the cause (files, access, memory, or a missing part of its setup). If so, a query at `none` runs again, once, without that worker, as the worker's pages may be gone. At `durable`, only the task runs again: the worker gets no more tasks of the query while another one can take them (once a task failed on every worker, a task only avoids the one it failed on), its committed tasks stay, and the failed attempt is the exchange model's `lose` followed by `start`. The worker drops that attempt, so its readers ask for the next one. A task that fails on a second worker too fails the query. Only a success of the query is a strike against the worker, so a query that fails everywhere blames none. A worker with `Strikes` strikes in `StrikeKeptMillis` gets no lease and isn't planned for, unless every worker has as many. `statusReason` names only the kind of failure, since every user sees it and an error can hold another user's paths.
- Drain (`ClusterWorker.drain`; SIGTERM and SIGINT in `ClusterWorkerMain`): a worker that wants to leave says so in its heartbeats. The coordinator leases it no new task and plans no query for it, and keeps its attempts live. Once no running query needs an attempt on it (`QueryRun.needs`: a consumer stage hasn't committed, or the result isn't read), the heartbeat's reply releases it, under the lock that marks it `LEFT`, so no lease can follow. While no other worker takes tasks, a draining one stays until the queries that started before it drained have ended, and runs their tasks, also when they start over. Leaving is the exchange model's `lose` step at a point where nobody reads the attempt, so it adds no step to the Lean model.
- The drain runs in a signal handler, not in a shutdown hook: hooks run at once with those that delete spill files and kill UDF scripts, which running tasks use. A worker whose launcher closed its stdin exits without draining.
- A worker that registers under the id or the address of one that still holds needed attempts replaces a crashed process, so those attempts are lost at once instead of when the lease ends.
- Fair leases (`distributed_fair_leases`, on): a free slot goes to the query with the fewest running tasks, then to the one that got a slot the longest ago (`ClusterCoordinator.firstOfFairRun`). The order below applies within that query, so its consumers are still leased after the tasks they read. A lost worker's task goes before all others, since its consumers hold slots. Slots are not taken back: a short query waits until running tasks end.
  - Measured on two DGX Sparks (10 slots each) on TPC-H SF100, two rounds without failures, before and after all of the changes for concurrent queries (fair leases, results kept in a file, memory limits), not fair leases alone. The short query's p95 alone stayed at 0.15–0.16 s; beside one client that runs TPC-H it went from 2.1–2.8 s to 1.05–1.06 s, and beside four from 5.7–6.5 s to 0.50–0.58 s (median 2.6–3.5 s to 0.23–0.24 s). With four clients the TPC-H queries' mean went from 5.3 s to 4.9 s, but their slowest from about 11 s to 14–15 s.
- Lease order: the coordinator leases queued tasks in the order their stages were queued, or with `distributed_stage_order_leases` (on) the first query's lowest queued stage first (`ClusterCoordinator.next`). Stages are numbered producers first, so a stage queued late (after a broadcast switch or a join filter decision) doesn't wait behind later independent scans: TPC-H q21's lineitem ⋈ Saudi suppliers, queued 0.2 s in, waited 53 s behind two plain lineitem scans, which delayed its join chain (q21 148 → 130 s on two Sparks at SF1000). With `distributed_build_first_leases` (on, with stage-order leases), a probe stage held for a join filter and its build go before the query's other stages, those of the larger probe (by estimated rows) first, and the build is never `deferred` behind another held probe: TPC-H q20's part build for its lineitem probe was deferred behind the partsupp probe (held for the other part build) and leased 2–3 s in, holding the disk-bound lineitem scan, and once released the lineitem probe waited behind the partsupp probe, the lower stage. Starting the probe before its filter arrives instead would not help when its tasks fill the slots: the build would then wait behind the scan.

## In-process cluster

`LocalCluster` (JVM and Native) runs a `StagePlan` on N in-process `WvletEngine` workers at durability `none` or `durable`; `ClusterAccelerator` is the planner's entry point (it takes the root of every plan the planner lowers). This is milestone D3: multi-process workers (D5) change the transport and the control plane, not these rules.

- The coordinator and the workers meet only through two interfaces (`ClusterProtocol.scala`), so scheduling, commits, loss handling, and re-planning run the same in one process and over the network:
  - `CoordinatorApi`, the control plane: `register`, `heartbeat` (its reply names the queries whose tasks stop), `lease` (a `TaskLease`: the encoded fragment, the task's slice, output partitioning, bucket readers, page and chunk sizes), `locate` (the live attempt of a producer task, its committed attempt in the exchange store under `durable`, or *wait*), `complete` (with per-bucket statistics) and `fail`. `ClusterCoordinator` implements it.
  - `PageTransport`, the data plane: a `PageFetcher` for an attempt on a worker. A worker that can't be reached, or no longer has the attempt, answers *unknown attempt*; one that hasn't started a leased attempt yet answers no pages.
- `ClusterWorker` holds its attempts' `ExchangeBuffer`s and serves them; a fetch waits for the next page (the long poll). Consumers find producers through `LocatingProducers`, which avoids an attempt that answered *unknown* until the coordinator names another.

- Every task of every stage is queued at once, producers first, so a consumer is leased only after every task it reads; producers never wait, so the schedule can't deadlock. A stage waiting at a [re-planning](#re-planning) barrier, and every stage that reads it, is queued once the barrier passes. A worker thread waiting for a producer task without a live attempt runs queued tasks that read no exchange itself, so consumers holding every slot can't starve a re-run.
- Every task decodes its stage's fragment before it runs, as a remote worker would. A fragment that can't leave the process (an in-memory source, a key-set filter, a dynamic lambda) is encoded against the query's `LocalTable`, and `ClusterPlan.processBound` says why; such a stage can't run in another process.
- The commit marker lives in the coordinator: the first attempt to finish wins, and a committed attempt lost with its worker before its consumers finished is cleared.
- A worker the coordinator counts as lost (see *Silence* under [Leases and retry](#leases-and-retry)) loses its attempts that some consumer still needs. A replayable task without exchange inputs runs again, and its consumers skip the pages they read; any other loss runs the query again (`queryAttempts`). The coordinator reads the whole result before returning a row, so a query run again returns each row once.
- The planner doesn't compute shared CTEs at plan time (`recomputesSharedCTEs`): the cut computes each in its own stage or in each reader's stages.
- A stage may have several consumer stages (a shared stage). Each bucket's readers are the union of every consumer's tasks that read it, so a page is released once all of them acknowledged it; a producer gets its readers only once none of its consumers waits at a barrier, and a lost producer runs again while any consumer needs it. Re-planning never switches a build with several consumers to broadcast, nor merges a probe stage with several consumers, or one whose inputs the join's stage also reads.
- A worker runs its tasks' operators on the process's shared pool, or with `ClusterOptions.workerThreads` on a pool of its own, as a worker process would. `QueryCluster.counters` reports exchange pages, rows and bytes of committed attempts (from their bucket statistics), fragment encode and decode time, worker time in `ExchangeSink` and in exchange fetches, and each worker's peak of buffered pages. `engine-bench --cluster` times a bench's queries on the local engine and on clusters of N workers with the same threads in total ([benchmark guide](../website/docs/development/benchmark.md)).

## Re-planning

- The coordinator re-plans at natural barriers, when a join build, a final aggregation's input, or a sort's input finishes, using the committed statistics. Streaming stages above a barrier may already hold leases but have fetched nothing, since the barrier emits nothing before it finishes.
- A rewrite changes only stages none of whose tasks has fetched a page; their leased attempts are cancelled and re-issued. Producer stages that already run keep their fragments and buckets, and the new plan reads those buckets.
- A bucket some consumer has fetched a page of stays with that consumer. Buckets nobody has read may move: to an idle worker, coalesced with small ones, or split by producer task when it is hot (each consumer of the split reads the bucket from a subset of the producer tasks, and the other join side is copied to each).
  - `BucketAssignment` is the coordinator's map from each (bucket, producer task) stream of a stage's hashed inputs to its consumer task, with the guarded `read`, `move`, `split`, and `replan` of the Lean model; a stream counts as read once a consumer task that reads it is leased. `BucketAssignment.fromBytes` packs buckets in order into tasks of about total bytes / max tasks, and splits a bucket larger than that by producer task.
  - Only the probe side of a join may split (`Replanner.splitInput`): the input reached from the stage's root through filters, projections, unnests, and the left sides of inner, left, semi, anti, and cross joins whose right sides read only hashed and broadcast inputs. Each consumer of a split bucket reads those right sides' bucket whole. Aggregations, DISTINCT, windows, and set operations only move whole buckets.
  - With `distributed_skew_join`, the walk also takes the right side of a join whose kind allows it, through a left side that reads only hashed and broadcast inputs (`Replanner.splitInputs`), and of the inputs that may split, the one with the largest bucket splits. A side may split when no row of the other side is emitted per consumer (`Replanner.splitsSide`, the Lean `SplitJoin.splitOk`): the left side of inner, left, semi, anti, and cross joins, and the right side of inner, right, right semi, right anti, and cross joins. This splits a hot key on the probe of a left-built join, such as lineitem's part key under part in TPC-H q8.
- Above a finished build, the switch between broadcast and partitioned joins, join order, and the final aggregation's partition count may change.
  - `Replanner.broadcastSwitch`: a partitioned per-left-row join (or a per-right-row join that builds on its left input) whose build stage turned out small reads that stage's buckets whole in every task, and its probe stage merges into the join's stage (it runs the probe fragment below the join, as many tasks as the probe stage had; the probe stage keeps no task). The build stage's output is read as it was written. The cutter marks such builds `broadcastCandidate` (estimated at most `adaptiveBroadcastRows`), so the coordinator can hold the probe and join stages until the build commits.
- Statistics per committed producer task are rows and bytes per bucket (`StageOutputStats`), from `ExchangeBuffer`'s counters.
- Runtime join filters across stages (`ClusterOptions.joinFilters`, off by default, and `distributed_join_filters`; `JoinFilters`): a partitioned join that drops unmatched probe rows (`Lowering.filteredProbe`), where the probe stage reads only scans and broadcasts and nothing else reads it, and where the build stage is estimated at most `ClusterOptions.joinFilterBuildRows` rows on an integer or date key, holds the probe stage until the build commits. This is the per-edge choice of waiting over streaming. The build's tasks are leased with a `keyColumn` (one of the build stage's hash keys). Each task reports that column's `KeyStats` with its commit: the range, and the distinct keys when there are at most `JoinFilters.MaxKeys`. The coordinator merges them and rewrites the held probe fragment before any lease. A filter over the scan column the probe key comes from keeps only keys in the range, or in the list when the keys have gaps, and a row-group filter on the scan skips groups outside the range. The filter is in the fragment, so every attempt of a probe task reads the same rows (see [Determinism](#determinism)). When a build task reports no statistics (a non-integer value), the probe runs unfiltered. A range covering more than half of the probe column's source range filters nothing, and is dropped. Off by default: at TPC-DS SF10 c4 the filters cut exchanged bytes 13% but saved no wall time, because the probe waits for its build. Turning it on per edge is the D4 choice between waiting and spooling.
- Bloom join filters (`distributed_bloom_join_filters`, on by default, under `distributed_join_filters`; also without `ClusterOptions.joinFilters`): a join filter whose probe stage is estimated at least `JoinFilters.BloomProbeRatio` (4) times its build's rows (`JoinFilters.boundRows`: the most of its table scans' estimated rows and its producer stages' bounds) holds the probe for any build size. The build's leases carry `keyBloomWords` (16 bits per bound row, 8 KB to 16 MB, `KeyBloom.wordsFor`), and each build task also reports a `KeyBloom` of its keys: a blocked Bloom filter with `RowKeyFilter`'s hashing, sent as its non-zero words when under half are set. The coordinator ORs the tasks' filters. When the keys are too many for a list and too wide a range, and the filter estimates at most half the probe column's range in keys at no fewer than `JoinFilters.MinBloomBits` (8) bits each, the probe's fragment reads `range AND InKeyBloom(key, filter)`. TPC-H q9 is the case: its green parts are about 5% of the part keys, spread over all of them, under lineitem. A join of several keys offers a filter per key (`JoinFilters.candidates`); the build reports each key column, and the coordinator applies the one whose filter passes the least of the probe column's range (`passShare`): q9's lineitem join on (partkey, suppkey) filters by partkey. The key filter goes above the probe scan's own filters, which stay fused into its reads. While a probe waits for a build of table scans only, the stages after it are queued after it (`deferred`), so that the probe doesn't lose its slots to a later independent scan for the whole scan (q3's orders stage waited 17 s behind lineitem). A filter has at most 16 MB: builds of more than about 16M keys (q3's 145M orders, q5's ~45M, q16's ~60M parts) get none, yet still hold their probe for the build's duration.
  - With `distributed_large_join_blooms` (on), a filter may take up to 128 MB (`KeyBloom.LargeMaxWords`) and is applied at no fewer than 6 bits per key (`JoinFilters.LargeMinBloomBits`); a probe waits for a build estimated at most half its rows (`LargeBloomProbeRatio`, as lineitem's 6.0B rows are exactly 4 times orders' 1.5B); and the coordinator folds the merged filter to about 16 bits per estimated key (`KeyBloom.folded`: each word ORs the words its index prefixes, exact as a key's word is the top bits of its hash), so that a filter sized for a build's bound (10M suppliers) but holding few keys (q21's 400K Saudi suppliers) probes in cache. TPC-H q3's lineitem then reads only the orders of BUILDING customers before 1995-03-15 (145M keys), and q5's only the 1994 orders of Asian customers, as Trino's dynamic filters do. Each build task allocates its filter in full: up to 128 MB per task and key column.
  - With `distributed_worker_shared_blooms` (on), a probe fragment names a filter of at least 512 KB (`ClusterCoordinator.SharedBloomWords`) by an id (`FragmentTags.InKeyBloomRef`) instead of holding it. The coordinator keeps the filter's bytes with its query run, and a worker fetches and decodes it once for the query's tasks (`CoordinatorApi.bloom`, `POST /cluster/bloom`), dropping it when the query ends. Ids are unique across the coordinator's queries and retries. Without it, each lease carried up to 128 MB and each probe task decoded its own copy: 20 tasks of q3's lineitem moved 2.5 GB from the coordinator and held 1.3 GB per worker.
  - With `distributed_provisional_join_filters` (on), a Bloom filter candidate that isn't worth waiting for by its static bound, and whose build reads other stages, holds its probe provisionally. `JoinFilters.boundRows` bounds the build again with the committed rows of those stages, since `Stats.rows` passes a filter's rows through and a join's are its probe source's. Once that bound is at most `LargeBloomProbeRatio` (or `BloomProbeRatio`) of the probe's rows, the probe waits for the build as above. When the build's producers have all committed and the bound is still too large, the probe runs unfiltered: the coordinator records the `filter-<probe>` decision with no filter, and a replayed decision applies whatever was recorded. TPC-H q21 is the case: its EXISTS and NOT EXISTS lineitem scans probe the l1 build (a Saudi supplier's late lines on F orders, about 74M rows at SF1000), which the cut bounds by all 6B lineitem rows.
  - With `distributed_candidate_join_filters` (on), a probe stage that waits to learn whether its join's build is broadcast is also filtered by that build: its tasks report their keys as above, and when the build stays partitioned, the probe reads only those keys. The probe waits for the build in either case, so the filter needs no row ratio. A switch to broadcast merges the probe into the join and drops the filter. Without it, a declined candidate left its probe unfiltered: TPC-DS q24 at SF1000 exchanged 124 GB of store_sales for a build of 47 MB.
- Each rule is an `Optimization` toggle with an A/B, as in the local engine:
  - `distributed_adaptive_broadcast`: the coordinator holds a candidate's probe and join stages until the build commits, and switches when the build has at most `ClusterOptions.adaptiveBroadcastRows` rows (candidates: builds estimated at most `adaptiveEstimateRows`). Candidates are found again from the current plan after each switch, since a switch may merge one candidate's join stage into another's.
  - `distributed_verified_broadcast` (with `distributed_adaptive_broadcast`): a keyed join whose build the cut would broadcast only by the byte limit (estimated past `broadcastRows`, from a filtered estimate that may be low) is cut partitioned as a `verifyBroadcast` candidate. The coordinator switches it to broadcast when each worker's copies of the build's committed bytes are at most `ClusterOptions.broadcastWorkerBytes` (one per slot), and keeps it partitioned otherwise. Each copy counts its page bytes and the hash index per row. The limit is per worker, the memory the copies take, not the cut's sum over all readers. A verified candidate's join may sit under the partial aggregation, DISTINCT, or limit the cut puts above it (as in `splitInput`); when the coordinator couldn't switch a candidate (no probe stage, or a shared build read directly), the cut broadcasts that join as before. Holding the probe costs little: a broadcast join's task reads its build before its probe anyway. Builds within `broadcastRows` still broadcast at the cut, unchecked.
  - `distributed_verified_broadcast_left` (with `distributed_verified_broadcast` and `distributed_broadcast_left`): the same check for the left input of a keyed join per right row that builds on it (`Join.buildLeft`), such as TPC-H q8's filtered part under lineitem. Its left stage is the candidate, and `Replanner.broadcastSwitch` merges the join's right (probe) stage into the join's stage. A join's right input is checked first: when both inputs are broadcastable only by the byte limit, the right one is the candidate and the left stays partitioned. Without the toggle, such a left input broadcasts only within `broadcastRows`.
  - `distributed_copartitioned_joins`: a stage that only joins exchanged rows and writes each probe row by the key it read it by, into as many buckets, merges into the stage that reads it (`Replanner.copartitioned`, `mergeCopartitioned`), so that a chain of joins on one key exchanges its probe rows once. The reader must join those rows directly: a final aggregation over a merged join would look like a partial one, whose hot buckets may split. The key is traced from the stage's output through filters, projections, and the probe sides of per-left-row joins to a hashed input. The coordinator merges, rather than the cut, since the first join's build may still switch to broadcast, which takes the partitioning away: it waits until no pending candidate involves the two joins, and merges only while neither stage is queued and no probe waits for the merged stage's keys. A split bucket still works, as each consumer reads every other hashed input's bucket whole. TPC-DS q95 at SF1000 wrote 37 GB of web_sales twice by order number.
  - `distributed_broadcast_probe_check` (with `distributed_adaptive_broadcast`): a build that fits also stays partitioned when the tasks' copies of it cost far more than exchanging the probe side. When the copies of all probe tasks reach `ClusterOptions.probeCheckBytes` (64 MB), the coordinator waits until the probe stage's inputs commit, which the probe needs anyway, and estimates the probe's output from their committed rows (`Replanner.outputBytes`). An input's distinct keys shrink with its rows, so that a join filter on it doesn't count twice, and a plan without an estimate of its rows isn't checked. It switches only while the copies are at most the build plus `Replanner.ProbeEstimateMargin` (8) times that estimate, a margin for estimates that are too low. TPC-H q18 is the case: 20 tasks each read every customer (45 MB at SF10) for the few orders its HAVING keeps.
  - `distributed_worker_sized_broadcast` (with `distributed_verified_broadcast`): a build is a verified candidate, right or left, when its estimated copies on one worker (`CutOptions.workerCopies`, the worker's slots, each with the hash index per row, as the coordinator's check counts them) fit `broadcastBytes`, instead of its copies in every task of the cluster. A candidate the coordinator can't switch broadcasts at the cut only within `broadcastBytes` over every task, as before. The cluster-wide count doubled with each doubling of workers, so adding a host turned a broadcast into an exchange of the probe side: on TPC-H SF1000 over two Sparks (2 x 10 slots), q8's filtered part (about 16 MB) stopped being a candidate and lineitem went through a hash exchange. With the toggle on, two alternating rounds: q8 39.3 s against 140.8 s off, q2 7.3 s against 11.4 s, same rows. Gate: `StageCutterTest` (the candidates don't depend on the task count).
  - `distributed_small_source_broadcast` (with `distributed_verified_broadcast`): a join's build of fixed-width columns that only filters and projects a table broadcasts at the cut, unchecked, when its copies on one worker would fit `broadcastBytes` even if the filters kept every row. The check protects against a build far larger than its estimate, which neither a filter nor a long string can cause here, and it costs a short query the wait for the build stage and a second planning step. A build of a larger table, or with a string column, is still checked, however few rows its filter is estimated to keep. TPC-H SF10 on one Spark (two workers of 10 slots, medians of three rounds): q20 673 → 533 ms, the other queries within noise. Gate: `StageCutterTest`.
  - `distributed_partitioned_cte_builds`: a join whose build reads a shared CTE computed once is partitioned when the CTE's body is estimated past the broadcast row limit, however few rows the reader's filters are estimated to keep. The rows of a CTE that isn't computed yet are a guess (`Stats.rows`), so a small estimate says nothing about the build. The coordinator can still switch the join to a broadcast from the build's actual size. A build that aggregates without keys, or takes a small LIMIT, still broadcasts.
  - `distributed_adaptive_buckets`: a stage whose hashed producers all end in an aggregation or a sort (it can read nothing before they finish) is planned when they commit, with buckets mapped by `BucketAssignment.fromBytes` (tasks of at least `minTaskBytes`, at most the cut's task count, hot probe buckets split). With `ClusterOptions.waitForJoinInputs`, a stage with a split input also waits for its streaming producers: the per-edge choice of waiting over streaming, off by default.
  - `distributed_large_task_inputs` (with `distributed_adaptive_buckets`): such a stage gets more tasks than the cut planned when each would read more than `ClusterOptions.maxTaskBytes` (1 GB) by hash, up to one per bucket (`Replanner.maxTasks`). A bucket still splits by producer task only when it is hot for the planned number of tasks, as each part reads the other join side again. The cut plans as many tasks as the cluster has slots, so all of a stage's input was at work at once, each task with a slot's part of the memory, and the tasks spilled to the same disk.
  - `distributed_skew_join`: with `distributed_adaptive_buckets`, a hot bucket may also split on the right side of a join (above). It acts only where the stage is planned from statistics, so on a join over streaming producers only with `waitForJoinInputs`.
- How the coordinator applies a decision (`ClusterCoordinator.QueryRun`): the run keeps its own re-planned `ClusterPlan` (a merged stage's fragment is encoded again); a held stage's tasks are not queued, nor those of stages reading it; a producer leased while its consumer stage is held gets no readers (`TaskLease.readers` is None, so no page is released), and the readers reach its worker in a heartbeat reply once the consumer is planned. A consumer task's lease records its streams as read in the stage's `BucketAssignment`. The coordinator reads the result once the root stage is queued, as re-planning may change its task count.
- Tests: `ReplannerTest` (coalescing, hot-bucket splits, the guards, and the broadcast switch on TPC-H q3, and of a left build on q8); `LocalClusterReplanTest` forces each rewrite (tiny builds, an aggregation's small buckets, a skewed join key) and checks the local engine's rows with the toggle on and off; `ExchangeConformanceTest` replays the model's re-planning walks against `BucketAssignment`, and its join sides (`SplitJoin.lean`) against `Replanner.splitsSide`.

## Mode selection

With `distributed_mode_selection`, a cluster's `ClusterAccelerator` chooses per query whether it runs on the cluster at all, and at which durability (`ModeSelector`, by `ModeOptions`). Without the toggle, every plan given to a cluster runs there. `ModeOptions.distributed`, the accelerator's default, forces every plan onto the cluster too, so callers opt in with `ClusterAccelerator(cluster, ModeOptions())`.

- Input size (`InputSize`): the bytes the optimized runtime plan reads after partition and row-group pruning, summed over its scans' `ScanSplits.bytes` (a Parquet row group's decode estimate) for the columns and filter of each scan. A source that doesn't split counts its estimated rows times the read columns' widths; a scan with neither counts as unsized. A shared CTE's body counts once.
- Rule: local time = bytes / (`scanBytesPerMilli` × local threads); cluster time = `clusterStartMillis` + bytes × `clusterCost` / (`scanBytesPerMilli` × cluster threads), plus the wait for the first worker below. The query runs on the cluster when its bytes are at least `distributeBytes` and the cluster time is lower. Cluster threads are `QueryCluster.threads` (workers × worker threads; an in-process cluster without worker pools shares the process's threads, so it never wins).
- Wait for a worker: when no worker is live and the server starts them itself, the cluster time includes how long a start takes (`QueryCluster.waitMillis`): the median of the last five (`WorkerScaler`), the first of them being `WorkerStarter.startMillis` (3 s for processes on this host, 21 s on ECS, measured at 18 to 24 s on Fargate). It is 0 as soon as one worker is there.
- Past runs of the same query can change the choice: see [Learned choices](#learned-choices).
- Calibration (defaults): `scanBytesPerMilli` 2.2 MB per ms per thread, `clusterCost` 3.2, `clusterStartMillis` 750, `distributeBytes` 32 GiB, `raceBand` 1.5.
  - Measured on one DGX Spark (20 threads) with `engine-bench --cluster`: the local engine against `LocalCluster` at equal threads, every variant matching DuckDB. Each query's `InputSize` is the `input_bytes` column; the fit is least squares of wall time on it.
  - TPC-H and TPC-DS SF1 and SF10, c1/c2/c4/c8 (238 queries): local = 25 ms + bytes / 50 MB per ms (2.5 MB per ms per thread); the cluster's slope is 2.8–2.9 times the local slope, after 49–72 ms. Suite totals: the cluster took 1.9–2.3x the local time on TPC-H and 2.0–3.4x on TPC-DS.
  - SF100, c2/c8 (TPC-H with 122K-row row groups, 119 queries): 2.2 MB per ms per thread; the cluster's slope is 3.2 (c2) to 3.6 (c8) times the local slope, after 0.3–0.5 s. Totals: TPC-H 3.0x/3.7x, TPC-DS 3.4x/4.1x. The cost grows with scale (about 170 GB of exchange per suite), and only large queries reach the threshold, so the defaults use the SF100 fit.
  - `clusterStartMillis` is for worker processes: the two-host TPC-H SF10 run (spark1 + spark2, after #2976) took 22.9 s against 4.2 s locally, about 0.75 s per query beyond the work.
  - Two hosts at the default sizes (2 x 10 slots, 20 tasks, 64 buckets) on TPC-H SF100 (122K-row row groups): 74.9 s against 33.0 s locally on one host's 20 threads, 2.27x with twice the threads. Forcing 20 slots and 40 tasks took 3.01x, and a 2-thread operator pool per worker 5.46x. At the defaults, scan-only q1 and q6 run 0.8x–1.2x the local time; queries that hash lineitem through an exchange (q8, q9 move about 30 GB) stay 4–6x. In a profile of a worker at 20 slots (q1, q6, q8, q9), about one third of its CPU went to exchange: scattering rows into buckets (`BucketRows.append`), copying page bytes, and socket reads and writes. Copying large batches a column at a time (`distributed_exchange_scatter`) brought the defaults to 65.7 s, 2.0x the local time: 67.3 s with it off, over two alternating rounds each. q6, q9, q12, and q20 gained 5–17%. In a worker's profile over the 22 queries, `ExchangeSink.add` fell from 10.2% to 8.4% of the CPU, and its row copies (`BucketRows`, `ColumnRows`) fell from 6.8% to 3.7%. Streaming fetched pages to and from the HTTP body, instead of copying an answer into one array on each side, measured 1.6–4% slower and was dropped: the client's stream hand-off between threads cost more than the copies it saved, and zeroing new arrays didn't drop.
  - So the cluster wins only with more than 3.2x the local engine's threads: with 20 local threads, 80 cluster threads break even at about 165 GB of decode bytes (TPC-DS q67 reads 100 GB at SF100). The rule keeps every measured query local, as the runs did. `distributeBytes` only skips sizing noise below that.
- Durability: `durable` when the query runs on the cluster, the cluster has an exchange store, and the cluster time is at least `durableMillis`; `none` otherwise. The coordinator runs the query at the chosen durability (`ClusterPlan.withDurability`); a forced mode without a forced durability keeps `ClusterOptions.durability`, unless that is `none` and the cluster has an exchange store: then the same rule applies (`sizesForced`).
- Overrides: `ModeOptions.withMode` and `withDurability`. With a forced mode the input is sized (which reads the scans' footers) only when the durability depends on it. `durableMillis` is 1 hour by default, chosen from the [SF1000 measurements](#durable-mode): `durable` slows every query it runs, and saves time only for those about as long as the time between two losses of a worker. `wvlet server` has no option for it, and only tests set another value (`ServerClusterConfig.withDurableAfter`). Below the limit, a query fails when the server restarts.
- Only scans of sources another process can re-open (`TableSource.descriptor`) are split for sizing; others (shared CTE and subquery results among them) count their estimated rows, since splitting a shared result would compute it.
- A plan kept local is declined before lowering (`PlanAccelerator.offers`): the planner lowers it, its CTE bodies, and its plan-time CTE re-planning as if there were no accelerator. Plan-time subqueries lowered before the root are decided each on its own.
- Racing (`distributed_race_local`): past `distributeBytes`, a query whose local and cluster estimates are within `raceBand` of each other runs on both (`ExecutionMode.Race`). The planner lowers the root for the cluster first (`PlanAccelerator.races`), then on the CPU as if declined, and wraps both in `RaceOp`. The local side runs on the query's thread as a nested query (`QueryToken.asQuery`), the cluster side on a thread of its own; the first to finish returns its rows.
  - The local side winning cancels the cluster query (`ClusterCancel`): the coordinator fails the run and ends it, and its workers stop its tasks and drop its buffers and spools at their next heartbeat. The race returns after the cluster query ended.
  - The cluster winning cancels the local side's token, so its pool tasks stop at their next check, and its operators close (memory and spill files released) before the rows return; the interrupt that cancellation leaves is cleared, so the enclosing query isn't cancelled.
  - A side that fails leaves the other to finish. A cluster side that fails because workers don't see a table's folder has it remembered (`HiddenTables`), so later queries don't race. Cancelling the enclosing query cancels both. A forced race without the toggle runs on the cluster.
  - An interrupt of the query's thread (a server cancelling it) cancels both sides.
  - The local side plans as the local engine does, so shared CTEs its joins read are computed at plan time, before either side starts; the cluster side loses that head start on such queries.
  - Known limitation: a cancelled durable query's prefix is purged when the run ends, while its workers may still be writing until their next heartbeat.
- Tests: `WvletServerClusterTest` (a repeated query moving to the faster engine on worker processes, and not with learning off), `WorkerScalerTest` (a query sent to the cluster only once a worker is there). `ClusterModeTest` (learned choices, sizing, local and cluster choices, overrides, the toggle off, a local choice planning as the local engine does, the durability rule, one cluster running a `none` and a `durable` query, a durable query refused without a store). `ClusterRaceTest` (each side winning, with no attempt or spool file left on the workers and the losing local side closed; a planned race; the toggle off; the race band).

### Query templates

A repeated query is recognized by its template (`engine/dispatch/QueryTemplates`), so that its past runs can tell how it will run.

- A template is a version and the SHA-256 of the owner, the profile, and the compiled plan in a normal form. The normal form holds names of tables and columns, and is never stored, logged, or sent: only the hash leaves `QueryTemplates`.
- It comes from the compiler's plan with models expanded, not from the engine's bound plan, which has already computed subqueries into constants and doesn't exist for a query that runs on Trino.
- Left out: literals, the values of `in` lists and `values`, limits, aliases, the order of `and` conditions, and dates in the names of tables and files. Columns are written as the expressions that compute them, so subqueries, `with` queries, models, and flow steps give the template of the SQL query they stand for.
- A window or aggregate function is written with the rows it reads, which are other rows after a limit, a `group by`, or a join. An expression computed below an outer join is marked, since it is null in the rows without a match.
- When the rules can't tell what a name or node means, it is written as it stands, so that a query gets two templates rather than two queries one. A template that two queries share by mistake makes a prediction worse, and never changes rows: it must not decide more than where a query runs.
- Raise `QueryTemplates.Version` when the hash of a query changes. `QueryTemplatesTest` keeps one hash as it is.
- A flow stage also has a template of its project, flow, and stage names, which holds when its query is edited. The id of a run or an attempt is never part of a template.
- `PlanFeatures` holds the numbers of the plan: scans, joins, aggregates, sorts, and windows, and from the engine the input bytes after pruning and the input rows, which are absent when a table doesn't tell them.

### Learned choices

`DispatchPolicy` (`engine/dispatch`) chooses among the engines that can run a query, from the past runs of its template. In a server, mode selection asks it (`ModeSelector.learn`) with the size rule's choice as the default.

- It is a function without I/O, clock, or randomness: `DispatchRequest` holds the history, the engines, and the time.
- It needs the latest ten runs of the template on each engine, and the number of each run among all of the template's.
- The caller gives only engines that return the same rows, and only runs that the user may see.
- An engine's prediction comes from the template's own runs, or else from similar plans, or else from the size rule (`PredictionBasis`). An unknown input size scales nothing.
- The default engine stays without a clear gain. An engine that ran out of memory or time isn't used for the next run, and is avoided until `failureAge` has passed, doubled for each further failure, and the query ran elsewhere a few times. Only a run on an input of about the same size clears a failure. A query that failed for another reason says nothing about its engine.
- Trials are off by default (`DispatchOptions.trials`). A trial is the only run of the query, never a second one.
- Mode selection with it:
  - `distributed_learned_modes` off, `clusterLearning: off`, a forced mode (`clusterMode`, `use device`, a queue's target), no worker, or no past run each leave the size rule's choice as it was.
  - Only the plan of the whole query is changed (`PlanAccelerator.offersQuery`). The past runs say nothing about a subquery computed while planning.
  - The runs come from the job store ([Usage history](jobs.md#usage-history)) through `QueryProgressMonitor.history`, and only when they can change the choice. A query that can't read them runs without them. Runs outside a server have none.
  - Durability follows the predicted cluster time instead of the size rule's. The wait for a first worker is added to every prediction of the cluster, since past runs count it as time in the queue (`QueryProgressMonitor.workerAwaited`).
  - A run that used both engines (a race, or a plan that the cluster ran in part) teaches nothing. A race goes on until past runs tell the cluster's time, or that it failed.
  - A query that fails while the server computes a part of it for planning counts as a failure of the local engine.
  - The reason is at the end of the line that says where the query runs, in the query's details and in `explain`.
- Bars, checked by `DispatchSimulationTest` on simulated engines with noise, growing data, wrong statistics, rare long runs, sudden changes, and little memory: with trials, in total within 10% of the best engine per query from the fourth run on, and better than each single engine. Change the policy only with these passing.
- Known limitation: when an engine that a query doesn't use becomes faster, the policy sees it at the next comparison, after 20 runs on another engine or more. An engine known to be slower is compared less often.

## Scaling

The cluster is measured as scaling, from one host to two, on data one host can't hold in memory. It isn't measured as parity with the local engine.

- Setup: TPC-H SF1000 as Parquet (337 GB per host: DuckDB `dbgen` in 500 steps, 500 files per large table, 122,880-row row groups, Snappy), at the same path on spark1 and spark2. `engine-bench dist --skip-local`, one cold run per query with page caches dropped per configuration, default slots (10 per worker), 48 GB worker heaps, and `distributed_mode_selection` and `distributed_race_local` off.
- `main` at 9102c5029: one host 728 s, two hosts 392 s (1.86x, page caches dropped once per configuration; `main4one.tsv`, `main4h1.tsv`, `main4h2.tsv`). On one and two hosts, every query returns the same rows (`digest` column) as the local engine. Per-query times are in the [comparison table](#comparison-with-trino-and-spark).
- With the page caches of both hosts dropped before every query, as Trino's and Spark's runs do (`--before-query`), two hosts take 433 s (424 and 443 s in two runs; 9102c5029, same rows). The 41 s over 392 s are about 30 s of tables that had stayed cached from the previous query, plus one slow q10 run (59 s against 35 s).
- Per query, 2-host speedup: q15 2.13, q20 2.05, q17 2.04, q14 2.01, q3 2.00, q13 1.96, q21 1.96, q18 1.95, q19 1.94, q7 1.90, q2 1.88, q10 1.86, q8 1.83, q1 1.78, q12 1.73, q5 1.72, q11 1.67, q9 1.66, q6 1.66, q4 1.60, q16 1.54, q22 1.52. The lowest, q16 and q22, take under 10 s on one host, mostly fixed planning and stage start.
- Known next steps: the queries where Trino leads (see [Comparison with Trino and Spark](#comparison-with-trino-and-spark)). Reusing a source's listing across queries needs the coordinator to pin the files it planned with. Check that Wvlet's q19 lineitem scan gets the filters Spark derives from its `or` branches.

### TPC-DS SF1000

All 99 queries on the same two hosts, measured on 2026-12-22: one host 1,786.4 s, two hosts 998.2 s (1.79x), with no failed query and no lost worker.

- Build: 6cf094893, a local merge of `develop` at cfaa34aa0 with the branches of #3569 and #3571, which have both merged since.
- Data: 326 GB of Parquet per host, the same files on both, generated in steps by `wvlet-bench/scripts/gen_tpcds.py`. No keys are declared.
- Runs: `engine-bench dist --suite tpcds --skip-local --expected-rows`, 10 slots and a 48 GB heap per worker, a 24 GB coordinator heap, and `distributed_mode_selection` and `distributed_race_local` off. Each query ran once per configuration, in five chunks. The data's page cache was dropped at the start of each chunk, not before each query, so later queries of a chunk may read cached tables. Single runs vary: between two one-host suites, four queries whose stages hadn't changed took at least 15% longer, so small differences and the speedup of one query say little.
- Rows: every query returns DuckDB's rows on one and on two hosts (floating-point values within the benchmark's small relative tolerance). 94 match in the order the query asks for. In q18, q44, q65, q71, and q73, only rows that tie on the ORDER BY keys are in another order. The benchmark of this build reported q71 as `order_unverified`, because it didn't match the key `i_brand_id` to its output column `brand_id`; a separate check found the same 209,234 rows, sorted by the query's keys.
- q78's reference: DuckDB ran out of memory on q78 as written, so its rows were computed in 8 partitions of the item key, which every join of the query includes. At SF1 that gives the same rows as the whole query.
- Slower on two hosts: q01 (12.3 s to 14.5 s), and q12, q20, q21, q32, q41, and q91, each by less than 0.2 s on a query under 2.5 s.
- q01, q04, q11, and q74 gained little or nothing from the second host (q04 1.10x, q11 1.14x, q74 1.06x). In all four, a join stage broadcast filtered reads of a large shared CTE to every task, on a guess of the CTE's rows, so a second host doubled the copies. `distributed_partitioned_cte_builds` (#3576), which came after this suite, partitions such joins. The table and totals here are without it. With it on and off (build a188df3a4, two interleaved runs of each, all rows equal to DuckDB's):

  | Query | 1 host, on (s) | 1 host, off (s) | 2 hosts, on (s) | 2 hosts, off (s) |
  | --- | ---: | ---: | ---: | ---: |
  | q01 | 6.3, 6.4 | 12.3, 12.2 | not measured | not measured |
  | q04 | 46.6, 46.7 | 60.8, 60.7 | 31.4, 30.6 | 52.2, 54.2 |
  | q11 | 29.2, 28.8 | 38.2, 38.5 | 16.5, 14.1 | 28.0, 29.8 |
  | q74 | 19.4, 19.6 | 28.1, 28.4 | 10.8, 10.9 | 25.3, 26.3 |
  | q23 | 264.5, 258.0 | 231.7, 227.9 | not measured | not measured |

  q23's rows above are from before `count_join_duplicates` (#3623). Its join with the frequently sold items matched every sale with each date on which the item sold often, and the join walked them all, with 68% of the stage's samples there. The pass groups that build by item and carries a count. On one host, q23 then takes 197.7 to 199.9 s with partitioned builds and 185.9 to 189.8 s without (three runs each, build d45e3fa6 or earlier; 268 to 270 s and 242 to 244 s with only the pass off). The 11 s left aren't in the join but in a stage before it that is the same in both plans: with partitioned builds its 10 tasks run at once, while without them other stages take some of the slots. With 8 slots both take 180 to 191 s. At SF10 the suite total is the same with `distributed_partitioned_cte_builds` on or off.

| Query | 1 host (s) | 2 hosts (s) | Query | 1 host (s) | 2 hosts (s) | Query | 1 host (s) | 2 hosts (s) |
| --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: |
| q01 | 12.3 | 14.5 | q34 | 3.5 | 2.0 | q67 | 228.4 | 105.3 |
| q02 | 5.6 | 3.6 | q35 | 6.6 | 4.5 | q68 | 23.2 | 6.9 |
| q03 | 7.2 | 4.1 | q36 | 6.3 | 3.5 | q69 | 10.0 | 3.3 |
| q04 | 53.4 | 48.6 | q37 | 4.4 | 3.6 | q70 | 5.8 | 3.1 |
| q05 | 21.3 | 11.5 | q38 | 14.5 | 8.1 | q71 | 7.9 | 3.5 |
| q06 | 4.7 | 3.4 | q39 | 1.1 | 1.0 | q72 | 26.8 | 12.3 |
| q07 | 9.1 | 5.0 | q40 | 1.5 | 1.5 | q73 | 6.0 | 2.6 |
| q08 | 6.4 | 3.2 | q41 | 1.3 | 1.5 | q74 | 28.1 | 26.5 |
| q09 | 19.4 | 11.5 | q42 | 8.1 | 4.9 | q75 | 64.6 | 29.6 |
| q10 | 4.8 | 2.8 | q43 | 7.6 | 4.2 | q76 | 16.8 | 6.9 |
| q11 | 35.6 | 31.1 | q44 | 8.0 | 5.4 | q77 | 11.7 | 4.7 |
| q12 | 1.3 | 1.4 | q45 | 3.8 | 3.2 | q78 | 201.9 | 69.9 |
| q13 | 21.9 | 10.4 | q46 | 9.6 | 4.5 | q79 | 13.5 | 6.8 |
| q14 | 43.0 | 25.2 | q47 | 20.9 | 10.5 | q80 | 14.6 | 12.4 |
| q15 | 1.6 | 1.1 | q48 | 16.7 | 7.4 | q81 | 9.9 | 6.0 |
| q16 | 7.9 | 6.8 | q49 | 14.3 | 7.0 | q82 | 16.7 | 9.8 |
| q17 | 11.1 | 7.2 | q50 | 10.9 | 6.1 | q83 | 2.8 | 2.3 |
| q18 | 11.1 | 6.5 | q51 | 18.7 | 12.1 | q84 | 1.1 | 1.0 |
| q19 | 8.2 | 3.8 | q52 | 4.8 | 2.3 | q85 | 5.4 | 3.7 |
| q20 | 0.3 | 0.4 | q53 | 6.6 | 3.4 | q86 | 2.2 | 1.4 |
| q21 | 2.4 | 2.4 | q54 | 5.3 | 4.3 | q87 | 15.9 | 9.1 |
| q22 | 2.5 | 2.0 | q55 | 3.4 | 1.9 | q88 | 5.9 | 2.5 |
| q23 | 248.2 | 141.6 | q56 | 6.2 | 4.3 | q89 | 7.2 | 3.9 |
| q24 | 23.7 | 16.4 | q57 | 3.9 | 2.8 | q90 | 0.8 | 0.6 |
| q25 | 9.5 | 7.6 | q58 | 15.0 | 8.3 | q91 | 0.7 | 0.7 |
| q26 | 2.1 | 1.3 | q59 | 17.4 | 7.6 | q92 | 1.3 | 0.7 |
| q27 | 7.5 | 4.6 | q60 | 7.5 | 4.5 | q93 | 10.6 | 6.1 |
| q28 | 21.4 | 17.6 | q61 | 16.6 | 11.4 | q94 | 5.7 | 4.1 |
| q29 | 28.0 | 15.1 | q62 | 3.2 | 2.2 | q95 | 28.2 | 23.0 |
| q30 | 2.4 | 1.8 | q63 | 6.1 | 3.4 | q96 | 5.0 | 2.4 |
| q31 | 7.8 | 5.3 | q64 | 44.6 | 23.1 | q97 | 29.6 | 15.7 |
| q32 | 0.3 | 0.3 | q65 | 18.6 | 11.9 | q98 | 5.3 | 3.2 |
| q33 | 6.1 | 4.0 | q66 | 4.4 | 2.2 | q99 | 3.1 | 1.6 |
| Total | 1,786.4 | 998.2 | | | | | | |

### SF1000 on S3 with cloud workers

All 22 TPC-H and 99 TPC-DS queries on 2 and on 4 AWS workers that read the files from S3, and on 2 of them from local NVMe, measured on 2026-12-24.

- Build: `develop` at 89a920110, with the benchmark's `run_ms` column added.
- Workers: r8gd.8xlarge (32 Graviton4 vCPUs, 256 GB, 15 Gbps network, local NVMe), 16 slots and a 200 GB heap each, in one availability zone of the bucket's region. The coordinator runs no tasks. It was an r8g.2xlarge for S3, and a third r8gd.8xlarge for the local files.
- Data: the files of the two-host runs above, 7,517 files and 662 GiB (710 GB; the sizes per host above are in GiB), with 500 files per large table.
- Runs: `engine-bench dist --skip-local --runs 1`, so each query runs twice in a row. Cold is the first run and warm the second. Workers don't keep S3 data between runs, so the warm run reads it again, and only the footers of smaller tables and compiled code carry over. "NVMe uncached" is one run per query with page caches dropped before it. "NVMe cached" is a second run without dropping, which still read part of its data from disk. `distributed_mode_selection` and `distributed_race_local` are off.
- Rows: every query matches DuckDB's rows in every configuration. In TPC-H q11 and TPC-DS q18, q44, q65, q71, and q73, only tied rows are in another order. No query failed, no worker was lost, and the logs show no retry or S3 throttling.

| Suite | Configuration | Cold or uncached (s) | Warm or cached (s) |
| --- | --- | ---: | ---: |
| TPC-H | S3, 2 workers | 1,048.7 | 936.1 |
| TPC-H | S3, 4 workers | 680.9 (1.54x) | 589.9 (1.59x) |
| TPC-H | NVMe, 2 workers | 361.3 | 212.5 |
| TPC-DS | S3, 2 workers | 2,409.7 | 2,177.1 |
| TPC-DS | S3, 4 workers | 1,811.1 (1.33x) | 1,673.4 (1.30x) |
| TPC-DS | NVMe, 2 workers | 790.5 | 516.0 |

What limits it, from one-second samples of each host:

- S3 reads are bound by the network and by waiting, not by CPU. On 2 workers, S3 takes 2.9 to 3.0 times as long as uncached NVMe. CPU averaged about 20% on 2 workers and 14 to 18% on 4, against 28% from uncached NVMe and 54% from cached files.
- With 4 workers, the time at a full network halves or better. The time when the workers received more than 1.6 GB/s on average, of the card's 1.9 GB/s, fell from 443 s to 206 s on TPC-H and from 916 s to 367 s on TPC-DS (warm runs).
- The time when every worker is idle doesn't shrink as much: 161 s to 104 s on TPC-H, and 501 s to 398 s on TPC-DS. That is why the speedup is 1.3x to 1.6x, and why TPC-DS, with many short queries, gains less.
- Most of the idle time is the coordinator reading Parquet footers: 99 s and 62 s on TPC-H (11% of the warm runs), and 354 s and 304 s on TPC-DS (16% and 18%). It is counted as the time when workers are idle while the coordinator receives data. With local files it is 1 s. This build kept the footers of at most 256 remote files, so a query on a 500-file table read all its footers again: 90 MB for lineitem and 61 MB for store_sales. `remote_footer_cache_chunks` (#3793), which came after this build, keeps them across queries. Its effect is in [SF1000 on S3 with the footer cache](#sf1000-on-s3-with-the-footer-cache).
- TPC-H q16 and nine TPC-DS queries are slower on 4 workers by 0.3 to 1.4 s (warm): q01, q15, q20, q21, q22, q32, q83, q84, and q91. Each takes under 10 s on 2 workers.

TPC-H, in seconds:

| Query | 2 workers, S3 cold | 2 workers, S3 warm | 4 workers, S3 cold | 4 workers, S3 warm | 2 workers, NVMe uncached | 2 workers, NVMe cached |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| q1 | 42.8 | 21.7 | 33.1 | 12.0 | 9.8 | 4.9 |
| q2 | 46.7 | 9.6 | 33.5 | 8.8 | 4.3 | 1.6 |
| q3 | 80.7 | 56.8 | 58.8 | 33.8 | 21.4 | 12.1 |
| q4 | 40.1 | 39.9 | 22.3 | 20.1 | 9.3 | 7.4 |
| q5 | 65.1 | 63.1 | 37.9 | 41.1 | 25.0 | 13.9 |
| q6 | 20.4 | 19.7 | 13.8 | 12.7 | 6.9 | 2.4 |
| q7 | 61.7 | 61.7 | 38.0 | 36.3 | 25.3 | 12.7 |
| q8 | 66.6 | 63.9 | 43.8 | 46.1 | 23.1 | 12.0 |
| q9 | 81.8 | 80.0 | 55.7 | 55.9 | 33.3 | 24.9 |
| q10 | 58.3 | 59.0 | 37.1 | 35.8 | 26.6 | 22.4 |
| q11 | 13.6 | 11.7 | 12.5 | 9.2 | 6.6 | 6.3 |
| q12 | 38.7 | 36.5 | 24.2 | 21.2 | 11.2 | 7.1 |
| q13 | 28.7 | 24.8 | 16.8 | 17.7 | 13.3 | 12.1 |
| q14 | 43.5 | 44.4 | 27.4 | 24.1 | 16.8 | 7.1 |
| q15 | 30.9 | 32.0 | 19.4 | 18.4 | 12.5 | 3.9 |
| q16 | 16.0 | 9.5 | 15.8 | 10.9 | 4.3 | 3.9 |
| q17 | 36.5 | 37.6 | 24.6 | 24.0 | 14.3 | 3.9 |
| q18 | 49.6 | 47.2 | 28.2 | 28.2 | 15.6 | 13.6 |
| q19 | 50.5 | 49.8 | 33.3 | 31.0 | 19.2 | 5.6 |
| q20 | 54.2 | 50.3 | 32.6 | 30.6 | 18.8 | 5.9 |
| q21 | 104.6 | 105.0 | 61.6 | 62.2 | 39.5 | 25.3 |
| q22 | 17.5 | 11.9 | 10.5 | 9.9 | 4.3 | 3.6 |
| Total | 1,048.7 | 936.1 | 680.9 | 589.9 | 361.3 | 212.5 |

TPC-DS, in seconds:

| Query | 2 workers, S3 cold | 2 workers, S3 warm | 4 workers, S3 cold | 4 workers, S3 warm | 2 workers, NVMe uncached | 2 workers, NVMe cached |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| q01 | 37.2 | 7.1 | 22.9 | 7.7 | 6.4 | 2.5 |
| q02 | 53.3 | 11.6 | 24.7 | 9.3 | 3.1 | 1.6 |
| q03 | 31.7 | 12.2 | 18.3 | 8.7 | 4.6 | 2.7 |
| q04 | 47.4 | 47.4 | 38.0 | 37.7 | 23.2 | 17.0 |
| q05 | 74.5 | 42.2 | 54.3 | 32.7 | 13.8 | 7.5 |
| q06 | 22.5 | 15.1 | 15.8 | 13.0 | 3.3 | 2.0 |
| q07 | 28.8 | 24.0 | 18.9 | 15.9 | 8.4 | 2.8 |
| q08 | 20.3 | 19.2 | 15.1 | 15.0 | 5.3 | 2.2 |
| q09 | 15.9 | 16.4 | 11.1 | 10.9 | 8.3 | 7.3 |
| q10 | 25.8 | 23.2 | 22.1 | 20.5 | 4.5 | 2.5 |
| q11 | 35.9 | 34.9 | 26.8 | 27.2 | 16.1 | 9.6 |
| q12 | 5.0 | 5.1 | 5.0 | 4.4 | 1.3 | 0.7 |
| q13 | 34.5 | 33.9 | 23.9 | 22.6 | 12.5 | 5.2 |
| q14 | 86.1 | 82.7 | 61.3 | 59.8 | 20.5 | 16.8 |
| q15 | 8.5 | 8.8 | 9.4 | 9.1 | 1.1 | 1.0 |
| q16 | 17.9 | 15.7 | 15.9 | 14.7 | 6.3 | 5.6 |
| q17 | 26.5 | 24.9 | 23.9 | 22.4 | 8.5 | 5.8 |
| q18 | 28.0 | 27.1 | 21.5 | 20.7 | 8.8 | 4.9 |
| q19 | 18.7 | 18.2 | 14.3 | 13.9 | 5.3 | 2.0 |
| q20 | 4.6 | 4.4 | 4.9 | 5.1 | 0.6 | 0.5 |
| q21 | 16.1 | 2.6 | 14.6 | 3.0 | 0.7 | 0.3 |
| q22 | 3.5 | 3.4 | 3.9 | 4.4 | 1.0 | 0.9 |
| q23 | 77.0 | 77.4 | 56.9 | 55.1 | 49.0 | 48.1 |
| q24 | 47.1 | 42.7 | 35.1 | 34.0 | 14.3 | 10.7 |
| q25 | 28.9 | 29.7 | 25.0 | 23.9 | 10.1 | 5.5 |
| q26 | 9.6 | 9.3 | 8.4 | 8.3 | 1.3 | 0.9 |
| q27 | 23.1 | 23.0 | 19.0 | 17.1 | 7.9 | 2.4 |
| q28 | 40.4 | 39.4 | 23.2 | 21.7 | 9.7 | 7.0 |
| q29 | 36.0 | 36.3 | 29.7 | 29.0 | 17.4 | 10.5 |
| q30 | 11.7 | 7.7 | 12.2 | 7.6 | 1.9 | 1.2 |
| q31 | 23.3 | 21.8 | 16.1 | 16.1 | 6.0 | 2.8 |
| q32 | 4.7 | 4.6 | 4.8 | 5.0 | 0.4 | 0.4 |
| q33 | 26.4 | 26.0 | 20.8 | 20.5 | 6.8 | 3.1 |
| q34 | 15.9 | 15.7 | 11.8 | 11.7 | 4.0 | 1.5 |
| q35 | 26.3 | 24.7 | 20.5 | 20.4 | 4.6 | 3.5 |
| q36 | 18.6 | 19.0 | 12.8 | 12.5 | 7.2 | 2.0 |
| q37 | 14.0 | 11.3 | 12.0 | 10.0 | 3.0 | 2.6 |
| q38 | 23.5 | 23.4 | 18.8 | 18.9 | 6.7 | 6.0 |
| q39 | 3.0 | 2.8 | 2.9 | 2.7 | 1.1 | 0.8 |
| q40 | 10.6 | 7.7 | 9.9 | 7.6 | 1.4 | 1.3 |
| q41 | 0.8 | 0.8 | 0.9 | 0.8 | 0.2 | 0.2 |
| q42 | 12.6 | 12.5 | 8.6 | 8.6 | 3.8 | 1.3 |
| q43 | 20.3 | 20.3 | 12.9 | 13.9 | 6.6 | 1.8 |
| q44 | 27.0 | 27.8 | 19.4 | 20.0 | 7.0 | 2.7 |
| q45 | 9.7 | 9.1 | 8.6 | 8.3 | 2.0 | 1.4 |
| q46 | 27.6 | 28.7 | 20.6 | 20.3 | 9.2 | 2.4 |
| q47 | 24.3 | 24.9 | 15.7 | 15.8 | 8.8 | 6.2 |
| q48 | 27.7 | 27.2 | 19.3 | 20.0 | 10.0 | 4.7 |
| q49 | 48.6 | 44.7 | 37.1 | 30.6 | 12.2 | 3.5 |
| q50 | 19.3 | 18.3 | 14.5 | 17.3 | 6.0 | 4.9 |
| q51 | 21.8 | 20.7 | 16.1 | 16.0 | 10.0 | 7.3 |
| q52 | 12.3 | 12.5 | 9.0 | 8.4 | 3.8 | 1.3 |
| q53 | 19.4 | 19.5 | 12.5 | 12.6 | 6.5 | 1.5 |
| q54 | 27.6 | 26.9 | 22.4 | 22.6 | 6.5 | 3.4 |
| q55 | 12.7 | 12.3 | 9.1 | 9.2 | 3.7 | 1.3 |
| q56 | 24.6 | 24.4 | 20.2 | 21.3 | 6.7 | 3.3 |
| q57 | 6.9 | 6.6 | 6.8 | 6.5 | 1.9 | 2.0 |
| q58 | 27.7 | 26.8 | 18.6 | 19.2 | 7.8 | 4.7 |
| q59 | 19.3 | 19.0 | 13.4 | 14.3 | 7.1 | 3.8 |
| q60 | 27.0 | 25.9 | 21.8 | 20.3 | 7.1 | 3.2 |
| q61 | 31.5 | 30.6 | 21.0 | 20.5 | 9.7 | 3.9 |
| q62 | 5.0 | 3.9 | 3.6 | 3.5 | 1.0 | 1.0 |
| q63 | 19.9 | 19.9 | 12.5 | 13.4 | 6.5 | 1.5 |
| q64 | 59.5 | 50.4 | 41.5 | 38.9 | 21.4 | 13.8 |
| q65 | 23.9 | 23.8 | 16.3 | 16.4 | 10.5 | 6.5 |
| q66 | 13.0 | 11.4 | 10.0 | 9.2 | 2.2 | 1.2 |
| q67 | 75.9 | 71.2 | 63.6 | 56.4 | 60.7 | 55.2 |
| q68 | 30.1 | 30.0 | 21.5 | 20.2 | 10.7 | 8.6 |
| q69 | 24.0 | 23.4 | 22.9 | 22.9 | 4.9 | 3.5 |
| q70 | 15.1 | 15.5 | 10.4 | 10.1 | 4.7 | 1.7 |
| q71 | 21.9 | 21.3 | 16.5 | 16.0 | 5.4 | 2.6 |
| q72 | 23.6 | 19.3 | 22.6 | 18.4 | 9.1 | 8.6 |
| q73 | 16.4 | 16.3 | 11.6 | 11.8 | 4.1 | 1.5 |
| q74 | 25.1 | 25.3 | 18.7 | 19.0 | 11.2 | 8.3 |
| q75 | 65.4 | 58.5 | 44.5 | 40.8 | 26.6 | 17.8 |
| q76 | 31.9 | 32.4 | 22.9 | 22.7 | 11.0 | 4.0 |
| q77 | 43.8 | 37.4 | 32.0 | 27.2 | 9.3 | 2.8 |
| q78 | 66.5 | 68.8 | 53.0 | 51.2 | 40.7 | 36.6 |
| q79 | 27.4 | 26.4 | 17.6 | 17.3 | 9.2 | 3.0 |
| q80 | 44.5 | 44.3 | 30.9 | 30.7 | 13.1 | 6.4 |
| q81 | 8.1 | 8.6 | 8.0 | 7.9 | 1.7 | 1.6 |
| q82 | 16.3 | 14.6 | 12.7 | 13.7 | 6.3 | 5.9 |
| q83 | 10.5 | 8.5 | 13.0 | 9.5 | 1.7 | 1.5 |
| q84 | 8.5 | 8.5 | 9.1 | 9.4 | 1.0 | 1.0 |
| q85 | 16.1 | 16.3 | 13.5 | 13.2 | 3.5 | 2.2 |
| q86 | 5.1 | 5.1 | 4.1 | 4.0 | 1.2 | 0.9 |
| q87 | 23.3 | 23.7 | 19.3 | 19.5 | 7.0 | 6.4 |
| q88 | 11.6 | 11.6 | 8.2 | 8.8 | 2.9 | 1.3 |
| q89 | 21.2 | 19.6 | 13.2 | 12.9 | 6.5 | 2.2 |
| q90 | 4.4 | 3.6 | 3.8 | 3.3 | 0.7 | 0.5 |
| q91 | 9.0 | 8.1 | 8.9 | 8.5 | 0.9 | 0.8 |
| q92 | 4.8 | 4.7 | 4.0 | 4.7 | 1.1 | 0.6 |
| q93 | 22.8 | 22.8 | 16.9 | 17.6 | 7.8 | 4.6 |
| q94 | 14.0 | 12.4 | 11.6 | 11.3 | 4.5 | 3.4 |
| q95 | 17.4 | 16.4 | 16.3 | 15.9 | 9.7 | 9.2 |
| q96 | 11.4 | 11.2 | 8.1 | 8.8 | 2.9 | 1.0 |
| q97 | 21.8 | 21.4 | 16.9 | 16.6 | 10.7 | 8.9 |
| q98 | 12.7 | 12.5 | 9.8 | 9.5 | 4.0 | 1.6 |
| q99 | 6.2 | 5.9 | 6.1 | 5.4 | 1.2 | 1.1 |
| Total | 2,409.7 | 2,177.1 | 1,811.1 | 1,673.4 | 790.5 | 516.0 |

### SF1000 on S3 with the footer cache

The 2-worker runs of [SF1000 on S3 with cloud workers](#sf1000-on-s3-with-cloud-workers), repeated a few hours later on the same instance types, files, and settings with a build that keeps the footers of large S3 tables across queries (#3793, `remote_footer_cache_chunks`).

| Suite, 2 workers | Before (89a920110) | After (ac359ab78) | Change |
| --- | ---: | ---: | ---: |
| TPC-H, cold | 1,048.7 s | 810.0 s | -23% |
| TPC-H, warm | 936.1 s | 724.8 s | -23% |
| TPC-DS, cold | 2,409.7 s | 1,618.1 s | -33% |
| TPC-DS, warm | 2,177.1 s | 1,489.6 s | -32% |

- 120 of the 121 queries are clearly faster warm; q41 stays at 0.8 s. All rows match DuckDB's again, with the same queries' tied rows in another order, and no retry or S3 throttling is logged.
- The footer cache explains the gain where it was tested. 14 short TPC-DS queries (q03, q07, q15, q20, q32, q37, q42, q52, q55, q82, q84, q91, q92, q98) ran once more on the new build with only `remote_footer_cache_chunks` off: 154.9 s warm, against 151.0 s before and 86.7 s with it on. The other queries weren't run with it off.
- The coordinator's wait for footers is nearly gone from warm runs. The time when every worker is idle fell from 161 s to 21 s on TPC-H and from 501 s to 16 s on TPC-DS, and the part of it in which the coordinator receives data from 99 s to 4 s and from 354 s to 8 s. The totals fell by more than that, 211 s and 688 s. Workers read footers too, while other workers are busy, which this measure doesn't count; that is a likely reason, not a measured one.
- Against Trino's cold runs on 2 workers ([Trino at SF1000 on S3](#trino-at-sf1000-on-s3)), Wvlet now takes 0.59x the time on TPC-H and 0.33x on TPC-DS, and Trino is ahead on 2 of 22 and 7 of 99 queries, down from 9 and 22.
- Not measured: 4 workers with the footer cache.

TPC-H, in seconds:

| Query | Before, cold | After, cold | Before, warm | After, warm |
| --- | ---: | ---: | ---: | ---: |
| q1 | 42.8 | 36.1 | 21.7 | 16.0 |
| q2 | 46.7 | 34.9 | 9.6 | 5.4 |
| q3 | 80.7 | 68.2 | 56.8 | 38.6 |
| q4 | 40.1 | 27.2 | 39.9 | 26.2 |
| q5 | 65.1 | 47.3 | 63.1 | 48.6 |
| q6 | 20.4 | 15.3 | 19.7 | 15.3 |
| q7 | 61.7 | 48.9 | 61.7 | 48.9 |
| q8 | 66.6 | 46.9 | 63.9 | 47.4 |
| q9 | 81.8 | 60.2 | 80.0 | 57.8 |
| q10 | 58.3 | 44.0 | 59.0 | 45.7 |
| q11 | 13.6 | 8.9 | 11.7 | 8.3 |
| q12 | 38.7 | 27.7 | 36.5 | 26.5 |
| q13 | 28.7 | 21.0 | 24.8 | 21.1 |
| q14 | 43.5 | 34.9 | 44.4 | 36.1 |
| q15 | 30.9 | 27.7 | 32.0 | 26.2 |
| q16 | 16.0 | 8.0 | 9.5 | 5.8 |
| q17 | 36.5 | 30.6 | 37.6 | 30.7 |
| q18 | 49.6 | 34.7 | 47.2 | 35.4 |
| q19 | 50.5 | 44.6 | 49.8 | 43.6 |
| q20 | 54.2 | 40.8 | 50.3 | 39.8 |
| q21 | 104.6 | 93.2 | 105.0 | 94.6 |
| q22 | 17.5 | 8.7 | 11.9 | 6.6 |
| Total | 1,048.7 | 810.0 | 936.1 | 724.8 |

TPC-DS, in seconds:

| Query | Before, cold | After, cold | Before, warm | After, warm |
| --- | ---: | ---: | ---: | ---: |
| q01 | 37.2 | 19.9 | 7.1 | 3.8 |
| q02 | 53.3 | 28.1 | 11.6 | 6.0 |
| q03 | 31.7 | 22.4 | 12.2 | 8.6 |
| q04 | 47.4 | 37.4 | 47.4 | 37.1 |
| q05 | 74.5 | 54.5 | 42.2 | 25.5 |
| q06 | 22.5 | 11.6 | 15.1 | 6.9 |
| q07 | 28.8 | 21.8 | 24.0 | 18.0 |
| q08 | 20.3 | 12.6 | 19.2 | 12.7 |
| q09 | 15.9 | 13.6 | 16.4 | 12.8 |
| q10 | 25.8 | 10.3 | 23.2 | 9.7 |
| q11 | 35.9 | 28.6 | 34.9 | 28.5 |
| q12 | 5.0 | 3.4 | 5.1 | 3.1 |
| q13 | 34.5 | 27.6 | 33.9 | 26.8 |
| q14 | 86.1 | 61.1 | 82.7 | 57.5 |
| q15 | 8.5 | 1.6 | 8.8 | 1.6 |
| q16 | 17.9 | 9.6 | 15.7 | 9.3 |
| q17 | 26.5 | 15.8 | 24.9 | 16.2 |
| q18 | 28.0 | 18.4 | 27.1 | 18.4 |
| q19 | 18.7 | 11.7 | 18.2 | 11.8 |
| q20 | 4.6 | 1.1 | 4.4 | 1.0 |
| q21 | 16.1 | 13.3 | 2.6 | 0.9 |
| q22 | 3.5 | 1.7 | 3.4 | 1.7 |
| q23 | 77.0 | 71.3 | 77.4 | 70.6 |
| q24 | 47.1 | 30.5 | 42.7 | 29.5 |
| q25 | 28.9 | 19.4 | 29.7 | 19.5 |
| q26 | 9.6 | 4.1 | 9.3 | 4.2 |
| q27 | 23.1 | 18.0 | 23.0 | 17.6 |
| q28 | 40.4 | 37.2 | 39.4 | 36.4 |
| q29 | 36.0 | 26.2 | 36.3 | 26.5 |
| q30 | 11.7 | 3.6 | 7.7 | 2.8 |
| q31 | 23.3 | 14.9 | 21.8 | 14.0 |
| q32 | 4.7 | 1.4 | 4.6 | 1.0 |
| q33 | 26.4 | 15.2 | 26.0 | 15.6 |
| q34 | 15.9 | 10.6 | 15.7 | 11.2 |
| q35 | 26.3 | 10.1 | 24.7 | 10.2 |
| q36 | 18.6 | 15.3 | 19.0 | 15.6 |
| q37 | 14.0 | 6.5 | 11.3 | 5.2 |
| q38 | 23.5 | 12.5 | 23.4 | 12.8 |
| q39 | 3.0 | 1.0 | 2.8 | 0.9 |
| q40 | 10.6 | 2.4 | 7.7 | 2.1 |
| q41 | 0.8 | 0.8 | 0.8 | 0.8 |
| q42 | 12.6 | 8.8 | 12.5 | 8.5 |
| q43 | 20.3 | 16.3 | 20.3 | 15.5 |
| q44 | 27.0 | 19.9 | 27.8 | 19.7 |
| q45 | 9.7 | 4.1 | 9.1 | 4.3 |
| q46 | 27.6 | 21.0 | 28.7 | 21.7 |
| q47 | 24.3 | 17.8 | 24.9 | 17.4 |
| q48 | 27.7 | 20.8 | 27.2 | 20.5 |
| q49 | 48.6 | 27.3 | 44.7 | 26.4 |
| q50 | 19.3 | 12.7 | 18.3 | 12.6 |
| q51 | 21.8 | 15.6 | 20.7 | 15.0 |
| q52 | 12.3 | 8.4 | 12.5 | 8.9 |
| q53 | 19.4 | 16.5 | 19.5 | 15.2 |
| q54 | 27.6 | 13.3 | 26.9 | 13.4 |
| q55 | 12.7 | 8.9 | 12.3 | 8.4 |
| q56 | 24.6 | 15.4 | 24.4 | 15.0 |
| q57 | 6.9 | 3.4 | 6.6 | 2.9 |
| q58 | 27.7 | 18.2 | 26.8 | 17.5 |
| q59 | 19.3 | 15.6 | 19.0 | 15.4 |
| q60 | 27.0 | 15.1 | 25.9 | 15.3 |
| q61 | 31.5 | 24.0 | 30.6 | 24.9 |
| q62 | 5.0 | 2.7 | 3.9 | 1.7 |
| q63 | 19.9 | 15.4 | 19.9 | 15.2 |
| q64 | 59.5 | 32.8 | 50.4 | 33.4 |
| q65 | 23.9 | 21.5 | 23.8 | 20.1 |
| q66 | 13.0 | 7.0 | 11.4 | 5.8 |
| q67 | 75.9 | 70.4 | 71.2 | 66.9 |
| q68 | 30.1 | 24.3 | 30.0 | 23.3 |
| q69 | 24.0 | 10.9 | 23.4 | 10.9 |
| q70 | 15.1 | 11.3 | 15.5 | 11.8 |
| q71 | 21.9 | 11.4 | 21.3 | 11.1 |
| q72 | 23.6 | 11.2 | 19.3 | 10.9 |
| q73 | 16.4 | 10.2 | 16.3 | 10.2 |
| q74 | 25.1 | 17.4 | 25.3 | 17.7 |
| q75 | 65.4 | 42.8 | 58.5 | 42.8 |
| q76 | 31.9 | 23.3 | 32.4 | 24.0 |
| q77 | 43.8 | 22.3 | 37.4 | 21.0 |
| q78 | 66.5 | 53.9 | 68.8 | 54.3 |
| q79 | 27.4 | 21.3 | 26.4 | 20.7 |
| q80 | 44.5 | 27.9 | 44.3 | 26.9 |
| q81 | 8.1 | 2.9 | 8.6 | 2.6 |
| q82 | 16.3 | 9.1 | 14.6 | 9.2 |
| q83 | 10.5 | 4.0 | 8.5 | 3.6 |
| q84 | 8.5 | 2.0 | 8.5 | 2.2 |
| q85 | 16.1 | 9.8 | 16.3 | 9.8 |
| q86 | 5.1 | 3.3 | 5.1 | 3.9 |
| q87 | 23.3 | 12.8 | 23.7 | 12.7 |
| q88 | 11.6 | 7.5 | 11.6 | 7.7 |
| q89 | 21.2 | 17.8 | 19.6 | 16.5 |
| q90 | 4.4 | 2.7 | 3.6 | 1.8 |
| q91 | 9.0 | 2.0 | 8.1 | 1.7 |
| q92 | 4.8 | 3.1 | 4.7 | 3.2 |
| q93 | 22.8 | 18.6 | 22.8 | 19.3 |
| q94 | 14.0 | 7.7 | 12.4 | 7.2 |
| q95 | 17.4 | 12.4 | 16.4 | 12.3 |
| q96 | 11.4 | 7.5 | 11.2 | 7.9 |
| q97 | 21.8 | 14.8 | 21.4 | 15.0 |
| q98 | 12.7 | 9.6 | 12.5 | 9.1 |
| q99 | 6.2 | 2.2 | 5.9 | 2.2 |
| Total | 2,409.7 | 1,618.1 | 2,177.1 | 1,489.6 |

### Writes

`save to` of TPC-H `lineitem`, all 16 columns, with `engine-bench dist --write-to` at 10 slots per host and 40 GB heaps. After each write, the table's rows are checked against the source by count and by each column's count, extremes, and sum. Times are medians of 2 or 3 runs after a warm-up. The two hosts are spark1 and spark2, with their own copies of the source file.

- SF10 (60M rows, 2.18 GB) to a database in a local folder, on one host: 5.0 s by the workers, 37.3 s by the coordinator's own engine, which encodes one file on one thread.
- SF100 (600M rows, 22.4 GB in 90 to 100 files) to a database on an S3 server (`versitygw`, on the first host's disk): 50.5 s on one host and 26.0 s on two (1.94x; 442 and 859 MB/s), run one after the other. Two one-host runs earlier that day took 50.4 and 51.3 s. The S3 server shares the first host with a worker in both cases.
- The coordinator's own engine can't write SF100 `lineitem` with a 40 GB heap, because it holds the query's result in memory.

### Durable mode

What `durable` costs and what it saves, on a real `wvlet server` at SF1000 (2026-12-26, #3945 on 1c658848c; the four `durable` q67 runs with a worker killed, fa5ebe8a8 with #3955).

- Setup: a server (16 GB heap) and one worker on spark1, one worker on spark2 (10 slots and a 40 GB heap each), page caches dropped before every run, `--cluster-mode cluster`. For `durable`, `--cluster-exchange` and `--cluster-durable-after 0s`, so that every query is `durable`. These commits have that option; it was removed later, before any release.
- The S3 server (`versitygw`) runs on spark1 and shares its disk, its CPUs, and the hosts' network with the workers. These numbers don't predict S3 itself.
- Queries: chosen for large joins and exchanges, where `durable` costs the most and a restart loses the most. q5, q9, and q18 of TPC-H exchange 14, 67, and 29 GB; q67 and q78 of TPC-DS, 111 and 157 GB. They aren't a sample of either suite.
- Seconds are medians of 3 runs with nothing lost, and of 2 runs with a kill (4 for q67 with a worker killed, whose `durable` runs include #3955). A worker (spark2's) or the server gets SIGKILL at half of the query's time in that mode; the worker stays away, and the server starts again at once. Rows were compared with DuckDB's after every run; every run that finished matched.

| Query | Nothing lost, `none` | `durable` | Ratio | Worker killed, `none` | `durable` | Server killed, `durable` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H q5 | 30.5 | 35.7 | 1.17x | 54.9 | 51.6 | 45.9 |
| TPC-H q9 | 53.0 | 87.2 | 1.65x | 107.2 | 125.9 | 96.6 |
| TPC-H q18 | 30.1 | 53.0 | 1.76x | 58.3 | 73.6 | 106.0 |
| TPC-DS q67 | 110.4 | 170.1 | 1.54x | 228.3 | 220.6 | 181.2 |
| TPC-DS q78 | 63.9 | 150.9 | 2.36x | 159.2 | 197.2 | 163.6 |

- **Overhead:** 17% to 136%. It covers both the writes to the store and the stage-by-stage schedule of a server's durable queries; these runs don't separate the two.
- **Lost worker:** at `none` every query started over (one retry each). At `durable` none did, and only the tasks that the lost worker was running ran again (9 or 10 tasks more than the 128 to 354 of an undisturbed run; the worker has 10 slots). The loss itself cost less at `durable` (16 to 51 s more than undisturbed, against 24 to 118 s), but only q5 and q67 also finished sooner than at `none`: for the others the overhead is larger than what the restart costs.
- **Lost server:** the server was back 2 to 3 s after the kill, and every query went on under its id. The tasks before and after the kill add up to 0 to 20 more than an undisturbed run has, which is at most what the 20 slots were running. At `none` such a query fails.
- **q18 after a restart** took twice as long in these runs and exchanged 70.5 GB instead of 28.7 GB, since restored tasks carried no join keys and a join filter not decided before the kill was lost. With the keys kept (#4062), q18 exchanges 28.7 GB with and without the restart (one run each on the same two hosts, the server killed at 0.4, 0.5, and 0.6 of the undisturbed time): 61.4, 65.5, and 73.2 s, against 54.5 s undisturbed.
- **q67 ran out of heap** in 4 of 6 `durable` runs with a worker killed, before #3955: the last worker's window top-N took in its stored input faster than it ranked it. With #3955, 4 of 4 finish. `none` never failed (4 runs).
- **When it pays in total time:** with a worker lost at half time, `durable` saves 0.25 to 0.8 of the undisturbed time, for an overhead of 0.2 to 1.4 of it. So, on this store, it breaks even for queries about as long as the time between two losses of a worker (0.6 to 3 times that). For shorter ones it buys a bounded worst case and queries that outlive the server, not throughput.

## Comparison with Trino and Spark

The same TPC-H SF1000 Parquet files on the same two hosts, as the [Scaling](#scaling) setup, with each engine's documented settings and no per-query tuning. Results and configurations are under `~/wvlet-gpu-bench/d9-results/` on spark1 (`trino-sf1000.tsv` and `trino-sf1000-config/`; `spark-sf1000.tsv` and `spark-sf1000-config/`).

- Trino 484 (its own release, JDK 25): the coordinator on spark1 also runs tasks (`node-scheduler.include-coordinator=true`), since a dedicated coordinator would leave one of two hosts idle; a worker on spark2. 92 GB heaps (about 75% of RAM), `query.max-memory-per-node=64GB`, `query.max-memory=128GB`, default `task.concurrency`, no spill (no query needed it). Hive connector with a file metastore and `fs.local.enabled`, external tables over the Parquet folders, and `ANALYZE` on every table, since Trino's cost-based join ordering needs table statistics. Query texts are `spec/sql/tpc-h` with q11's fraction scaled to 0.0001 / SF, as `EngineTPCHBench.benchUnit` does. Cold: page caches dropped on both hosts before each query; warm: the faster of two runs without dropping (q9's warm runs were both slower than its cold run).
- Apache Spark 4.3.0 (its own release, JDK 25): a standalone cluster with the master and one worker on spark1 and a worker on spark2, over the cluster link; 4 executors of 5 cores and 20 GB heap per host (40 cores in all), an 8 GB driver on spark1. Settings per Spark's tuning guide: AQE on (the default), `spark.sql.shuffle.partitions=2000` for AQE to coalesce, the default broadcast threshold, Kryo, local shuffle directories on each host's NVMe. Temporary views over the Parquet folders (`spark.read.parquet`); query texts are the standard TPC-H texts with Wvlet's parameters, q11's fraction scaled the same way. Cold and warm as for Trino (one Spark application per group of queries). Times, configuration and per-query task metrics: `spark-sf1000.tsv`, `spark-sf1000-config/` and `spark-sf1000-taskstats.tsv`.
- Rows: all 22 queries return the same rows as Wvlet; the digest differs only for q1, q8, q14 and q17, where Trino rounds decimal `avg` and division to the type's scale (its values equal Apache Spark's and DuckDB's). Spark returns as many rows as Wvlet on all 22 queries, with the same values as Trino on those checked (q5, q6, q14, q19, q22).

| Query | Wvlet 2 hosts (s) | Wvlet 1 host (s) | Trino cold (s) | Trino warm (s) | Spark cold (s) | Spark warm (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| q1 | 12.9 | 22.9 | 14.2 | 11.7 | 152.1 | 147.9 |
| q2 | 3.0 | 5.7 | 7.4 | 6.1 | 44.7 | 37.5 |
| q3 | 20.2 | 40.5 | 30.1 | 28.2 | 77.4 | 69.2 |
| q4 | 11.9 | 19.1 | 21.8 | 21.0 | 55.5 | 51.8 |
| q5 | 23.5 | 40.3 | 46.8 | 44.9 | 147.8 | 145.6 |
| q6 | 7.4 | 12.2 | 6.4 | 5.0 | 8.6 | 6.4 |
| q7 | 21.2 | 40.2 | 25.7 | 25.3 | 86.5 | 78.1 |
| q8 | 20.8 | 38.1 | 20.9 | 20.0 | 170.8 | 170.3 |
| q9 | 47.5 | 78.8 | 133.1 | 143.0 | 232.7 | 228.9 |
| q10 | 34.1 | 63.4 | 35.5 | 33.3 | 49.9 | 47.4 |
| q11 | 3.9 | 6.5 | 8.3 | 5.0 | 41.0 | 34.9 |
| q12 | 14.8 | 25.6 | 19.6 | 16.6 | 36.8 | 33.4 |
| q13 | 18.5 | 36.3 | 36.8 | 36.3 | 56.6 | 53.6 |
| q14 | 12.2 | 24.7 | 11.4 | 10.4 | 17.0 | 14.4 |
| q15 | 9.1 | 19.5 | 16.6 | 16.1 | 42.1 | 38.6 |
| q16 | 5.9 | 9.1 | 9.1 | 9.0 | 21.5 | 19.6 |
| q17 | 11.2 | 22.9 | 17.7 | 17.7 | 312.8 | 317.8 |
| q18 | 26.6 | 51.8 | 39.6 | 37.9 | 194.4 | 189.5 |
| q19 | 16.0 | 31.1 | 19.2 | 18.0 | 17.0 | 13.5 |
| q20 | 14.7 | 30.1 | 12.9 | 11.6 | 48.3 | 39.7 |
| q21 | 51.5 | 101.0 | 99.5 | 98.7 | 237.3 | 232.7 |
| q22 | 5.4 | 8.2 | 9.7 | 8.3 | 30.0 | 27.4 |
| Total | 392.3 | 728.0 | 642.3 | 624.1 | 2080.8 | 1998.2 |

- Wvlet: `main` at 9102c5029, cold runs as in [Scaling](#scaling). 2 hosts is the mean of two runs (393.7 s and 391.0 s; `main4h1.tsv`, `main4h2.tsv`, plans in `main4h1-plans/`); 1 host is one run (`main4one.tsv`).
- Wvlet on two hosts takes 0.61x Trino's cold time in total (392 s against 642 s) and 0.63x its warm time. Trino is still ahead on q6 (1.16x cold, 1.47x warm), q20 (1.14x, 1.26x) and q14 (1.08x, 1.18x); q8 and q10 are within 4% of Trino cold and q1 is 10% behind Trino warm. Wvlet takes about half of Trino's cold time or less on q9 (0.36x), q2, q11, q5, q13 and q21. The causes are ranked in the gap analysis note of 2026-12-12: wall time, not CPU, since Wvlet's worker CPU is at or below Trino's on each.
- Why Trino still wins:
  - q6 and q14 are single lineitem scans: Wvlet lists the folder and reads its 500 footers again in every query, a fixed cost of a few seconds at each scan's start.
  - q20: the lineitem probe waits for the `part` Bloom filter before it scans, and the scan is disk-bound. Trino starts the lineitem scan at once and applies the dynamic filter on `l_partkey` as it arrives.
- Spark takes 5.3x Wvlet's cold time in total (2081 s against 392 s). Wvlet's cold time is lower on all 22 queries, most by the plan rather than the scan: q17 28x (Spark's decorrelated `avg` aggregates all of lineitem by part key, 169 GB through the exchange, where the filtered part is the build), q1 12x (decimal arithmetic in Spark runs on `java.math.BigDecimal`: 5,260 CPU seconds), q2 and q11 10–15x (sort-merge joins over shuffled partsupp), q8 8x and q18 7x (about 180 GB and 100 GB shuffled).
- Where Spark's warm runs win (task metrics from its event log):
  - q6, 6.4 s warm against 7.4 s: the whole scan costs Spark 184 CPU seconds, under 5 s over its 40 cores, and it lists the files once per session.
  - q19, 13.5 s warm against 16.0 s: Spark derives the conjuncts every `or` branch shares (`l_shipinstruct`, `l_shipmode`, the `l_quantity` ranges) as scan filters, so 3.2 GB of lineitem reaches its sort-merge join with part.

### Trino at SF1000 on S3

Trino 484 on the same instance types, S3 files, and day (2026-12-24) as [SF1000 on S3 with cloud workers](#sf1000-on-s3-with-cloud-workers).

- Setup: a coordinator that runs no tasks (r8g.2xlarge, 48 GB heap) and r8gd.8xlarge workers with 192 GB heaps, `query.max-memory-per-node=120GB`, and spilling on (almost nothing was written to disk). The Hive connector with Trino's native S3 file system and a file metastore, external tables over the Parquet folders, and otherwise default settings. `ANALYZE` on every table took 241 s on 2 workers and isn't in the times.
- Runs: each TPC-H query twice in a row, cold and then warm, and each TPC-DS query once. Times are Trino's own elapsed times. One Trino cluster ran everything, so its code was compiled before TPC-DS began, while Wvlet's workers started anew for each suite. Wvlet's build is from before #3793, which keeps the footers of large S3 tables across queries. [With it](#sf1000-on-s3-with-the-footer-cache), Wvlet's 2-worker runs are faster than in this table.
- Texts: ten TPC-DS queries needed Trino's dialect: `DATE` literals (q16, q32, q58, q83, q92, q94, q95), an interval for `d_date + 5` (q72), and `lochierarchy` instead of repeated `grouping(...)` in ORDER BY (q70, q86).
- Rows: no query failed. All 22 TPC-H and 95 TPC-DS results match DuckDB's, some with decimals rounded to the type's scale. q06, q44, q49, and q58 differ, because Trino rounds decimal averages and ratios before it compares, ranks, or multiplies them. For q06 a separate check confirms that the rounded average lets three fewer items pass the filter; for the other three the cause is read from their differences.

| Suite | Workers | Wvlet cold (s) | Trino cold (s) | Wvlet warm (s) | Trino warm (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 2 | 1,048.7 | 1,381.1 | 936.1 | 1,353.1 |
| TPC-H | 4 | 680.9 | 715.6 | 589.9 | 723.4 |
| TPC-DS | 2 | 2,409.7 | 4,968.7 | 2,177.1 | not run |
| TPC-DS | 4 | 1,811.1 | 2,526.7 | 1,673.4 | not run |

- Wvlet is faster in total in every case measured, but its lead shrinks with more workers. From 2 to 4 workers, Trino's TPC-H gets 1.93x (cold) and 1.87x (warm) as fast and its TPC-DS 1.97x, against Wvlet's 1.54x, 1.59x, and 1.33x. On 4 workers, the cold TPC-H totals differ by about 5%.
- Trino is ahead on many queries. Cold, on 2 and 4 workers: 9 and 12 of the 22 TPC-H queries, and 22 and 46 of the 99 TPC-DS queries. Warm TPC-H: 5 and 8 queries. Part of it is that Wvlet's cold runs start with uncompiled code and Trino's don't: q01 and q21 take 37 s and 16 s cold but 7 s and 3 s warm on 2 workers. Others, such as q15 and q84, are as slow warm; there Wvlet's fixed waits, such as reading footers, likely count most.
- Three queries make 35% of the TPC-DS difference on 2 workers and 57% on 4. On 2 and 4 workers, q09 takes 318 s and 157 s in Trino against 16 s and 11 s, q23 457 s and 207 s against 77 s and 57 s, and q88 237 s and 119 s against 12 s and 8 s. Without them, the totals are 2,305 s against 3,956 s on 2 workers, and 1,735 s against 2,044 s on 4.
- By ratio, Trino's largest gaps on TPC-H are q6 (3.3x Wvlet's cold time on 2 workers), q15, q12, and q19, which mostly scan lineitem. In seconds, they are q9 and q21. With its default settings, Trino's workers received 0.63 to 0.96 GB/s on average, of the card's 1.9 GB/s, at 22 to 26% CPU, so it had room for more S3 reads at once. No setting was tried to change that.

TPC-H, in seconds:

| Query | Wvlet 2 workers, cold | Wvlet 2 workers, warm | Trino 2 workers, cold | Trino 2 workers, warm | Wvlet 4 workers, cold | Wvlet 4 workers, warm | Trino 4 workers, cold | Trino 4 workers, warm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| q1 | 42.8 | 21.7 | 35.2 | 32.5 | 33.1 | 12.0 | 18.7 | 15.0 |
| q2 | 46.7 | 9.6 | 12.2 | 11.5 | 33.5 | 8.8 | 7.9 | 14.0 |
| q3 | 80.7 | 56.8 | 78.9 | 77.4 | 58.8 | 33.8 | 44.5 | 42.0 |
| q4 | 40.1 | 39.9 | 53.8 | 50.0 | 22.3 | 20.1 | 27.2 | 27.7 |
| q5 | 65.1 | 63.1 | 66.8 | 65.9 | 37.9 | 41.1 | 37.3 | 34.5 |
| q6 | 20.4 | 19.7 | 67.9 | 66.4 | 13.8 | 12.7 | 33.8 | 31.7 |
| q7 | 61.7 | 61.7 | 59.9 | 60.4 | 38.0 | 36.3 | 31.8 | 30.2 |
| q8 | 66.6 | 63.9 | 56.1 | 53.4 | 43.8 | 46.1 | 26.8 | 26.9 |
| q9 | 81.8 | 80.0 | 147.2 | 148.6 | 55.7 | 55.9 | 65.5 | 66.9 |
| q10 | 58.3 | 59.0 | 88.4 | 92.6 | 37.1 | 35.8 | 44.7 | 48.3 |
| q11 | 13.6 | 11.7 | 11.4 | 10.9 | 12.5 | 9.2 | 8.0 | 6.7 |
| q12 | 38.7 | 36.5 | 80.9 | 79.9 | 24.2 | 21.2 | 40.7 | 42.2 |
| q13 | 28.7 | 24.8 | 29.8 | 30.5 | 16.8 | 17.7 | 15.5 | 15.3 |
| q14 | 43.5 | 44.4 | 47.1 | 47.0 | 27.4 | 24.1 | 22.2 | 22.2 |
| q15 | 30.9 | 32.0 | 70.8 | 70.0 | 19.4 | 18.4 | 37.5 | 38.3 |
| q16 | 16.0 | 9.5 | 13.2 | 11.9 | 15.8 | 10.9 | 7.1 | 5.8 |
| q17 | 36.5 | 37.6 | 57.2 | 57.5 | 24.6 | 24.0 | 31.5 | 30.4 |
| q18 | 49.6 | 47.2 | 79.5 | 76.9 | 28.2 | 28.2 | 38.1 | 36.5 |
| q19 | 50.5 | 49.8 | 99.4 | 94.7 | 33.3 | 31.0 | 51.9 | 52.1 |
| q20 | 54.2 | 50.3 | 50.1 | 49.8 | 32.6 | 30.6 | 27.6 | 42.2 |
| q21 | 104.6 | 105.0 | 160.7 | 153.7 | 61.6 | 62.2 | 89.7 | 88.6 |
| q22 | 17.5 | 11.9 | 14.7 | 11.7 | 10.5 | 9.9 | 7.6 | 5.7 |
| Total | 1,048.7 | 936.1 | 1,381.1 | 1,353.1 | 680.9 | 589.9 | 715.6 | 723.4 |

TPC-DS, one run per query, in seconds (Wvlet: its cold runs):

| Query | Wvlet 2 workers | Trino 2 workers | Wvlet 4 workers | Trino 4 workers |
| --- | ---: | ---: | ---: | ---: |
| q01 | 37.2 | 10.3 | 22.9 | 5.6 |
| q02 | 53.3 | 29.4 | 24.7 | 14.7 |
| q03 | 31.7 | 21.1 | 18.3 | 11.2 |
| q04 | 47.4 | 102.2 | 38.0 | 52.7 |
| q05 | 74.5 | 59.2 | 54.3 | 29.3 |
| q06 | 22.5 | 23.3 | 15.8 | 12.1 |
| q07 | 28.8 | 39.4 | 18.9 | 22.2 |
| q08 | 20.3 | 28.7 | 15.1 | 13.6 |
| q09 | 15.9 | 318.4 | 11.1 | 156.9 |
| q10 | 25.8 | 31.4 | 22.1 | 17.1 |
| q11 | 35.9 | 83.6 | 26.8 | 44.9 |
| q12 | 5.0 | 8.8 | 5.0 | 4.9 |
| q13 | 34.5 | 44.3 | 23.9 | 21.5 |
| q14 | 86.1 | 192.1 | 61.3 | 100.0 |
| q15 | 8.5 | 3.2 | 9.4 | 2.6 |
| q16 | 17.9 | 9.4 | 15.9 | 6.3 |
| q17 | 26.5 | 38.3 | 23.9 | 21.4 |
| q18 | 28.0 | 6.9 | 21.5 | 5.4 |
| q19 | 18.7 | 34.7 | 14.3 | 19.0 |
| q20 | 4.6 | 3.5 | 4.9 | 3.0 |
| q21 | 16.1 | 1.9 | 14.6 | 1.9 |
| q22 | 3.5 | 6.0 | 3.9 | 2.4 |
| q23 | 77.0 | 457.2 | 56.9 | 207.0 |
| q24 | 47.1 | 71.9 | 35.1 | 36.1 |
| q25 | 28.9 | 35.3 | 25.0 | 19.0 |
| q26 | 9.6 | 7.2 | 8.4 | 4.1 |
| q27 | 23.1 | 131.1 | 19.0 | 67.3 |
| q28 | 40.4 | 149.7 | 23.2 | 74.5 |
| q29 | 36.0 | 40.9 | 29.7 | 21.3 |
| q30 | 11.7 | 3.7 | 12.2 | 2.4 |
| q31 | 23.3 | 102.6 | 16.1 | 51.8 |
| q32 | 4.7 | 4.3 | 4.8 | 3.2 |
| q33 | 26.4 | 40.9 | 20.8 | 20.4 |
| q34 | 15.9 | 41.4 | 11.8 | 18.7 |
| q35 | 26.3 | 30.8 | 20.5 | 15.4 |
| q36 | 18.6 | 119.6 | 12.8 | 60.8 |
| q37 | 14.0 | 8.8 | 12.0 | 5.6 |
| q38 | 23.5 | 37.4 | 18.8 | 17.0 |
| q39 | 3.0 | 2.9 | 2.9 | 2.9 |
| q40 | 10.6 | 10.9 | 9.9 | 10.5 |
| q41 | 0.8 | 1.2 | 0.9 | 1.1 |
| q42 | 12.6 | 25.1 | 8.6 | 12.6 |
| q43 | 20.3 | 35.7 | 12.9 | 17.4 |
| q44 | 27.0 | 104.0 | 19.4 | 46.9 |
| q45 | 9.7 | 8.9 | 8.6 | 4.5 |
| q46 | 27.6 | 42.8 | 20.6 | 22.6 |
| q47 | 24.3 | 109.7 | 15.7 | 59.7 |
| q48 | 27.7 | 35.3 | 19.3 | 18.8 |
| q49 | 48.6 | 45.3 | 37.1 | 23.2 |
| q50 | 19.3 | 68.0 | 14.5 | 27.4 |
| q51 | 21.8 | 43.5 | 16.1 | 24.8 |
| q52 | 12.3 | 25.2 | 9.0 | 12.9 |
| q53 | 19.4 | 30.8 | 12.5 | 17.2 |
| q54 | 27.6 | 34.9 | 22.4 | 20.4 |
| q55 | 12.7 | 28.1 | 9.1 | 15.6 |
| q56 | 24.6 | 40.2 | 20.2 | 20.6 |
| q57 | 6.9 | 28.4 | 6.8 | 15.8 |
| q58 | 27.7 | 35.0 | 18.6 | 18.5 |
| q59 | 19.3 | 43.1 | 13.4 | 24.9 |
| q60 | 27.0 | 41.1 | 21.8 | 21.0 |
| q61 | 31.5 | 93.8 | 21.0 | 46.9 |
| q62 | 5.0 | 19.5 | 3.6 | 9.5 |
| q63 | 19.9 | 29.7 | 12.5 | 17.5 |
| q64 | 59.5 | 132.9 | 41.5 | 60.2 |
| q65 | 23.9 | 59.4 | 16.3 | 31.9 |
| q66 | 13.0 | 28.1 | 10.0 | 16.1 |
| q67 | 75.9 | 100.3 | 63.6 | 42.5 |
| q68 | 30.1 | 49.0 | 21.5 | 27.0 |
| q69 | 24.0 | 28.5 | 22.9 | 14.7 |
| q70 | 15.1 | 55.2 | 10.4 | 27.5 |
| q71 | 21.9 | 40.6 | 16.5 | 20.9 |
| q72 | 23.6 | 20.7 | 22.6 | 12.1 |
| q73 | 16.4 | 40.8 | 11.6 | 20.5 |
| q74 | 25.1 | 73.4 | 18.7 | 33.9 |
| q75 | 65.4 | 96.9 | 44.5 | 55.1 |
| q76 | 31.9 | 43.2 | 22.9 | 20.9 |
| q77 | 43.8 | 47.7 | 32.0 | 26.4 |
| q78 | 66.5 | 78.3 | 53.0 | 36.9 |
| q79 | 27.4 | 43.1 | 17.6 | 21.2 |
| q80 | 44.5 | 58.1 | 30.9 | 29.8 |
| q81 | 8.1 | 4.2 | 8.0 | 2.1 |
| q82 | 16.3 | 8.4 | 12.7 | 4.6 |
| q83 | 10.5 | 5.9 | 13.0 | 3.3 |
| q84 | 8.5 | 1.7 | 9.1 | 1.2 |
| q85 | 16.1 | 18.0 | 13.5 | 12.5 |
| q86 | 5.1 | 7.8 | 4.1 | 4.1 |
| q87 | 23.3 | 33.8 | 19.3 | 15.4 |
| q88 | 11.6 | 236.9 | 8.2 | 119.0 |
| q89 | 21.2 | 26.9 | 13.2 | 13.4 |
| q90 | 4.4 | 22.8 | 3.8 | 11.7 |
| q91 | 9.0 | 2.3 | 8.9 | 2.2 |
| q92 | 4.8 | 12.8 | 4.0 | 7.9 |
| q93 | 22.8 | 55.7 | 16.9 | 26.1 |
| q94 | 14.0 | 19.1 | 11.6 | 17.3 |
| q95 | 17.4 | 28.6 | 16.3 | 15.3 |
| q96 | 11.4 | 42.0 | 8.1 | 20.0 |
| q97 | 21.8 | 43.3 | 16.9 | 22.8 |
| q98 | 12.7 | 27.2 | 9.8 | 15.5 |
| q99 | 6.2 | 13.5 | 6.1 | 8.3 |
| Total | 2,409.7 | 4,968.7 | 1,811.1 | 2,526.7 |

## Coordinator recovery

Under `durable`, a query's coordinator state lives in the exchange's object store under `<root>/<query>/`, every record written once with `putIfAbsent` (`QueryJournal`), so a coordinator that restarts resumes the query from a listing. Workers keep running, writing, and committing the attempts they leased while no coordinator runs.

- The coordinator that ends the query (its rows are read, it failed, or it was cancelled) claims the epoch after its own with a record that says so (`QueryJournal.claimEnd`), and only then gives the rows to a reader or purges the objects. If another coordinator claimed that epoch first, the query is that one's: this run fails with "Another server goes on", deletes nothing, and doesn't start over. Nor does a run that couldn't be ended because the store failed; the coordinator tries to end it again every 30 seconds. The epochs of an ended query are deleted lowest first, and an end counts only while the coordinator's own epoch is there (`QueryJournal.deleteEpochs`), so a coordinator that stalled until they were gone still ends nothing. A running coordinator also looks for a later epoch every 30 seconds. Nobody resumes a query that ended, so the epochs outlive the first purge.
- Each coordinator that runs the query claims the next epoch (`_epochs/<n>`) and numbers its attempts within it (`QueryJournal.attempt`). A restarted coordinator must never reuse an attempt number: an attempt an earlier one started may still write under that prefix.
- The plan and each re-planning decision are records (`_journal/<name>`) written before any task runs under them. A restarted coordinator reads a recorded decision instead of deciding again: tasks that committed under the first decision would otherwise be mixed with tasks under another bucket assignment.
- Only tasks without a commit marker run again.
- A sweep deletes the output of attempts whose task's marker names another attempt or says *superseded*. Attempts of a task that hasn't committed stay, since any of them may still commit. `purge` deletes the query's prefix after it ends.
- `ClusterCoordinator`: each run of a durable query claims its epoch when it starts and journals its plan (`plan`, the stages and their fragments through `ClusterWire.writePlan`) unless a stage runs only in this process or has range partitioning; such a query can't resume. Decisions are `decision/broadcast-<build>` (switch or not), `decision/buckets-<stage>` (the `BucketAssignment`, or none), `decision/merge-<stage>` (whether a copartitioned stage merged into its reader, or started on its own; a resumed run follows it whatever its own toggle says, and merges nothing without it), and `decision/filter-<probe>` (the merged `KeyStats`, or none); a run reads a recorded decision instead of deciding. `resume(query)` sweeps, decodes the plan, restores the tasks whose markers name an attempt (their statistics from its index, served from the store; read before the run starts, and applied as each stage is queued in its final shape), and queues only the rest. A build task of a join filter keeps the keys it reports in `<attempt>/keys` before it commits (one more PUT), so a resumed run also makes the filter decisions that weren't recorded. They are read before the run starts, and only for those builds. A run that must run again after a resume starts as a new query. Test: `LocalClusterDurableTest` stops a cluster mid-query (`LocalCluster.crash`, which keeps the query's objects) and resumes the query on a new cluster over the same store: no committed task runs again, the new attempts are of the next epoch, the broadcast decision is read back, and the rows equal a run of the same plan.
- Model: `WvletFormal/Exchange/Recovery.lean` has any number of coordinators, up at the same time. It proves that a committed attempt's output stays readable until the query ends, that the result equals a run without a restart, that at most one coordinator delivers it, and that a replaced one can't end or purge the query; epoch-qualified attempt numbers, recorded decisions, the guarded sweep, the claimed end, and the check of the own epoch are each shown necessary. `RecoveryConformanceTest` replays its traces against `QueryJournal`, `ObjectStoreCommitMarkers`, and `ObjectStoreSpool`.

### Resuming the queries of a server

`DurableQueries` lets a durable query of `wvlet server` go on, under its id, when the server is killed or stopped and starts again.

- Record: when a durable run starts, after its plan was journaled and before its tasks run, the server writes `_server/<server's query id>/<cluster's query id>` in the exchange location (`ServerRecords`): the build, the request, the principal, what the access policy allowed the query (from `AccessAuditLog`), the row limit, and the result slug. It lives there and not in the job store, whose format is unchanged. A run that starts over replaces it. A failed write is logged, and that query just can't resume.
- Which queries: one that is the whole result of its script (`BasePlanExecutor.closingQuery`) and whose root operator is the cluster's (`ClusterOp`). Anything else has state only in the server's memory.
- Writes: a script that is only one `save to` or `append to` (`BasePlanExecutor.onlySave`) whose [target is resumable](#durable-writes). The record has its write id, and after a restart the server runs the statement again with it instead of a `ResumedOp`. The client's session may be a new one, where the table's name means another table, so the journal also records the target (`WriteTarget.targetId`), and the write fails with `COMMIT_CONFLICT` if it differs.
- At a restart, after the queue limits that admins changed are loaded, `JobStore.recover` leaves queries and statements alone if there is an exchange location. Before the server listens or starts a schedule, `WvletServer.recoverQueries` looks up a record for each of them. One without a record ends as `SERVER_RESTARTED`. The others go through admission again, which never refuses them for a full queue (`acceptingAll`), and run as `ResumedOp`, whose rows take the same path as the engine's.
- Refused, with the reason in the error, and the exchanges deleted: another build (`DurableQuery.Build`, as a plan's encoding may differ), a user whom the policy of now denies any object the query was allowed, or who passed the checks as an admin and isn't one, a record that doesn't match the job, and a query that already went on 5 times (`DurableQueries.MaxResumes`), since it may be what kills the server. A store that fails is asked again for up to a minute first. The user's groups, org, and admin flag are those they signed in with when they submitted the query, as for a queued job. Files that changed fail the resumed run, since each read checks the version in the plan.
- One server at a time: the job store's lock keeps two servers off the same jobs, `JobWrite.Resume` moves the job to a new attempt, and the epochs above settle it for the cluster if a server without that lock still runs.
- Stopping: a server that is stopped neither ends nor purges the durable queries it has records of (`QueryRun.isKept`) and records no end for them, so SIGTERM and SIGKILL behave the same. It ends its other durable queries, and the next server's sweep deletes their objects. A server that stops may still tell its workers that a query ended, so a worker forgets which queries did when it joins a coordinator that doesn't know it.
- Clients: `WvletStatementClient` asks for a batch again for up to 60 seconds without an answer.
- Not covered: the query of a `debug` block, which isn't its script's result; a query that had ended when the server died, whose rows were in its memory, and queries of `unrecordedUsers`, which the job store doesn't know.
- Gate: `DurableRestartTest` kills a server process in the middle of a query (and stops one with SIGTERM) and starts it again.

## Scope of v1

- Workers are plain processes started over ssh.
- Queries share a cluster's slots (fair leases, under [Leases and retry](#leases-and-retry)); `QueryService` admission limits how many run at once.
- Under `durable`, the coordinator's state (the stage DAG, re-planning decisions, and task commits) lives in the same object store as the exchange, as `putIfAbsent` objects, so a new coordinator rebuilds it from a listing. No separate database or catalog log is needed.
- Only `save to` and `append to` a folder of Parquet files, an L-Store table, or a table of an Iceberg warehouse run on the cluster ([distributed writes](#distributed-writes)). Other write statements, their queries too, run on the coordinator's engine.

## Tests

- The exchange protocol (pull, accept rule, tiers, durability levels, commits, bucket re-planning with hot-bucket splits by producer task) has a Lean model; a change to it updates the model first (see [formal verification](formal-verification.md)).
- Conformance against DuckDB, the local engine's oracle: `LocalClusterConformanceTest` runs TPC-H (2 workers, every join partitioned by the cut, scans dealt in 1000-row chunks) and TPC-DS (4 workers, small joins broadcast, scans sliced by row group) with small pages and re-planning on (TPC-H switches builds of at most 2000 rows and waits for join inputs), and TPC-H again with both re-planning toggles off, and TPC-H and TPC-DS under `durable` on an in-memory object store, in CI; multi-process workers on several machines come next.
- Fault injection: kill a worker mid-stage, drop or duplicate a commit, restart the coordinator under `durable`; results stay unchanged. `LocalClusterTest` kills a worker running a replayable leaf task (the task runs again) and one running a consumer task (the query runs again).

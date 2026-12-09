# Distributed execution

Distributed execution runs one query over a coordinator and many workers. Little code exists yet: this page holds the contracts that the later work builds on (serializable plan fragments, exchange files and operators, an in-JVM cluster, adaptive re-planning, multi-process workers, durable mode). A PR that changes a contract revises its bullet here.

- A worker is the existing `WvletEngine`. A task runs one stage fragment over one slice of input on the morsel engine, with its spilling, runtime filters, and memory limits. There is no second execution engine.
- The coordinator owns the plan as a DAG of stages, cut from the `RuntimePlan` at exchange points, and re-plans stages that have not read any input (see [Re-planning](#re-planning)).
- Exchanges stream from worker to worker by default. Materialization is a property of an exchange (its [durability level](#durability-levels)), not of the schedule: a stage-by-stage schedule is only for jobs larger than the cluster.
- A query runs on the local engine unless its pruned input passes a size threshold, or it is raced against a local run. Constructs the distributed planner doesn't support keep the whole query on one node.

## Plan fragments

The coordinator ships each task a serialized `RuntimePlan` fragment, never SQL text, so retries and re-planning decisions run exactly as planned. The codec covers:

- The `RuntimePlan` nodes of one stage, with exchange sources and sinks as leaves and roots.
- Expressions without closures: every `RowFn` / `KeyedFn` is a function name in a registry plus typed arguments. Constants carry their type (`Const.value: Any` alone does not round-trip).
  - Each `RowFn` carries an `FnRef` (`expr/FnRef.scala`), outside its equality, hash, and `ExprId`: `Scalar(name, args, index)` replays `ScalarFunctions.lookup`, and `Named(entry, params)` makes the function from a `RowFns` entry. `FnRef.resolve` gives the same behavior, `KeyedFn` key, element type, and volatility.
  - `Named` params are strings, numbers, booleans, `PType`, `Interval`, sequences of them, tuple-IN row values, and, for lambda entries (`expr/LambdaFns.scala`), the lambda body bound as a `VExpr`.
  - `Opaque(kind)` marks a function no entry makes. The only kind is `dynamic_lambda`: a lambda over a list whose element type is unknown at plan time (a column's list) binds its body on first use per element type, so a fragment holding one stays on one node.
  - Gate: `EngineFnRefRebindTest` runs spec/basic, TPC-H, TPC-DS, and lambda queries with every function re-made from its reference (`RebindAccelerator`, a test `PlanAccelerator`), and fails on an opaque kind outside its list, which only shrinks.
- Source descriptors in place of live objects: a Parquet file with its row-group range, an Iceberg data file with its delete files and snapshot id, an L-Store table version with its files, an exchange input (`SourceDescriptor.Exchange`: the producer stage, the mode, and the column types). No `TableSource`, `SharedCTE`, or `ScanSplits` closure is serialized.
  - A source gives its values as `TableSource.descriptor` (`catalog/SourceDescriptor.scala`), and `SourceDescriptor.open` re-opens a source over the same data, with absolute paths, so a worker may run in another directory: a local Parquet file, folder, glob, Iceberg table, or fixed file list with the `ParquetSource` flags that decide how it is read; a local JSON or CSV file; a `tpch` / `tpcds` table at a scale factor. A source has none when a path doesn't identify its data: in-memory tables (`MemTable`, information_schema), downloaded or held files, remote files (until a version is pinned), and `ParquetSource` subclasses that hold a catalog version (`LogTable`) or a warehouse (`ManagedTable`, `LogPart`). A fragment that scans one runs where the source is.
  - `ScanSplits` and `ScanSpec` (with its `TaskRunner`) are made when a worker lowers its fragment, not held by `RuntimePlan`.
  - Gate: `EngineFnRefRebindTest` also opens every scanned source again from its descriptor, checks that it gives the same descriptor and schema, runs the query against DuckDB, and fails on a source class without one outside `inMemorySources`, which only shrinks.
- The settings that change results or plans: optimizer toggles, the session time zone, memory limits.
- The codec (`distributed/FragmentCodec.scala`, `FragmentWriter`, `FragmentReader`) writes a magic number and `FragmentCodec.Version`, then the plan tree: nodes and expressions by tag, types (`PType`, decimals with precision and scale), columns, constants and `InList` values as `SpillValues` (each value with its class), `Values` rows and `Materialized` vectors as `SpillBlocks` with their vector types, Parquet row-group filters (dates and timestamps as `java.time` values), `FnRef`s (decoding re-makes the function), and source descriptors (decoding re-opens the source). Registry params keep `List` and `IndexedSeq` apart, since entries cast to them.
  - What can't leave its process is a reference into `LocalObjects`: a source without a descriptor, a `CTERef`'s `SharedCTE`, an `Opaque` function, a key-set filter (`ParquetFilter.In`), and an expression kind the codec doesn't know. `LocalObjects.none`, for a fragment bound to another process, rejects them. A stage cut reads a `CTERef` as its CTE's stage or as its body inlined (see [Stages](#stages)), so a cut plan holds none.
  - Not encoded yet: the settings above. An exchange input decodes to an `ExchangeInput` placeholder, which a worker binds to its task's buckets (`TaskBinder`); a stage's output partitioning and its task's buckets travel with the task, not in the fragment.
  - Gate: `EngineFnRefRebindTest` runs every plan of spec/basic, TPC-H and TPC-DS decoded from its fragment (in the same process, with a `LocalObjects.table()`), checks that it explains identically, and matches DuckDB; local references may only be of the kinds in `localKinds` (in-memory sources, shared CTEs, dynamic lambdas), which only shrinks. `FragmentCodecTest` (JVM and JS) checks each expression kind, byte-identical re-encoding, version rejection, and that a worker-bound fragment rejects local objects.

Coordinator and workers run the same build: a fragment carries the codec version, and a worker rejects another version. A fragment round-trips when its decoded plan explains identically to the original; the gate is a round-trip test over every spec and TPC query.

## Stages

`StageCutter` cuts a `RuntimePlan` into a `StagePlan`, producers before consumers, at exchange points. Each stage's plan reads its inputs through `ExchangeInput` scans and writes its rows into one `ExchangePartitioning` (hash on key columns, broadcast, or gather); the root stage gathers into the coordinator.

- Rows are hashed by key below aggregations, DISTINCT, partitioned windows (the keys every call partitions by), set operations, and hash and ASOF joins, so a task sees every row of its keys. Keys that aren't output columns are computed in the producer stage. Hash buckets are a power of two, at least the consumer's task count; consumer task j of T reads buckets b with b % T = j.
- A join whose output is per left row (inner, left, semi, anti, cross) may broadcast its right input instead and keep its left input in its stage. RIGHT and FULL joins never broadcast: every task would emit the unmatched build rows. The right input is small when its estimated rows are at most `broadcastRows`; with `distributed_filtered_broadcast`, the estimate is after its filters and joins (`Stats.buildRows`, not the source's rows), and an input also broadcasts when its estimated bytes times the consumer's task count (each task reads it whole) are at most `broadcastBytes` (1 GiB). Broadcast candidates for D4's switch use the same estimate.
- Sorts, limits, samples, windows without a common partition key, keyless aggregations, graph operators, and other joins gather their input into one task.
- A stage whose rows can be in any task runs `tasks` tasks; one that must run in one task (a keyless aggregation, which emits a row over no input) runs one. A leaf's slice: a scan's parts (row groups) whose index modulo the task count is the task (`SlicedSource`), VALUES and gathered inputs in task 0 only. Only operators that emit nothing over no input may sit above a task-0 leaf in a stage of several tasks.
- A stage is replayable when it is only scans, VALUES, filters, projections, unnests, and unions without volatile functions. Aggregations and joins are not, until their output order is shown to be deterministic.
- Optional choices are toggles: `distributed_broadcast_joins` (below an estimated row count), `distributed_filtered_broadcast` (the estimate and byte limit above), `distributed_partial_aggregation` (count, sum, min, max, bool_and/or, any_value, and avg as a sum and a count, also run in the producer tasks), `distributed_partial_limits` (LIMIT and top-N also run in the producer tasks), `distributed_shared_stages` (below), and `distributed_exchange_column_pruning` (after shared CTEs are inlined, the plan is pruned again with union inputs and join outputs narrowed to the columns read above them, so an exchange carries only what its consumer reads; the local engine prunes CTE bodies and unions only when lowering).
- A shared CTE (grouping-set partials are one too) that is read more than once, and whose body does more than read scans, is one stage that every reader reads (`distributed_shared_stages`); otherwise each reader inlines the body. A shared stage whose rows are spread over tasks is hashed by all its columns until a reader hashes it by others: the first such reader fixes its keys and reads it directly, as do broadcast and gather readers (a gather reads every bucket into task 0). Any other reader reads its buckets as spread rows and exchanges them again. A stage reads each producer once: a second read in the same stage reads a copy stage written the same way, so a consumer task's id names one read.
- Tests: `StageCutterTest` (shapes and toggles).

## Exchange data

- A page is a header plus a `SpillBlocks` payload of engine vectors. The header holds a magic number, the codec version, query, stage, producer task, bucket, sequence number, row count, payload length, and a CRC32C of those fields and the payload, so a damaged key fails like a damaged row. A reader rejects a page whose checksum or version doesn't match (`ExchangePage`, `CORRUPTED_EXCHANGE_PAGE`). Arrow appears only at user-facing boundaries.
- Each producer task partitions its rows into B virtual buckets, fixed when the producer stage is planned. Consumers read sets of buckets, so the coordinator can map buckets to consumers late (see [Re-planning](#re-planning)).
- Sequence numbers count pages per (producer task, bucket) from 0 without gaps.
- A spool is one data file per attempt plus a bucket offset index (bucket, seq, offset, length for each page), never a file per bucket. Coordinator metadata and object counts stay O(producers + consumers). On an object store the file is a series of immutable segment objects, and the index the commit writes lists each page's segment. Under `none` the spool holds only overflow pages and is released by acks, so its index is never a recovery point.
- Attempt output lives under `<query>/<stage>/<task>/<attempt>/`. Only the commit marker is shared by attempts (see [Commit](#task-commit)).
- `ExchangeSink` copies each routed row once, into its bucket's page arrays (`BucketRows`, reused page after page), and `ExchangePage.encode` writes the header and the `SpillBlocks` payload into one array. CRC32C is the JDK's hardware-assisted `java.util.zip.CRC32C` on the JVM and plain Scala on JS and Native (`Crc32cCompat`); both give the same values, so pages read the same everywhere.
- Code (`wvlet.lang.engine.distributed`): `ExchangePartitioning` and `ExchangeSink` cut a producer's rows into pages, `ExchangeBuffer` numbers, serves, spills, and releases them, `ObjectStoreSpool` and `LocalExchangeSpool` (JVM and Native) are the spools, `SpoolIndex` the offset index, `CommitMarkers` the markers, and `ExchangeReader` / `ExchangeSource` the consumer, reading a live attempt or a `CommittedOutput`. Tests: `./sbt "engineJVM/testOnly wvlet.lang.engine.distributed.*"`, and the shared ones on `engineJS`.

## Pull protocol

Consumers pull pages from producers over plain HTTP (Trino-style long poll):

- `GET /exchange/<query>/<stage>/<task>/<attempt>/<bucket>/<token>` returns pages with seq ≥ token, contiguous and in seq order, up to a byte limit. It waits up to a timeout when no page is ready yet, and answers with the next token and whether the task has finished with no page left.
- Tokens are per consumer task. A token acknowledges, for that consumer, every page below it; a page is released only when every consumer reading its bucket (all consumers of a broadcast) has acknowledged it. Re-sending the same or an older token returns the pages again, except under `none`, where a page already released answers *gone*.
- The consumer keeps `next`, the seq it needs. It accepts a page only when its seq equals `next`, skips a page below `next` (a duplicate after a retry, a replay, or an attempt switch), and refetches on a gap. This rule alone gives exactly-once, in-order pages; it relies on [deterministic output](#determinism).
- A consumer may switch to another attempt of a replayable task at any time (after a producer loss, or to a speculative attempt) and keeps its `next`.
- Answers other than pages: *gone* when an acknowledged page was released (`none` level only; the query retries), *unknown attempt* when the attempt was lost (the consumer asks the coordinator for a live attempt or the committed output).
- A consumer that finishes sends a final acknowledgement, which releases the producer's buffers under `none`.
- Starting a producer task's streams, a consumer asks for the first pages of all of them in one request (`PageFetcher.fetchStarts`), and fetches a stream on its own only past those pages. Each answer is the one a fetch from token 0 gives, so the accept rule and the exchange model don't change. A consumer reading many small buckets (a re-planned stage coalesced into few tasks) then pays a round trip per producer task, not per (producer task, bucket) stream.
- Code (JVM): `WorkerServer` serves `GET /exchange/<query>/<stage>/<task>/<attempt>/<bucket>/<token>?consumer=<id>&maxBytes=<n>` from the worker's `AttemptOutput`s, `POST …/<attempt>/starts?consumer=<id>&maxBytes=<n>` answers the first pages of the buckets in its body without waiting, and `POST …/<attempt>/done?consumer=<id>` is the final acknowledgement; `HttpPageTransport` is the client, and a worker it can't reach answers *unknown attempt*. Bodies are `ClusterWire` messages (a version, then the answer: pages as their checked bytes, *gone*, or *unknown attempt*).

## Multi-process workers

Workers in other processes use the same `ClusterCoordinator` and `ClusterWorker` as the in-process cluster; only the two interfaces go over HTTP (JDK server and client; no uni RPC).

- `HttpCluster` serves `CoordinatorApi` as `POST /cluster/<call>` (`CoordinatorServer`); `HttpClusterWorker` calls it with `HttpCoordinatorClient` and serves its pages with `WorkerServer`. Every request carries the cluster's shared secret in `X-Wvlet-Cluster-Token`; a request without it gets 401.
- `ClusterWire` encodes leases, locations, heartbeats, statistics, errors (status code and message), and fetch answers. Each message starts with `ClusterWire.Version`, and coordinator and workers run the same build, as for fragments. A lease's fragment is encoded with `LocalObjects.none`: a query with a stage that can't leave the coordinator's process (`ClusterPlan.processBound`) runs on the local engine (`QueryCluster.accepts`).
- A worker spills an attempt's pages to its spool directory (`LocalExchangeSpool`) when consumers don't take them within `spillAfterMillis` of the buffer filling (`bufferBytes`); a fetch reads memory, then the spool, in seq order. The spool is deleted when the query ends.
- A worker process is `ClusterWorkerMain` (`wvlet cluster worker` on the JVM CLI). `WorkerLauncher` starts them as child JVMs on the coordinator's classpath (`LocalProcess`) or with `ssh -o BatchMode=yes <host> wvlet cluster worker …` (`Ssh`); `startAll` waits until all of them registered. A launched worker reads the token from the first line of its stdin, so it never appears on a command line, and exits when stdin closes, so stopping the launcher, or losing the ssh connection, stops it. Id, advertised host name, and slots default to the worker's own host, pid, and CPU count. A worker that can't reach the coordinator keeps trying: its heartbeat registers it once the coordinator answers.
- Tests: `MultiProcessClusterTest` runs TPC-H and TPC-DS against DuckDB on 3 worker processes, and halts the process that starts a leaf task's first attempt (`--halt-on-task`) in the middle of a query; the task runs again elsewhere and the rows don't change. `DistributedTPCHBench` (skipped unless `WVLET_DIST_BENCH_DATA` is set) times TPC-H on worker processes on several hosts against the local engine and checks that the rows match.
- Tests: `HttpClusterTest` runs TPC-H (3 workers, every join partitioned, a 1 KB buffer so most pages are served from spools) and TPC-DS (4 workers) against DuckDB through HTTP workers in the test JVM; `HttpClusterFaultTest` kills an HTTP worker running a leaf task (it runs again) and one running a consumer task (the query runs again); `ClusterWireTest` checks each message.

## Backpressure and spill

Producers never block on slow consumers.

- Each attempt buffers unacknowledged pages in memory per bucket. When a buffer stays full past a short threshold, or the consumer stage isn't scheduled yet, the producer keeps running and moves its oldest pages to a spool (local disk, or the object store under `durable`); a new page always enters memory. A page produced below a token every reader already sent is released as it is made.
- A page keeps its seq in every tier. The page server reads memory, then local disk, then the object store, and answers in seq order whichever tiers hold the pages.
- A finished task holds no memory and no task slot: its remaining pages are spooled and served by the worker process, not the task.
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

## Leases and retry

- Workers pull tasks from the coordinator and hold a lease renewed by heartbeat, using the lease and fencing model of `ItemStore` / `TaskQueue` / `TaskApi` (its Lean model is in [formal verification](formal-verification.md)). Tasks are sized from data (row-group bytes, measured bucket bytes), many more than workers.
- Unlike activity items, task attempts are idempotent: an expired lease starts a new attempt at once, and a straggler may get a speculative attempt while the first keeps running.
- A heartbeat from an attempt whose task committed or was superseded is answered with *cancel*.
- A task that runs out of attempts fails the query.

## In-process cluster

`LocalCluster` (JVM and Native) runs a `StagePlan` on N in-process `WvletEngine` workers at durability `none`; `ClusterAccelerator` is the planner's entry point (it takes the root of every plan the planner lowers). This is milestone D3: multi-process workers (D5) change the transport and the control plane, not these rules.

- The coordinator and the workers meet only through two interfaces (`ClusterProtocol.scala`), so scheduling, commits, loss handling, and re-planning run the same in one process and over the network:
  - `CoordinatorApi`, the control plane: `register`, `heartbeat` (its reply names the queries whose tasks stop), `lease` (a `TaskLease`: the encoded fragment, the task's slice, output partitioning, bucket readers, page and chunk sizes), `locate` (the live attempt of a producer task, or *wait*), `complete` (with per-bucket statistics) and `fail`. `ClusterCoordinator` implements it.
  - `PageTransport`, the data plane: a `PageFetcher` for an attempt on a worker. A worker that can't be reached, or no longer has the attempt, answers *unknown attempt*; one that hasn't started a leased attempt yet answers no pages.
- `ClusterWorker` holds its attempts' `ExchangeBuffer`s and serves them; a fetch waits for the next page (the long poll). Consumers find producers through `LocatingProducers`, which avoids an attempt that answered *unknown* until the coordinator names another.

- Every task of every stage is queued at once, producers first, so a consumer is leased only after every task it reads; producers never wait, so the schedule can't deadlock. A stage waiting at a [re-planning](#re-planning) barrier, and every stage that reads it, is queued once the barrier passes. A worker thread waiting for a producer task without a live attempt runs queued tasks that read no exchange itself, so consumers holding every slot can't starve a re-run.
- Every task decodes its stage's fragment before it runs, as a remote worker would. A fragment that can't leave the process (an in-memory source, a key-set filter, a dynamic lambda) is encoded against the query's `LocalTable`, and `ClusterPlan.processBound` says why; such a stage can't run in another process.
- The commit marker lives in the coordinator: the first attempt to finish wins, and a committed attempt lost with its worker before its consumers finished is cleared.
- A worker that misses heartbeats for `leaseMillis` loses its attempts that some consumer still needs. A replayable task without exchange inputs runs again, and its consumers skip the pages they read; any other loss runs the query again (`queryAttempts`). The coordinator reads the whole result before returning a row, so a query run again returns each row once.
- The planner doesn't compute shared CTEs at plan time (`recomputesSharedCTEs`): the cut computes each in its own stage or in each reader's stages.
- A stage may have several consumer stages (a shared stage). Each bucket's readers are the union of every consumer's tasks that read it, so a page is released once all of them acknowledged it; a producer gets its readers only once none of its consumers waits at a barrier, and a lost producer runs again while any consumer needs it. Re-planning never switches a build with several consumers to broadcast, nor merges a probe stage with several consumers, or one whose inputs the join's stage also reads.
- A worker runs its tasks' operators on the process's shared pool, or with `ClusterOptions.workerThreads` on a pool of its own, as a worker process would. `QueryCluster.counters` reports exchange pages, rows and bytes of committed attempts (from their bucket statistics), fragment encode and decode time, worker time in `ExchangeSink` and in exchange fetches, and each worker's peak of buffered pages. `WVLET_ENGINE_BENCH_CLUSTER` times a bench's queries on the local engine and on clusters of N workers with the same threads in total ([benchmark guide](../website/docs/development/benchmark.md)).

## Re-planning

- The coordinator re-plans at natural barriers, when a join build, a final aggregation's input, or a sort's input finishes, using the committed statistics. Streaming stages above a barrier may already hold leases but have fetched nothing, since the barrier emits nothing before it finishes.
- A rewrite changes only stages none of whose tasks has fetched a page; their leased attempts are cancelled and re-issued. Producer stages that already run keep their fragments and buckets, and the new plan reads those buckets.
- A bucket some consumer has fetched a page of stays with that consumer. Buckets nobody has read may move: to an idle worker, coalesced with small ones, or split by producer task when it is hot (each consumer of the split reads the bucket from a subset of the producer tasks, and the other join side is copied to each).
  - `BucketAssignment` is the coordinator's map from each (bucket, producer task) stream of a stage's hashed inputs to its consumer task, with the guarded `read`, `move`, `split`, and `replan` of the Lean model; a stream counts as read once a consumer task that reads it is leased. `BucketAssignment.fromBytes` packs buckets in order into tasks of about total bytes / max tasks, and splits a bucket larger than that by producer task.
  - Only the probe side of a join may split (`Replanner.splitInput`): the input reached from the stage's root through filters, projections, unnests, and the left sides of inner, left, semi, anti, and cross joins whose right sides read only hashed and broadcast inputs. Each consumer of a split bucket reads those right sides' bucket whole. Aggregations, DISTINCT, windows, and set operations only move whole buckets.
- Above a finished build, the switch between broadcast and partitioned joins, join order, and the final aggregation's partition count may change.
  - `Replanner.broadcastSwitch`: a partitioned per-left-row join whose build stage turned out small reads that stage's buckets whole in every task, and its probe stage merges into the join's stage (it runs the probe fragment below the join, as many tasks as the probe stage had; the probe stage keeps no task). The build stage's output is read as it was written. The cutter marks such builds `broadcastCandidate` (estimated at most `adaptiveBroadcastRows`), so the coordinator can hold the probe and join stages until the build commits.
- Statistics per committed producer task are rows and bytes per bucket (`StageOutputStats`), from `ExchangeBuffer`'s counters.
- Runtime join filters across stages (`ClusterOptions.joinFilters`, off by default, and `distributed_join_filters`; `JoinFilters`): a partitioned join that drops unmatched probe rows (`Lowering.filteredProbe`), where the probe stage reads only scans and broadcasts and nothing else reads it, and where the build stage is estimated at most `ClusterOptions.joinFilterBuildRows` rows on an integer or date key, holds the probe stage until the build commits. This is the per-edge choice of waiting over streaming. The build's tasks are leased with a `keyColumn` (one of the build stage's hash keys). Each task reports that column's `KeyStats` with its commit: the range, and the distinct keys when there are at most `JoinFilters.MaxKeys`. The coordinator merges them and rewrites the held probe fragment before any lease. A filter over the scan column the probe key comes from keeps only keys in the range, or in the list when the keys have gaps, and a row-group filter on the scan skips groups outside the range. The filter is in the fragment, so every attempt of a probe task reads the same rows (see [Determinism](#determinism)). When a build task reports no statistics (a non-integer value), the probe runs unfiltered. A range covering more than half of the probe column's source range filters nothing, and is dropped. Off by default: at TPC-DS SF10 c4 the filters cut exchanged bytes 13% but saved no wall time, because the probe waits for its build. Turning it on per edge is the D4 choice between waiting and spooling.
- Each rule is an `Optimization` toggle with an A/B, as in the local engine:
  - `distributed_adaptive_broadcast`: the coordinator holds a candidate's probe and join stages until the build commits, and switches when the build has at most `ClusterOptions.adaptiveBroadcastRows` rows (candidates: builds estimated at most `adaptiveEstimateRows`). Candidates are found again from the current plan after each switch, since a switch may merge one candidate's join stage into another's.
  - `distributed_adaptive_buckets`: a stage whose hashed producers all end in an aggregation or a sort (it can read nothing before they finish) is planned when they commit, with buckets mapped by `BucketAssignment.fromBytes` (tasks of at least `minTaskBytes`, at most the cut's task count, hot probe buckets split). With `ClusterOptions.waitForJoinInputs`, a stage with a split input also waits for its streaming producers: the per-edge choice of waiting over streaming, off by default.
- How the coordinator applies a decision (`ClusterCoordinator.QueryRun`): the run keeps its own re-planned `ClusterPlan` (a merged stage's fragment is encoded again); a held stage's tasks are not queued, nor those of stages reading it; a producer leased while its consumer stage is held gets no readers (`TaskLease.readers` is None, so no page is released), and the readers reach its worker in a heartbeat reply once the consumer is planned. A consumer task's lease records its streams as read in the stage's `BucketAssignment`. The coordinator reads the result once the root stage is queued, as re-planning may change its task count.
- Tests: `ReplannerTest` (coalescing, hot-bucket splits, the guards, and the broadcast switch on TPC-H q3); `LocalClusterReplanTest` forces each rewrite (tiny builds, an aggregation's small buckets, a skewed join key) and checks the local engine's rows with the toggle on and off; `ExchangeConformanceTest` replays the model's re-planning walks against `BucketAssignment`.

## Coordinator recovery

Under `durable`, a query's coordinator state lives in the exchange's object store under `<root>/<query>/`, every record written once with `putIfAbsent` (`QueryJournal`), so a coordinator that restarts resumes the query from a listing. Workers keep running, writing, and committing the attempts they leased while no coordinator runs.

- Each coordinator that runs the query claims the next epoch (`_epochs/<n>`) and numbers its attempts within it (`QueryJournal.attempt`). A restarted coordinator must never reuse an attempt number: an attempt an earlier one started may still write under that prefix.
- The plan and each re-planning decision are records (`_journal/<name>`) written before any task runs under them. A restarted coordinator reads a recorded decision instead of deciding again: tasks that committed under the first decision would otherwise be mixed with tasks under another bucket assignment.
- Only tasks without a commit marker run again.
- A sweep deletes the output of attempts whose task's marker names another attempt or says *superseded*. Attempts of a task that hasn't committed stay, since any of them may still commit. `purge` deletes the query's prefix after it ends.
- Model: `WvletFormal/Exchange/Recovery.lean` proves that a committed attempt's output stays readable and that the result equals a run without a restart; epoch-qualified attempt numbers, recorded decisions, and the guarded sweep are each shown necessary. `RecoveryConformanceTest` replays its traces against `QueryJournal`, `ObjectStoreCommitMarkers`, and `ObjectStoreSpool`.

## Scope of v1

- Workers are plain processes started over ssh.
- One distributed query runs at a time per cluster; `QueryService` admission queues the rest.
- Under `durable`, the coordinator's state (the stage DAG, re-planning decisions, and task commits) lives in the same object store as the exchange, as `putIfAbsent` objects, so a new coordinator rebuilds it from a listing. No separate database or catalog log is needed.
- `save to` and CTAS run their reads distributed and write the result on the coordinator.

## Tests

- The exchange protocol (pull, accept rule, tiers, durability levels, commits, bucket re-planning with hot-bucket splits by producer task) has a Lean model; a change to it updates the model first (see [formal verification](formal-verification.md)).
- Conformance against DuckDB, the local engine's oracle: `LocalClusterConformanceTest` runs TPC-H (2 workers, every join partitioned by the cut, scans dealt in 1000-row chunks) and TPC-DS (4 workers, small joins broadcast, scans sliced by row group) with small pages and re-planning on (TPC-H switches builds of at most 2000 rows and waits for join inputs), and TPC-H again with both re-planning toggles off, in CI; multi-process workers on several machines come next.
- Fault injection: kill a worker mid-stage, drop or duplicate a commit, restart the coordinator under `durable`; results stay unchanged. `LocalClusterTest` kills a worker running a replayable leaf task (the task runs again) and one running a consumer task (the query runs again).

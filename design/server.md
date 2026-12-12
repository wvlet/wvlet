# Server

`wvlet-server` runs queries for the UI, the `wvlet` CLI's server client, and SDKs over the HTTP API. See the [system map](../ARCHITECTURE.md) for where it sits.

## HTTP server

- [`WvletServer`](../wvlet-server/src/main/scala/wvlet/lang/server/WvletServer.scala) runs on uni's built-in HTTP server (`Http.server`), with one virtual thread per connection. A handler may block, and concurrent handlers have no cap: only queries are bounded, by admission. uni picks another backend if one is on the classpath, so don't add `uni-netty`.
- It listens only on 127.0.0.1 and answers only loopback `Host` names. Bodies are read and decompressed before the bearer token is checked, so both sizes are capped (`MaxRequestBodyBytes`). `WvletServerHttpTest` is the gate of this exposure: `./sbt "server/testOnly *WvletServerHttpTest *WvletServerAuthTest"`.

## Query lifecycle

- [`QueryService`](../wvlet-server/src/main/scala/wvlet/lang/server/QueryService.scala) admits queries QUEUED → RUNNING → FINISHED / FAILED / CANCELED ([`QueryStatus`](../wvlet-api/src/main/scala/wvlet/lang/api/v1/query/QueryStatus.scala)). Clients poll `fetchNext` by id.
- Admission ([`QueryManagerConfig`](../wvlet-server/src/main/scala/wvlet/lang/server/QueryManagerConfig.scala), `--max-running-queries` / `--max-queued-queries`): a fixed worker pool runs at most `maxRunningQueries`; past `maxQueuedQueries`, `enqueue` throws RESOURCE_EXHAUSTED. The limits apply to every engine, not only the in-process one.
- Per-session order: statements of one session run one at a time, in order, because a session's compiler is not thread-safe. The dispatcher starts the oldest queued query whose session is idle, so a busy session never holds a worker. [`ScriptRunnerSessions`](../wvlet-server/src/main/scala/wvlet/lang/server/ScriptRunnerSessions.scala) gives each session its own runner, so `use` changes only that session; idle sessions are evicted after an hour.
- Cancel is best effort: the status becomes CANCELED at once and later completion is discarded. A queued query leaves the queue and never starts; a running one keeps its slot until its statement returns.
- Query ids ([`QueryIdGenerator`](../wvlet-server/src/main/scala/wvlet/lang/server/QueryIdGenerator.scala)) are `yyyyMMdd_HHmmss_<seq>_<server>` strings. They are `String` on the wire: uni's router encodes return values with runtime weavers that ignore a custom `given Weaver`, so a value class would not round-trip as a plain string.
- A resubmitted `QueryRequest.requestId` returns the query it started while that query is kept.
- Every query reports CREATED and COMPLETED [`QueryEvent`](../wvlet-server/src/main/scala/wvlet/lang/server/QueryEvent.scala)s, plus STARTED unless cancelled while queued. The server logs them as JSON lines per UTC day under `<target>/logs`. Listener failures never fail a query.
- Finished queries (and their result rows) are dropped after `finishedQueryRetention` or beyond `maxFinishedQueries`; eviction runs on submission and completion.

## Monitoring

- `wvlet server` starts the server (`WvletMain.server`); `wvlet ui` was removed. The web UI is served from `${prog.home}/web` and polls the monitoring calls ([plan](../plans/2026-11-27-server-ui.md)).
- The web UI's screens live in `wvlet-ui`; `wvlet-ui-main` is only the Vite entry packed into `web/`. Four job views (Pulse, Flows, Agents, Explore) come first and the workload console (Queries) and Flow runs are their drill-downs ([plan](../plans/2026-11-28-server-ui-jobs-to-be-done.md)). The UI has no chat box: conversational agents reach the server over MCP and show up in Agents. Editor and Explore runs go through `submitQuery` with a per-tab session id, so they show in `listQueries` like any client's.
- The job views read only `getClusterInfo`, `listQueries`, and `FlowApi`. Plan signatures (literals masked in the query head), median ± MAD run-time bands, and attention cards are computed in the browser from the kept queries and recorded flow runs, so their history is the query retention. Stage times and rows come from the run store (`StageRunRecord`, all three stores; absent in older records). `listRuns` fills `FlowRunSummary.stages` only for the latest `stageRunsPerFlow` runs of each flow, so the poll stays small. A row count must never scan a table or wait for another stage: `FlowStageEngine.rowCount` returns None on engines that can't answer from metadata, and the executor counts after reporting the stage's success, on a thread of its own, so a slow or failed count can't fail or delay a stage. `FlowApi.getFlowGraph` compiles the work folder's flows on each call and returns each stage's inputs and `depends on` stages; files that fail to compile come back as errors, not as a failed call.
- `FrontendApi.listQueries` / `getQueryDetail` read the kept queries only (same retention as `getQueryInfo`); there is no history from the event logs. The page token is the admission number of the page's last query, not an id: ids can tie within a second.
- Per-query SQL, engine plans, and memory come from the `QueryRecorder` the service passes to `runStatement` as its `QueryProgressMonitor`: connectors call `newQuery(sql)`, and `WvletEngine.execute` calls `engineQueryStarted(plan, memoryContext)` on the query's worker thread. It keeps at most 100 SQL statements and plans, and only the memory contexts still holding memory (statements run in order, so earlier ones fold into the peak).
- `getClusterInfo` reads the memory pool (including `MemoryPool.killedQueries`) and `TaskRunner.load` (busy threads and waiting tasks of the engine task pools against `parallelism`, not the coordinator pools; snapshots, not synchronized). Neither changes plans, so neither has an `Optimization` toggle.
- Any token holder sees every session's queries; per-user access control is a follow-up.

## Editor language services

- `EditorApi` ([`EditorApiImpl`](../wvlet-server/src/main/scala/wvlet/lang/server/EditorApiImpl.scala)) answers `checkQuery`, `completeQuery`, `hoverQuery`, and `listCatalog` for a session's editors, without running anything. The Explore cells and the Queries editor of the web UI call it.
- Each session's [`SessionLanguageService`](../wvlet-runner/src/main/scala/wvlet/lang/runner/editor/SessionLanguageService.scala) compiles on a compiler of its own, made by the same factory as the session's: completion and hover compile units into the compiler they're given, and the session's compiler isn't thread-safe, so they must never touch it while a statement runs. Before each call it takes the session's current catalog and schema, so `use` applies. Calls are serialized per session.
- A check reports the compile errors of the text; the typer leaves unknown table names unresolved, so those surface when the query runs.
- Test: `./sbt "server/testOnly *EditorApiImplTest"`.

## Limits

- CPU: in-process engine queries share one task pool, which picks tasks across queries by a multilevel feedback queue on their run time ([engine](engine.md#fair-task-scheduling)), so a short query isn't queued behind a long one's morsels. Coordinator tasks are picked across queries the same way, by their own run time, and a query computing shared CTE results runs those no coordinator has started itself. Tasks are not preempted, and queries routed to DuckDB or Trino are outside it.
- Memory: each in-process engine query counts its join builds, aggregation tables, sort and window buffers, shared CTE results, and buffered results against a `MemoryContext` ([engine](engine-memory.md#counting)) and fails with RESOURCE_EXHAUSTED past `--max-query-memory` (`QueryManagerConfig.maxQueryMemory`, default none).
- At startup the server makes `QueryManagerConfig.newMemoryPool()` the process pool (`MemoryPool.setProcessPool`), so every session's engine shares it. `--memory-pool-size` (default 70% of the max heap) is a soft capacity: the dispatcher starts no queued query while the pool is over it and some query is running (only running queries release memory), and re-checks on every completion. No spill ([plan](../plans/2026-11-27-engine-memory-accounting.md)).
- Low-memory killer (`--low-memory-killer-delay`, `QueryManagerConfig.lowMemoryKillerDelay`, default 5 s): when the pool stays over capacity that long with more than one engine query open, `MemoryPool.killLargestIfStillOver` marks the query holding the most bytes; it fails with RESOURCE_EXHAUSTED through the normal error path (FAILED status, COMPLETED event). One victim at a time, and the delay restarts when the killed query closes. Reservations past capacity check it, and `QueryService` checks on a 500 ms timer, since a query holding memory without growing never reserves ([plan](../plans/2026-11-27-memory-follow-ups.md)).
- Memory counts only in-process engine queries; DuckDB and remote engines are not counted.

## Remote access

- A server's queries come from others, so they read nothing remote unless `--allow-remote <prefix>` (repeatable) allows it. `WvletServer.design` sets the process-wide `RemoteAccess` policy before any service is built, and nothing undoes it; a bad prefix fails the start. Remote writes are refused, also those that DuckDB would do (`RemoteAccess.checkWrite`). A DuckDB or Trino connector still opens what its own table functions and raw SQL name. See [remote files](engine.md#remote-files) for what must check it.
- Query text, errors, SQL, and plans are shown and logged without the query strings and user info of the URLs in them (`UrlRedaction`).

## Tests

- [`QueryManagerTest`](../wvlet-server/src/test/scala/wvlet/lang/server/QueryManagerTest.scala) holds queries in their slot with a listener that blocks STARTED events, so admission tests don't depend on query run times. [`QueryMonitorTest`](../wvlet-server/src/test/scala/wvlet/lang/server/QueryMonitorTest.scala) covers listing, detail, engine plan and memory capture, and cluster info. With [`QueryServiceTest`](../wvlet-server/src/test/scala/wvlet/lang/server/QueryServiceTest.scala) and the RPC round trip: `./sbt "server/testOnly *QueryManagerTest *QueryServiceTest *QueryMonitorTest *QueryIdRpcRoundTripTest"`.

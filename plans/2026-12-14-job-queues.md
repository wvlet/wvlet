# Job queues: durable job history in L-Store, multiple queues, resource-aware admission

## Goals

- One notion of a **job** for everything the server runs on someone's behalf: an interactive query, a native-protocol statement, and a flow run (manual, scheduled, resumed). Each job has an id, an owner, a queue, a state, and a history that outlives a restart.
- Job history is stored in L-Store, so operators query it with Wvlet itself (`from wvlet_server.jobs where ...`), keep it as long as they want, and feed it to the UI, instead of reading in-memory lists that keep one hour or JSON log lines.
- Several **job queues**, each with its own concurrency and queue limits, priority, and resource share, so one org's nightly flows can't starve another team's interactive queries, and batch work can be held back while the machine is busy.
- Admission that looks at the machine and the engines, not only a fixed slot count: memory, CPU, and the free capacity of each execution target (the in-process engine, Wvlet clusters, Trino, DuckDB, Snowflake).
- An API (RPC, CLI, UI) to submit, inspect, cancel, and retry jobs and to see and change queues.

## Background

What exists today, and the gap each part leaves:

- **Queries** (`QueryService`, [server](../design/server.md#query-lifecycle)): one global admission with `--max-running-queries` worker slots and `--max-queued-queries`, per-session ordering, a memory-pool gate (no new query starts while the pool is over capacity), and a low-memory killer.
  - Gap: one queue for everyone; no per-org, per-user, or per-project limits; no priority.
  - Gap: state lives only in memory. Queued queries are lost on restart, finished ones are dropped after `finishedQueryRetention` (1 h) or past 1000, and `QueryEvent`s go to JSON log files nothing reads back.
- **Flow runs** (`FlowRunStore`: file, SQLite, or Postgres; `FlowScheduler`; `ProjectFlowRuns`): durable run records with leases, cross-process cancel markers, a per-flow `concurrency:` limit (`claimRunSlot`), cron schedules per project.
  - Gap: flow runs run on `ThreadManager` threads and never pass `QueryService` admission, so `--max-running-queries` doesn't bound them; only the shared engine task pool and memory pool do.
  - Gap: the only limit is per flow. Nothing limits a project's, an org's, or the server's flow runs in total.
  - Gap: run history lives in a store separate from query history, and isn't queryable with Wvlet.
- **Activity tasks** (`ItemStore` / `TaskQueue` / `TaskApi`, SQLite, with a Lean model): leases, fencing by attempt id, `uncertain` on lost workers, restart reconciliation. This is the most complete durable state machine in the code base, but it is for activity items inside a flow stage, not for jobs.
- **Engine resources**: `FairTaskQueue` shares CPU between in-process queries (MLFQ by run time); `MemoryPool` counts in-process query memory; `getClusterInfo` reports both, and `TaskRunner.load`. Admission uses the memory pool only, never CPU load.
- **Clusters**: the engine has a cluster (`ClusterCoordinator` leasing tasks to workers, `ModeSelector` choosing local or cluster per query, [distributed](../design/distributed.md)), but the server doesn't host a coordinator yet: `wvlet cluster worker` only starts workers, and only tests and benchmarks build a `ClusterAccelerator`. Remote engines (Trino, Snowflake) are reached through connectors. Nothing knows their free capacity, and no job is routed by it.
- **Storage**: L-Store is the analytical store (optimistic commits, one log batch per commit; retention expires versions and files, not rows). The OLTP engine (JVM and Native) is a transactional key-value store with group commit, replicas, and a batch mirror into L-Store ([OLTP](../design/oltp.md#l-store-mirror)); it has no release yet, so its log format may still change, and only the CLI depends on it today, not the server.
- `system.<name>` is reserved: the engine resolves it as built-in relations of the current database (`system.catalogs`, `system.branches`, ...), so job history needs another name.
- **Access control**: every job needs `run_job` on the caller's org; project runs need `trigger`; runs execute as the project's run-as principal ([access control](../design/access-control.md)).

## Design

Lane: Standard — a new persisted store and API surface, and a new admission model for every query. Always-gate areas: a new storage path and format (`<work>/.wvlet/jobs/`, the mirrored history tables) and a security boundary (who may read job history). This PR is the design only; implementation follows as the phases below.

### User flow

- **Operator sets up queues.** An admin writes queues in a `queues.jsonc` next to the access policy (or `--queues <file>`): a tree such as `root > interactive`, `root > batch > org:<org>`, with limits on each node and selectors that pick a queue from the job's principal, org, project, kind, and client tag. Without the file, the server has one `default` queue with today's `--max-running-queries` / `--max-queued-queries`, so nothing changes for existing setups.
- **User submits work as today.** `submitQuery`, `POST /v1/statement`, `FlowApi.startRun` / `resumeRun`, and a cron fire each create a job; the answer carries the job id (the query id stays the same string). A client may ask for a queue (`queue:` in the request, `-q` in the CLI); the selector decides whether it may.
- **User watches it.** `wvlet job list|show|cancel|retry` and the UI's Queries/Flows screens show the job's queue, position, state, why it waits ("queue `batch` at 4/4 running", "memory pool at 92%", "cluster `c1` has no free slots"), and its run time.
- **Operator watches queues.** A Queues view and `wvlet queue list` show each queue's running, queued, limits, and the resource signals that gate it; an admin changes a limit at run time (`wvlet queue set batch --max-running 8`), which is written to the job store, not to the file. The store's value wins until the file's entry for that queue changes; then the file wins again, so an edited file is never silently overridden.
- **History.** Users read their history through `JobApi.list` / `wvlet job list` / the UI, which apply the `listQueries` rule: own jobs, the org's for an org admin, all for a server admin. The raw tables `wvlet_server.jobs`, `wvlet_server.job_events`, and `wvlet_server.queue_stats` are an L-Store database readable by server admins only, since grants have no row filters; granting it to others is the admin's choice. Retention is a setting (`keep: 90 days`), enforced by a sweep that deletes expired jobs in the job store (the mirror carries the deletes), not by a count in memory.
- **Restart.** Queued flow runs come back queued in the same order. Queued and running queries and statements become `FAILED (server restarted)`: they depend on in-memory session state (`use`) and on result slugs that are never stored, so no client could read a re-run's result. Running flow runs become resumable, as today. Nothing runs twice by itself.

### Decisions

- **Job model.** A job is the unit of admission: kinds `query`, `statement` (native protocol), `flow_run`; more kinds (model builds, activity batches) can be added later. Stages, engine tasks, cluster tasks, and activity items stay children of a job; they are not admitted through queues. A flow run takes one job slot for the run; each of its stage queries additionally takes a slot from the run's queue's target (see Resources), so a flow can't run 50 stages at once on a queue limited to 8 concurrent engine queries.
- **States.** `QUEUED → RUNNING → FINISHED | FAILED | CANCELED`, plus `LOST` for a running job whose owner process died without a result (the `uncertain` rule of `ItemStore`: never retried unless the job kind is replayable and the queue allows it). State changes are fenced by an attempt id, as in `TaskQueue`.
- **Queues as a tree.** Each node has `maxRunning`, `maxQueued`, a `weight` (share of the parent's slots when both have work), a `priority` among siblings, optional `maxMemory` (share of the memory pool), and a `target` (which execution targets its jobs may use). A job is admitted when every node on its path has room. Siblings are served by weighted fair share, oldest first within a node. This is Trino's resource-group shape, which operators already know.
- **Selectors.** An ordered list of rules (principal, group, org, project, job kind, client tag, source) → queue path, the first match wins; a path may use `${org}`/`${user}` to create per-org or per-user leaf queues on demand. A user can name a queue only if a selector would allow it; `run_job` stays the permission to submit at all.
- **Resources and targets.** A `ResourceMonitor` per execution target reports a capacity snapshot: the local engine (memory pool, `TaskRunner.load`, system load average), a Wvlet cluster (live workers, free slots, from coordinator heartbeats), and remote engines (configured concurrency per connection, optionally the engine's own report, e.g. Trino's running-query count). The dispatcher admits a job only when its queue path has room and its target has capacity; the job records the signal that held it back. Monitors are read on admission and on a short timer, never per row.
- **Routing.** A queue's `target` lists allowed targets in preference order (`local`, `cluster:c1`, `trino:prod`). For in-process queries, `ModeSelector` still decides local vs. cluster per query, but only among the targets the queue allows and that have capacity. This needs the server to host a cluster coordinator first, which it doesn't today; named clusters then become a server setting (`clusters:` in the queues file or profile).
- **Remote dispatch.** A target may also run a whole job outside the server: a container launched per job or kept warm (AWS Lambda, ECS, Kubernetes) running the `wvlet` CLI on the job's spec. Such a runner leases the job and heartbeats through `JobApi`, fenced by the attempt id, as activity workers do through `TaskApi`, and its capacity is the target's configured concurrency. The target interface and the job spec (project revision, flow or statement, run-as principal) are shaped for this from J1; the launchers come later.
- **Flow runs stay outside `--max-running-queries` until J3.** Bounding them earlier would change admission twice; J3 admits them through their queue once.
- **Live state in the OLTP store, history in L-Store.** Job and queue state (each transition, the lease, the cancel flag) is written to an OLTP store under `<work>/.wvlet/jobs/` (durable server state, like `--projects-dir`, not the disposable `target/`). Its tables are mirrored into the L-Store database `wvlet_server` by the existing `MirrorSubscriber`, so `wvlet_server.jobs` is the current row per job and `wvlet_server.job_events` the append-only transitions. Heartbeats update the lease in memory and are written only at lease-renewal granularity, so they don't flood the log.
- **One API.** A `JobApi` RPC (`submit`, `get`, `list` with filters and a page token, `cancel`, `retry`) and a `QueueApi` (`list`, `get`, `setLimits`, admin only for changes). `QueryService`, `StatementHandler`, `FlowApi`, and `FlowScheduler` become callers of the job manager; their wire formats stay, and `QueryInfo`/`FlowRunSummary` gain `jobId` and `queue`.
- **Flow run store.** `FlowRunStore` keeps stage-level detail (stages, attempts, rows); the job store owns run-level state and admission. `claimRunSlot` becomes a queue selector rule (`concurrency:` of a flow is a per-flow leaf queue with `maxRunning`), so there is one admission path. The file, SQLite, and Postgres run stores stay for the CLI's local `wvlet flow` use without a server.
- **Store format.** The server gains a dependency on `wvlet-oltp`. Until the OLTP log format is released, the job store records its format version; a build that can't read it moves the old folder aside and starts an empty store, and history already mirrored into L-Store stays readable. Losing queued flow runs on such an upgrade is accepted before 1.0.
- **Single owner first.** One server owns a job store. Several servers sharing one queue (leader election, OLTP replicas) is a later phase, and the design keeps it possible: every transition is a fenced transaction in the store, not a decision held in memory.
- **Formal model.** Admission (no node over its limits, fair share between siblings, no job admitted twice, fencing on restart) gets a Lean model next to `TaskQueue`'s, with conformance traces, before the dispatcher lands ([formal verification](../design/formal-verification.md)).

### Phases

- **J0 (this PR).** The design note; a `design/jobs.md` page is written with J1, once contracts exist in code.
- **J1.** Job model, OLTP job store (server depends on `wvlet-oltp`), `wvlet_server.jobs` / `job_events` mirror and retention sweep, `JobApi` read calls; interactive queries and statements become jobs in the single `default` queue. Behavior and limits unchanged.
- **J2.** Queue tree, selectors, `queues.jsonc`, weighted fair dispatch, `QueueApi`, CLI `wvlet job` / `wvlet queue`; Lean admission model.
- **J3.** Flow runs as jobs; stage queries take target slots; `claimRunSlot` folded into queues.
- **J4.** Resource monitors (CPU, memory, remote engines), waiting reasons, run-time limit changes.
- **J5.** A cluster coordinator hosted in the server, named clusters, and routing by queue target; UI Queues view and history pages.
- **Later.** Remote dispatch launchers (AWS Lambda, ECS, Kubernetes) as targets; Model builds and activity batches as jobs; several servers sharing a queue; preemption or killing by queue priority; row filters so non-admins can query the history tables directly.

## Alternatives and Why Not?

- **Write each transition straight into L-Store tables.** One L-Store commit per transition makes thousands of tiny log batches and optimistic-commit conflicts between the dispatcher and workers; the OLTP store exists to take those writes and mirror them in batches.
- **Keep SQLite/Postgres stores (as `FlowRunStore` does) for jobs.** Not queryable with Wvlet, JVM-only (SQLite JDBC), and a second history next to L-Store.
- **Only in memory, with an event log replayed on restart.** That is today's query path; it loses queued jobs on a crash between log flushes and gives no queryable history.
- **One queue with per-org caps instead of a tree.** Covers the first case but not interactive-vs-batch splits, weights, or per-target limits; the tree with one `default` node costs nothing for small setups.
- **Admit stages, not runs.** Finer control, but a run could start and then starve mid-way; admitting the run and giving its stages target slots keeps both limits.
- **Delegate to an external scheduler (Airflow, Kubernetes queues).** Wvlet's server, CLI, and embedded uses need admission without another system, and the engine's memory and CPU signals live in-process.

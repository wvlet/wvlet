# Distributed engine: from benchmarked to operable

## Goals

- A user can start a cluster from the documentation, run a query on it, and see that it ran there.
- An operator can see workers, queries, stages, and tasks while they run, and find why a query is slow, stuck, or kept local.
- The cluster reads the data people have: object stores, Iceberg, and L-Store, not only files copied to the same path on every host.
- Many users share one cluster, and workers can join, leave, and fail without an operator stepping in.

The execution core (milestones D0–D8 of the distributed goal) is done, and TPC-H SF1000 on two hosts takes 0.61x Trino's cold time ([comparison](../design/distributed.md#comparison-with-trino-and-spark)). This plan covers what surrounds that core. It continues the numbering with D10–D16.

## Background

What a Trino operator expects, and what the code has at 8d0fc7bf3:

| Area | Today | Gap |
| --- | --- | --- |
| Entry point | `wvlet cluster worker` starts a worker. Only benchmarks and tests construct an `HttpCluster` | **No shipped command starts a coordinator**, so a user can't run a query on a cluster |
| Setup docs | One bullet in `for-ai-agents.md`, a table row in the bundled skill, and the bench guide | No setup, configuration, or troubleshooting page |
| Mode selection | Below 32 GiB of input, or without about 3.2x the local threads, a query stays local. The reason is a debug log line | A new user's queries would silently never reach the cluster |
| Monitoring | `ClusterStats` totals; task times only for the last finished query, when `taskTimings` is on. `getClusterInfo` describes the server process alone | No live worker, stage, or task state; no metrics endpoint |
| Data sources | `ParquetSource.descriptor` is empty for remote paths and for `ManagedTable`, `LogTable`, and `LogPart` | Queries on S3 files, warehouse tables, and L-Store tables run on one node |
| No workers | `readResult` waits with no deadline while no worker is live | The query hangs instead of failing |
| Membership | Slots, tasks, and buckets are fixed from `ClusterOptions.workers` when the coordinator starts | Adding or losing workers doesn't change the plan |
| Worker shutdown | Closing a worker is `kill()`: its attempts are lost | No drain, so every rolling restart retries queries |
| Failure detection | A worker is lost after 10 s without a heartbeat. Two tests counted 3 lost workers instead of 1 under CPU load | Slow but healthy workers may be declared lost, which reruns queries |
| Concurrency | The coordinator accepts several runs, but leases the first run's tasks first. The design page's v1 scope is one query at a time | A long query starves short ones; no per-query or per-cluster memory limit |
| Results | `execute` returns the whole result as `IndexedSeq[Batch]` | A large result must fit in the coordinator's heap |
| Writes | `save to` and CTAS write on the coordinator | Large ETL is limited by one writer |
| Security | One shared token over plain HTTP | No TLS between nodes; pages and fragments are readable on the network |
| Packaging | ssh launcher or a manual process | No container image, service unit, or Kubernetes example |

Work already filed under the goal, still open:

- D9: TPC-DS SF1000, and any run on cloud workers against S3. The S3 run is blocked by the data source gap.
- Even bucket assignment (high): 4 of 20 consumer tasks read 1.33x the input of the others. An unmerged branch exists.
- Worker-loss tests count healthy workers as lost (medium).
- Verified broadcast slows q12 and q20 at SF10 (low).
- Job queues J2–J5 ([plan](2026-12-14-job-queues.md)). J5, a coordinator hosted in the server, is the entry point missing here.

## Design

- **The server hosts the coordinator.** `wvlet server` already has queries, sessions, sign-in, admission, job history, and a UI. A separate coordinator would need all of them again. J5 is split: hosting moves here as D10, and routing by queue stays in the job queue plan.
  - `wvlet server --cluster-port <port>` opens the worker port. It is separate from the client port, so a firewall can keep it internal. The token comes from `WVLET_CLUSTER_TOKEN`.
  - `wvlet cluster worker` joins it, unchanged. The CLI reaches the cluster through the existing remote-server path; it doesn't host a coordinator itself.
  - All sessions share one coordinator. It attaches to `WvletEngineSession.queryEngine` as a `PlanAccelerator`, the hook the GPU plugin uses. The hook holds one accelerator today, so GPU and cluster are exclusive in a session at first.
- **The mode is visible and can be forced.** A server and session setting takes `auto`, `local`, or `cluster`. Query details give the mode and the reason, including the construct or source that kept the query on one node.
- **Monitoring has one source.** The coordinator publishes an immutable snapshot of workers, runs, stages, and tasks. The API, UI, metrics endpoint, and job history all read it. Heartbeats carry worker load, and snapshots are built off the lease path, so monitoring can't slow leasing.
- **Remote sources carry a pinned version, never credentials.** A descriptor names the object, its ETag or snapshot, and a credential name that the worker resolves from its own configuration.
- **Protocol changes go to the Lean model first.** Drain, changing membership, and distributed write commits affect leases and commits, so they follow the formal verification gate.
- Changes to plans stay behind `Optimization` toggles, as in the rest of the engine.

### Milestones

- **D10. A cluster people can start.**
  - Size tasks and buckets from the live workers when each query starts.
  - Host the coordinator in `wvlet server`; add the mode setting and the reason in query details.
  - Fail a query with a clear error when no worker is live within a timeout; in `auto`, run it locally.
  - Check at registration that coordinator and worker are the same build, and name both versions in the error. Today only the wire format version is compared.
  - Cover cancellation from the server to the workers with a test. A cancel interrupts the query's thread, but `ClusterOp` doesn't pass a `ClusterCancel`.
  - Write `website/docs/engines/wvlet-engine-cluster.md`: requirements, a cluster on one machine, a cluster on several hosts, options, what runs distributed, and troubleshooting. Update `cli-reference.md`, `for-ai-agents.md`, and the skill.
  - *Done when* a test follows the page's commands with a server and two worker processes, and the query details show that the query ran on the cluster.
- **D11. Monitoring.**
  - API: list workers (state, slots, memory, spool bytes, last heartbeat, version), and a query's stages and tasks (state, attempts, rows, bytes, spill, skew, retries).
  - UI: a Cluster view, and a live stage graph in query details with slow and retried tasks marked.
  - `GET /metrics` in the OpenMetrics format on the server and the workers, plus health and readiness endpoints.
  - Keep finished queries' stage summaries in the job store, so a slow query can be examined after a restart. This bumps `JobStore.FormatVersion`.
  - *Done when* the UI alone is enough to find an injected slow worker, a skewed stage, and a query waiting for slots.
- **D12. Tables and object stores.**
  - L-Store tables first: a descriptor for a table version, with its files, delete sets, and statistics, on a shared folder and then on an object store. Reading its files from an object store brings the versioned remote file descriptor that the next two use.
  - Then remote Parquet files and folders, and Iceberg snapshots with delete files.
  - *Done when* TPC-H gives the same rows from L-Store, S3 Parquet, and Iceberg on several worker processes, and a file replaced during a query fails the query instead of mixing versions.
- **D13. Workers that come and go.**
  - Drain: a worker told to stop takes no new leases, finishes its tasks, serves its pages until they are read, and leaves. SIGTERM drains up to a deadline.
  - Fix the false worker losses. Leave a worker that keeps failing tasks out of leasing, and show why.
  - *Done when* a rolling restart of every worker under load fails and retries no query.
- **D14. Many queries at once.**
  - Lease fairly across runs by weight, and limit running cluster queries.
  - Per-query and per-cluster memory limits from the workers' reports, with a low-memory killer across the cluster.
  - Stream results through the server's existing spill-backed result buffers.
  - Connect to queue targets once J2 lands.
  - *Done when* short queries keep a bounded p95 beside a TPC-H SF100 stream, and a result larger than the coordinator's heap is returned.
- **D15. Security and packaging.**
  - TLS on the cluster ports, and token rotation without stopping the cluster.
  - A container image, a systemd unit, and a Kubernetes example with drain wired to `preStop`.
- **D16. Distributed writes.**
  - `save to`, CTAS, and appends write files in tasks and commit once on the coordinator, to Parquet folders, Iceberg, and L-Store.

The two open performance items and TPC-DS SF1000 run beside these and block none of them. The S3 benchmark follows D12.

### Order

D10 comes first, since the others need a cluster that users can start. D11 and D12 then run in parallel: D11 touches the coordinator's snapshot, API, and UI, and D12 the source catalog and codec. D13 follows D11, whose worker state it uses, and D14 follows D13. D15 needs D10, plus D13 for `preStop`. D16 needs D12.

After D10–D12 the feature can be announced as a preview. After D13–D15 it can be recommended for shared use.

### Out of scope

- High availability of the coordinator. A restart loses running `none` queries, as in Trino. `durable` queries can already resume through `ClusterCoordinator.resume`, but the server would have to call it.
- Autoscaling policy. D13 makes it possible; the metrics and drain are what an external autoscaler needs.
- Locality-aware scan placement.

## Alternatives

- **A standalone `wvlet cluster coordinator` command.** It is quicker to add, but it has no sign-in, admission, history, or UI, and its clients would need another protocol.
- **Monitoring first.** Nobody can run a cluster to monitor until D10, so the snapshot's shape would be a guess.
- **Kubernetes first.** Without drain, each rollout would rerun queries. The container image alone can move earlier if someone needs it.

## Decisions

- The coordinator lives in `wvlet server` (2026-12-21, maintainer).
- L-Store tables are the first data source of D12 (2026-12-21, maintainer).
- `auto` stays the default mode once a cluster is attached, with the reason shown.

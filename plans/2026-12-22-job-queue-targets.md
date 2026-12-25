# Job queues J5: choose where a queue's jobs run, and see queues and job history in the web UI

## Goals

- An admin of a server with a cluster can send batch queues to the cluster and keep interactive queues on the server, instead of relying on each session's `use device`.
- A job that needs the cluster waits in its queue, with a reason, while the cluster can't take it. Today a query sent to the cluster (`use device cluster`) starts, holds its slot, and fails after 60 s without a worker.
- People can see in the web UI why a job waits and what ran before. Today only the CLI and the API show queues and the durable job history.

## Background

- The plan of 2026-12-14 is out of date: the server hosts a coordinator (`--cluster-port`), the UI has a Cluster view, and J4 added engine capacity (`engines`, `maxCpuLoad`).
- The place a query runs is chosen for each plan, by input size, after its job has started (`ModeSelector`). One job can hold several queries, some on the server and some on the cluster. So admission can't know where an `auto` job will run.
- `ModeSelector` keeps `auto` queries on the server when no worker is live, because small queries and most catalog statements run there anyway.
- Busy cluster slots are normal. One large query fills all of them and queues more tasks than there are slots, and the coordinator shares the slots between queries so that short ones still finish quickly. Holding jobs whenever no slot is free would run cluster queries one after another.
- A query is compiled against its connector's catalog and dialect. The same text on Trino and on the Wvlet engine can name different tables, or not compile.
- The user rejected earlier server pages for looking like Trino's coordinator UI.

## Design

Lane: Standard. It adds a setting, new admission rules, and new screens.

### User flow

- An admin starts the server with `--cluster-port` and adds `"target": "cluster"` to a queue in `queues.jsonc`. A target the server can't serve (no `--cluster-port`, an unknown name) stops the start with a message that names the queue.
- Users change nothing. The selectors choose the queue as before, and the queue's target applies.
- While the cluster can't take a job, `wvlet job show`, `wvlet queue list`, and the UI say why: `the cluster has no live worker`, or `the cluster's workers are short of memory`.
- The query details keep saying where each query ran and why, now also when the queue decided it.
- To go back, the admin removes the setting and restarts the server. Without `target`, and without a queues file, nothing changes.

### Routing

- `target` is one of `auto`, `local`, and `cluster`, the words of `use device` and `--cluster-mode`. It is optional, and a queue without it takes the one of the queue above.
  - `local`: queries run in the server's process.
  - `cluster`: queries are offered to the cluster. What a worker can't run (catalog statements, some writes and sources) runs on the server, as with `use device cluster`. So `cluster` moves load; it doesn't guarantee that the server stays idle.
  - `auto`, or no target: as today, by `use device`, then `--cluster-mode`, then input size.
- This replaces the old plan's list in order of preference. With two places, the size estimate picks better than a fixed order. What is lost is "prefer the cluster, but use the server while no worker is live".
- Only the in-process Wvlet engine can use the cluster. DuckDB and remote connectors ignore `target` and never wait for the cluster.
- The queue's `local` or `cluster` wins over the session's `use device`, which wins over `--cluster-mode`. `cluster` also wins over `use device gpu`, as `use device cluster` does, and `local` leaves the choice of GPU or CPU to the session.
- A session that asks for the other place gets the queue's, and the query details say so. Failing the query instead would break sessions that a rule sends to another queue.
- A flow run's stages follow the target of the run's queue. A run that waited over a restart takes the target its queue has then.
  - Flow runs never used the cluster before this. Only the target `cluster` sends their stages there; `auto` and no target keep them on the server.
  - Workers write a stage's table only in L-Store or Iceberg, so stages of a profile with in-memory tables stay on the server.
- **Remote engines are not targets.** A queue never moves a query to another connector, because its tables and dialect belong to the connector it was written for. `engines` keeps limiting how many queries a remote engine gets, and a query for Trino ignores `target`.
- **One cluster per server.** Queues with `maxRunning`, fair slots, and memory limits already share it. A second one needs a port, a token, and a Cluster view of its own; two servers give the same separation today. The name `cluster:<name>` stays free for later.
- Access control doesn't change: grants are checked before a plan reaches the cluster, and a target gives no access to data.

### Cluster capacity

- Jobs of `cluster` queues wait for the server's memory, since results and what a worker can't run use it, but not for `maxCpuLoad`. They also wait for the cluster:
  - With no live worker, none of them starts.
  - While a worker is short of memory (the coordinator's own signal, over 70% of its heap), they wait, but one always runs.
- All other in-process jobs wait for the server only, as today.
- Free slots don't hold jobs, for the reason in Background. The UI shows them.
- To limit how many jobs use the cluster at once, set `maxRunning` on the queue, or on one queue above all cluster queues. No new setting is needed.
- The rules go into the Lean model first: each engine gets its own load signal, and an engine can be closed.

### Web UI

- One new view, **Queues** ("Why is my job waiting?"), holds the queues now and the job history. It shows the queues now as gates, and the history as a timeline (A and B of three directions compared):
  - **A. Gates**: jobs line up at a gate and move into free docks; a closed gate says what it waits for.
  - **B. Timeline**: every queue is a band over time; dashes wait, bars run. Scrolling left is the history.
  - **C. Briefing**: sentences about what holds work back, then recurring work as dots by run time.
- A answers "why does it wait" at a glance; B shows when a queue was full. C would need a new server call that summarizes days of history.
- Opening a job shows its text, times, waiting reason, error, and cluster stages, with Cancel and Retry. A server admin can change a queue's limits there (`QueueApi.setLimits`).
- It reads the existing `JobApi` and `QueueApi`. The only new API field is a queue's `target`. The history loads page by page, so B starts with up to a day; longer ranges need a summary call and are left out.
- Nobody sees more than today. Docks that run other people's jobs show as taken, without a name.

### Not changed

- Stored formats: `JobStore.FormatVersion` stays 3. The existing `target` field of a job holds `cluster` for jobs of such queues, instead of always `local`. Existing stores lose nothing.
- No floor or ratchet is lowered, and no release is part of this.

### Pull requests

1. `target` in the queues file, applied to queries and flow stages, with docs.
2. Cluster capacity: the Lean model, waiting without a worker or while workers are short of memory, the reasons, with docs.
3. The Queues view: queues now, job details, and actions.
4. The job history.

Tests cover the queue rules, the conformance traces of the model, a server with real worker processes, and what a user of another org can see.

## Alternatives and Why Not?

- **Start an `auto` job when either the server or the cluster has room.** Small queries and those a worker can't run would then start on a server that is out of memory.
- **Count jobs against a cluster limit.** Where an `auto` job runs isn't known when it starts, so a few small queries would use up the limit without touching the cluster.
- **Hold jobs by the number of waiting tasks per slot.** A single query with several stages can pass any useful limit by itself.
- **Let a queue switch the connector.** The same query could read other tables or fail to compile, depending on which queue it lands in.

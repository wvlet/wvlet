# Jobs

A job is the unit of work the server runs on someone's behalf. [`JobStore`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobStore.scala) keeps the durable record of every job; the plan and its later phases (queues, flow runs, resource-aware admission, remote targets) are in [plans/2026-12-14-job-queues.md](../plans/2026-12-14-job-queues.md). The API types are in [`JobApi`](../wvlet-api/src/main/scala/wvlet/lang/api/v1/job/JobApi.scala).

## Model

- Kinds: `query` (RPC `submitQuery`), `statement` (`POST /v1/statement`), `flow_run`. Today only queries and statements become jobs; their job id is the query id. Flow runs stay in `FlowRunStore` and outside `--max-running-queries` until they become jobs.
- States: `QUEUED → RUNNING → FINISHED | FAILED | CANCELED`, a queued job may end without running, and `LOST` is for a running job whose runner stopped without a result. A finished job never changes again.
- Every state change is a fenced transaction (`JobWrite`): it applies only to the job's current `attemptId` and only along those edges, so a late, repeated, or stale report is a no-op (the `TaskQueue` rule). Don't add a write that changes a job without checking both.
- A job records `queue`, `target` (`local`: this server's process), and a `JobSpec` that is self-contained: the statement, profile, session, project, revision, flow, and run-as principal. A future target runs a whole job outside the server (a container per job on AWS Lambda, ECS, or Kubernetes) from the spec alone, leasing and heartbeating its attempt through `JobApi` as activity workers do through `TaskApi`. Keep in-memory server state (session `use`, result slugs) out of the spec's contract.

## Admission

- [`JobQueues`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobQueues.scala) picks the next waiting job over a tree of queues. Jobs wait in leaves and count against `maxRunning` and `maxQueued` of every queue up to the root. From the root down it serves the queue with a job to start by `priority`, then the smallest `running / weight`, then the longest wait; within a leaf the oldest job whose session is idle goes first. A queue without a job that can start never holds a slot.
- With one slot to share, `running / weight` always ties, so siblings are served by waiting time: weights matter from two slots up.
- It only decides. [`JobAdmission`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobAdmission.scala) calls it under one lock and starts each job with the action its submitter gave, so kinds of jobs that run on different threads share the slots. `QueryService` holds the same lock for its own state. The root is limited by `--max-running-queries` and `--max-queued-queries`. Without a queues file every query is in `default`, which gives the order of one queue (`pick_single`).
- Limits may change while jobs wait and run (`JobQueues.reloadLimits`): a queue over a lowered limit keeps its jobs and only drains.
- A flow with a `concurrency:` limit gets a queue of its own (`flow:<name>`) below the queue its runs go to, limited to that number. The queue's other jobs share one unnamed leaf beside it, so jobs still wait in leaves only.
- The rules, "no job starts twice", and the fencing of `JobStore` are modeled in Lean (`formal/WvletFormal/JobQueue`): change the model first ([formal verification](formal-verification.md)). Gate: `./sbt "server/testOnly *JobQueueConformanceTest *JobAdmissionTest"`.

## Queue rules

- [`QueueConfig`](../wvlet-server/src/main/scala/wvlet/lang/server/job/QueueConfig.scala) reads `queues.jsonc` (`--queues`, else beside `--access-policy`) at start. A mistake stops the server, unknown keys included: a dropped limit or condition would make a queue wider than its author meant.
- Selectors choose the queue at submission, first match first, else `default`. They name leaves only, because `JobQueues` refuses a job for a queue with queues below it. A new condition goes in `QueueSelector`, `selectorKeys`, and the user docs.
- `clientTag` and `source` are whatever the client sent. A requested `queue` is granted only when a selector resolves to it for that job, so naming a queue never widens access.
- `${user}` and `${org}` queues are created on demand. Names are escaped (`QueueConfig.nameOf`), so a `/` in a user name can't reach another queue; org names are lowercased, as `Principal` compares them. A literal queue beside a placeholder only overrides that user's or org's limits: it has no queues and no selector names it, and no placeholder is at the top level beside `default`. Otherwise a user named like a queue would get its slots, or make it a queue with queues below it.
- `QueueApi` shows a non-admin the queues their jobs may go to and the ones above. Another user's or org's on-demand queue answers NOT_FOUND.
- Gate: `./sbt "server/testOnly *QueueConfigTest *JobQueuesTest *QueryManagerTest"`.

## Cluster stages

- COMPLETED carries what the query ran on the cluster (`QueryEvent.clusterQueries`, at most `QueryEvent.MaxNotableTasks` tasks per stage), and `JobWrite.Finish` stores one row per stage in the same transaction, so a rejected finish stores none. What hadn't finished is `STOPPED`: a cancelled query completes before its tasks stop. A job a crash interrupted has no stages.
- `JobApi.getJobStages` reads them back with `getJob`'s visibility. Stages stay out of `JobInfo`, which `listJobs` returns by the page.

## Recording

- [`JobRecorder`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobRecorder.scala) is a `QueryEventListener`: CREATED creates the job with a new attempt, STARTED and COMPLETED move it. Query state stays in `QueryService`; the job store doesn't gate anything.
- Writes go through one writer thread, several events per transaction, so a query never waits for the store's sync. Events are enqueued with `offer`: `onEvent` runs on query workers whose interrupt flag a cancel may have set, and a blocking `put` would throw there and lose the worker. A server crash may drop the newest unsynced changes; the restart rule below covers them.
- On start, `failInterrupted` ends every unfinished query and statement as `FAILED` with `SERVER_RESTARTED`: they depend on in-memory sessions and result slugs, so they are never re-run.

## Storage

- `--jobs-dir` (default `<work>/.wvlet/jobs`, durable server state like `--projects-dir`, never under the disposable `target/`): `store/` (the OLTP store), `wvlet_server/` (its L-Store mirror), `format.json`, and `LOCK`. One process opens a folder; `WvletServer.testDesign` gives each test server its own.
- OLTP keys: `j/<id>` the job row (JSON of `JobInfo`), `e/<id>/<seq>` its events, `s/<id>/<part><stage>` its cluster stages (both 8-byte numbers), `c/<descending created millis><id>` the newest-first list index, `a/<id>` the unfinished jobs. A job id may not contain `/`.
- `format.json` records `JobStore.FormatVersion`. A change to the keys, the row encoding, or the mirrored schemas bumps it. A store of another version, or one that fails to open, moves with its mirror to `unreadable-<time>/` and an empty store starts: the mirror can't follow a new store (`oltp_mirror` rejects a cut at or below its version), so they move together. Losing queued flow runs this way is accepted before 1.0.
- The mirror (`MirrorSubscriber`, source `wvlet_server.jobs`) cuts every 5 s and at close into tables `jobs` (current row per job), `job_events` (one row per change, keyed `<id>/<seq>`), and `job_stages` (one row per cluster stage, keyed `<id>/<part>/<stage>`). Its database is named `wvlet_server` because `system.*` is reserved by the engine. A mirror that fails to open only warns; the store still records.
- Retention: a sweep (at start, then hourly) deletes finished jobs created before `--job-retention` (default 90 days) with their events and stages; the mirror carries the deletes. Unfinished jobs are kept.

## Access

- `JobApi.getJob`, `getJobStages`, and `listJobs` use the `listQueries` rule (`QueryService.canSee`): own jobs, the org's for an org admin, all for a server admin. Hidden jobs answer NOT_FOUND like missing ones.
- The mirror database holds every user's jobs and grants have no row filters, so only server admins should read it (`import database '<jobs-dir>/wvlet_server' as wvlet_server`).

## Actions

- `cancelJob` and `retryJob` act on jobs the caller can see. A cancel goes to `QueryService`, whose state is ahead of the store's. A retry is a new job owned by the caller, checked against the caller's grants and queue rules, so it never lends the owner's access. `JobRetryRequest.requestId` deduplicates a request that an HTTP client resends.
- `JobSpec.language` is set only when the row holds exactly what ran: the whole text, run as native statements run (`QuerySelection.All`, `isDebugRun`), without redacted credentials. `retryJob` needs it. An RPC query may have run a selected part of its text or a debug run, which the row doesn't tell, so it can't be retried.

## Tests

- [`JobStoreTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobStoreTest.scala) covers fencing, paging, visibility, restart, retention, the mirror, moving aside, and the lock; [`JobRecorderTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobRecorderTest.scala) the path from `QueryService`, and [`JobActionsTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobActionsTest.scala) the RPC actions as several users: `./sbt "server/testOnly *JobStoreTest *JobRecorderTest *JobActionsTest"`.

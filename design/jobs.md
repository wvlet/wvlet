# Jobs

A job is the unit of work the server runs on someone's behalf. [`JobStore`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobStore.scala) keeps the durable record of every job; the plan and its later phases (resource-aware admission, remote targets) are in [plans/2026-12-14-job-queues.md](../plans/2026-12-14-job-queues.md). The API types are in [`JobApi`](../wvlet-api/src/main/scala/wvlet/lang/api/v1/job/JobApi.scala).

## Model

- Kinds: `query` (RPC `submitQuery`), `statement` (`POST /v1/statement`), `flow_run`, and `task` ([commands on machines](#tasks-on-machines)). The job id of a query or statement is the query id, that of a run's first job the run id. Resuming a run is a new job of the same run (`JobSpec.flowRunId`).
- States: `QUEUED → RUNNING → FINISHED | FAILED | CANCELED`, a queued job may end without running, and `LOST` is for a running job whose runner stopped without a result. A finished job never changes again.
- Every state change is a fenced transaction (`JobWrite`): it applies only to the job's current `attemptId` and only along those edges, so a late, repeated, or stale report is a no-op (the `TaskQueue` rule). Don't add a write that changes a job without checking both.
- A job records `queue`, `target` (`cluster`: its queue sends it to the server's cluster; `local`: any other job of this server; a task: its machine), and a `JobSpec` that is self-contained: the statement, profile, session, project, revision, flow, and run-as principal. A future target runs a whole job outside the server (a container per job on AWS Lambda, ECS, or Kubernetes) from the spec alone, leasing and heartbeating its attempt as the runners of tasks do through `MachineApi`. Keep in-memory server state (session `use`, result slugs) out of the spec's contract.

## Admission

- [`JobQueues`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobQueues.scala) picks the next waiting job over a tree of queues. Jobs wait in leaves and count against `maxRunning` and `maxQueued` of every queue up to the root. From the root down it serves the queue with a job to start by `priority`, then the smallest `running / weight`, then the longest wait; within a leaf the oldest job whose session is idle goes first. A queue without a job that can start never holds a slot.
- With one slot to share, `running / weight` always ties, so siblings are served by waiting time: weights matter from two slots up.
- It only decides. [`JobAdmission`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobAdmission.scala) calls it under one lock and starts each job with the action its submitter gave, so kinds of jobs that run on different threads share the slots. `QueryService` holds the same lock for its own state. The root is limited by `--max-running-queries` and `--max-queued-queries`. Without a queues file every query is in `default`, which gives the order of one queue (`pick_single`).
- Limits may change while jobs wait and run (`JobQueues.reloadLimits`): a queue over a lowered limit keeps its jobs and only drains.
- `QueueApi.setLimits` (server admins) changes limits at run time. [`QueueLimitStore`](../wvlet-server/src/main/scala/wvlet/lang/server/job/QueueLimitStore.scala) stores each change with the configured settings it replaced and drops it at start once those differ, so an edited queues file or server option wins. A change of a `${org}` or `${user}` queue applies to the queues created from it. The query worker pool is unbounded because admission bounds it. Flow runs that waited at a restart wait again even over a lowered `maxQueued` (`JobAdmission.acceptingAll`).
- `JobInfo.waitingReason` and `QueueInfo.waitingReason` come from `JobQueues.waitOf`, computed when read and never stored: the first queue at its limit from the job's leaf up, then its session and its engine. A running flow run shows the reason of its longest-waiting stage, since a stage may wait without limit and the wait counts toward no timeout. `QueueApi` leaves out a reason that names a queue the caller can't see.
- A job starts only when its engine has room (`EngineCapacity`): [`JobEngine`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobEngine.scala) is the server's process, held back by its memory pool and `maxCpuLoad`; the server's cluster, for the Wvlet engine jobs of queues with the target `cluster`; or a remote connector with an optional limit (`engines` in the queues file). The queue tree and the stage tree share the engines (`othersOn`), and stages are served first, because a run keeps its slot until they end. A flow run itself is a `Coordinator`: counting it on the engine its stages wait for would deadlock.
- Jobs of the cluster wait for a live worker, for the server's memory (it plans them and collects their results), and while a worker is short of memory (`ServerCluster.shortage`), but not for `maxCpuLoad`. Busy task slots hold nothing back, because the cluster shares them between queries; `maxRunning` limits a queue's jobs there.
- What only running jobs release (memory, CPUs) never holds back the first job that needs it. A missing worker holds back every job of the cluster, rather than letting it fail after `noWorkerMillis`. No event tells that a shortage ended, so `QueryService` polls every second.
- Without a queues file every query counts as local and nothing is polled, as before there were engines.
- A flow with a `concurrency:` limit gets a queue of its own (`flow:<name>`) below the queue its runs go to, limited to that number. The queue's other jobs share one unnamed leaf beside it, so jobs still wait in leaves only.
- The rules, "no job starts twice", and the fencing of `JobStore` are modeled in Lean (`formal/WvletFormal/JobQueue`): change the model first ([formal verification](formal-verification.md)). Gate: `./sbt "server/testOnly *JobQueueConformanceTest *JobAdmissionTest"`.

## Tasks on machines

A task is a shell command (`JobSpec.task`) that runs on a machine outside the server, under a runner there. It is off without `--machines <file>` ([`MachineConfig`](../wvlet-server/src/main/scala/wvlet/lang/server/job/MachineConfig.scala), read as strictly as the queues file).

- [`TaskPlacement`](../wvlet-server/src/main/scala/wvlet/lang/server/job/TaskPlacement.scala) decides, and is modeled in `formal/WvletFormal/JobQueue/Placement.lean`: change the model first. One line, oldest first. A task starts on the least busy of its machines with room for its CPUs and memory, or with nothing on it when it is `exclusive`. A task that can't start holds one machine, the least busy it could use, and no younger task starts there, so the machine drains until it fits. Machines without a runner that answers count as absent.
- Tasks use neither the queue tree nor its slots, so queue selectors refuse the kind. They show the queue `machines`.
- [`MachineTasks`](../wvlet-server/src/main/scala/wvlet/lang/server/job/MachineTasks.scala) holds one lock over the placement, the leases, and its store writes. A runner calls [`MachineApi`](../wvlet-api/src/main/scala/wvlet/lang/api/v1/job/MachineApi.scala): `leaseTask` (long poll), then it takes the machine's lock, then `startTask`. It runs the command only if that is accepted, sends `heartbeat`s, and reports `finishTask`. A task is QUEUED until its start is accepted.
- A runner that is silent for a lease (60 s) loses its tasks. One that hadn't started waits again in its old place under a new attempt; one that had is LOST (`RUNNER_LOST`) and is never run again by itself. The heartbeat's answer tells a runner that comes back to stop it (`unknown`).
- After a server restart, waiting tasks wait again under a new attempt, so a runner that leased one can't start it, and running ones have one lease for their runner to report.
- Cancelling a running task records `cancelRequestedAt` (`JobWrite.RequestCancel`) and leaves it RUNNING until its runner reports that it stopped it.
- The job id is the request's ULID, so sending a request again starts nothing new, also after a restart. At most 1,000 tasks wait. A task larger than all of its machines is refused at submission.
- Security. Running commands is worth more than running queries, so keep each of these:
  - `run_task` and `serve` apply to the object kind `machine` only, so no grant on an org or a catalog implies them, `ownership` included ([access control](access-control.md)).
  - Submit, cancel, and retry check the caller's `run_task`. The owner's is checked again, with the groups stored at submission, when the task is given to a runner and when it starts. A runner needs `serve`, and its reports apply only to tasks of its machine.
  - The server refuses to start with `--machines` and without authentication, on loopback too: there every caller is an admin, and a web page open on the host can post to the port.
  - The command is stored and shown to whoever can see the job, so one in which [`CommandSecrets`](../wvlet-server/src/main/scala/wvlet/lang/server/job/CommandSecrets.scala) finds a secret is refused, not redacted: a redacted command couldn't run after a restart. The match is best effort. The error never quotes the command. The environment is neither sent nor stored.
- Gate: `./sbt "server/testOnly *MachineTasksTest *WvletServerMachine* *JobQueueConformanceTest"`.

## Flow runs

- [`FlowJobs`](../wvlet-server/src/main/scala/wvlet/lang/server/job/FlowJobs.scala) submits every run the server starts, resumes, or fires. `FlowRunStore` keeps the run's stages and results; the job says who waits where, and ends as the run's record does. Runs of other processes and of `run flow` statements are not jobs.
- Only with a queues file (`QueueConfig.isConfigured`) do runs wait and take slots. Without one they start at once and count against nothing, and a run over `concurrency:` is skipped, as with the local CLI.
- `concurrency:` has two gates with a queues file: the flow's own queue, and `claimRunSlot` in the run store, where the executor waits (`waitForRunSlot`) for runs of other processes.
- Unlike queries, a run is written to the store before its submission returns, and as started before it starts: a queued run survives a restart (`JobWrite.Requeue` gives it a new attempt), so a run must never look queued once it ran. A run that ended without a run record (the server stopped while it waited in `claimRunSlot`) is shown from its job, so it can still be resumed. Close `FlowJobs` before the thread pool, or waiting runs start during the shutdown.
- Each stage query, and each poll of a `wait until` sensor, takes a slot of the run's queue (`StageSlots`, `JobAdmission.acquireStage`), so a wide flow can't run more queries than its queue allows. Stages have a queue tree of their own with the same limits: a run keeps its slot until its stages end, so sharing one tree would deadlock a queue full of runs. Sleeps, retries' delays, and activities hold no slot. The wait counts neither toward `timeout:` nor as a missed heartbeat.
- One run never executes twice at once: `FlowJobs.runs` holds a run id until its job ended, and until then `FlowApi` shows the run as running even if its record is final.
- A run that has to wait drops what it compiled at submission and compiles again when it starts, a project's run from its recorded revision.
- A run belongs to its caller, a scheduled one to the project's run-as principal. A schedule that finds its queue full saves a `skipped` run.
- Gate: `./sbt "server/testOnly *ProjectFlowRunsTest *FlowApiImplTest *WvletServerFlowAccessTest"`.

## Queue rules

- [`QueueConfig`](../wvlet-server/src/main/scala/wvlet/lang/server/job/QueueConfig.scala) reads `queues.jsonc` (`--queues`, else beside `--access-policy`) at start. A mistake stops the server, unknown keys included: a dropped limit or condition would make a queue wider than its author meant.
- Selectors choose the queue at submission, first match first, else `default`. They name leaves only, because `JobQueues` refuses a job for a queue with queues below it. A new condition goes in `QueueSelector`, `selectorKeys`, and the user docs.
- `clientTag` and `source` are whatever the client sent. A requested `queue` is granted only when a selector resolves to it for that job, so naming a queue never widens access.
- `${user}` and `${org}` queues are created on demand. Names are escaped (`QueueConfig.nameOf`), so a `/` in a user name can't reach another queue; org names are lowercased, as `Principal` compares them. A literal queue beside a placeholder only overrides that user's or org's limits: it has no queues and no selector names it, and no placeholder is at the top level beside `default`. Otherwise a user named like a queue would get its slots, or make it a queue with queues below it.
- A queue's `target` (`QueueConfig.placementOf`: its own, else that of the nearest queue above) says where its jobs run their queries on the in-process Wvlet engine. `local` and `cluster` win over the session's `use device` and `--cluster-mode`; `auto`, like no target, leaves the choice to them. It reaches the planner as `Context.requiredPlacement`, never through `GlobalContext`, which outlives the job.
  - Stages of a flow run are offered to the cluster only when the run's queue has the target `cluster` (`FlowRunOptions.cluster`, which sets the required placement; `WvletEngineSession.createTableAs`, which writes the stages' tables, uses the cluster for that placement only).
  - A target isn't an isolation boundary: what workers can't run runs on the server, and DuckDB and remote engines ignore it. It isn't a connector either: a queue never moves a query to another one, whose tables and dialect differ.
  - A server without a cluster refuses to start with a queue whose target is `cluster` (`ServerCluster.checked`). Gate: `./sbt "server/testOnly *WvletServerClusterTest *QueueConfigTest"`.
- `QueueApi` shows a non-admin the queues their jobs may go to and the ones above. Another user's or org's on-demand queue answers NOT_FOUND.
- Gate: `./sbt "server/testOnly *QueueConfigTest *JobQueuesTest *QueryManagerTest"`.

## Cluster stages

- COMPLETED carries what the query ran on the cluster (`QueryEvent.clusterQueries`, at most `QueryEvent.MaxNotableTasks` tasks per stage), and `JobWrite.Finish` stores one row per stage in the same transaction, so a rejected finish stores none. What hadn't finished is `STOPPED`: a cancelled query completes before its tasks stop. A job a crash interrupted has no stages.
- `JobApi.getJobStages` reads them back with `getJob`'s visibility. Stages stay out of `JobInfo`, which `listJobs` returns by the page.

## Recording

- [`JobRecorder`](../wvlet-server/src/main/scala/wvlet/lang/server/job/JobRecorder.scala) is a `QueryEventListener`: CREATED creates the job with a new attempt, STARTED and COMPLETED move it. Query state stays in `QueryService`; the job store doesn't gate anything.
- Writes go through one writer thread, several events per transaction, so a query never waits for the store's sync. Events are enqueued with `offer`: `onEvent` runs on query workers whose interrupt flag a cancel may have set, and a blocking `put` would throw there and lose the worker. A server crash may drop the newest unsynced changes; the restart rule below covers them.
- On start, `recover` ends every unfinished query and statement as `FAILED` with `SERVER_RESTARTED`: they depend on in-memory sessions and result slugs, so they are never re-run. A flow run that had started becomes `LOST`, to be resumed by a person; one that waited goes on waiting. Tasks are left to `MachineTasks`.

## Storage

- `--jobs-dir` (default `<work>/.wvlet/jobs`, durable server state like `--projects-dir`, never under the disposable `target/`): `store/` (the OLTP store), `wvlet_server/` (its L-Store mirror), `format.json`, and `LOCK`. One process opens a folder; `WvletServer.testDesign` gives each test server its own.
- OLTP keys: `j/<id>` the job row (JSON of `JobInfo`), `e/<id>/<seq>` its events, `s/<id>/<part><stage>` its cluster stages (both 8-byte numbers), `c/<descending created millis><id>` the newest-first list index, `a/<id>` the unfinished jobs (`listJobs` reads these instead of the history when it is asked only for unfinished ones, as the web UI does every second), `r/<run id>` the newest job of a flow run, `t/<id>` what a task asked for, `q/<queue>` the changed limits of a queue. A job id may not contain `/`.
- `format.json` records `JobStore.FormatVersion`. A change to the keys, the row encoding, or the mirrored schemas bumps it. Version 3 added queued flow runs that wait again after a restart; version 4 added tasks and the table `job_tasks`. Versions 2 and 3 are read in place (`ReadableVersions`, tested with stores that their last builds wrote). A new mirrored table is seeded by the next cut; the columns of an existing one can't change this way. A store of any other version, or one that fails to open, moves with its mirror to `unreadable-<time>/` and an empty store starts: the mirror can't follow a new store (`oltp_mirror` rejects a cut at or below its version), so they move together, and a mirror found without its store (a crash during the move) moves aside too. Losing queued flow runs this way is accepted before 1.0.
- The mirror (`MirrorSubscriber`, source `wvlet_server.jobs`) cuts every 5 s and at close into tables `jobs` (current row per job), `job_events` (one row per change, keyed `<id>/<seq>`), `job_stages` (one row per cluster stage, keyed `<id>/<part>/<stage>`), and `job_tasks` (one row per task). Its database is named `wvlet_server` because `system.*` is reserved by the engine. A mirror ahead of the store (`store/` was replaced by an older copy) moves aside alone, and the next cut seeds a new one. A mirror that fails to open only warns; the store still records.
- `--job-log <uri>` (`JobStoreConfig.log`, unset by default) puts the store's commit log on an object store ([`ObjectCommitLog`](oltp.md#log-on-an-object-store)): `<uri>/v1/format.json` names the content `wvlet-jobs/<FormatVersion>`, and each transaction is one object under `<uri>/v1/log/`. The keys and rows are the same as in a local store. The mirror is local, in `<jobs-dir>/object-log-v1/<log id>/wvlet_server`, and a new host rebuilds it from the log.
  - A local `store/` beside it is neither read nor changed, and nothing is migrated. A log of version 3 is relabeled in place once the server owns it (`ObjectCommitLog.open`, `upgrades`), so older builds refuse it from then on. Any other version or content stops the server: nothing on the object store is moved aside or deleted.
  - The newest server to open the log owns it. The one before gets `LOG_FENCED` at its next commit and records nothing more, so a run that waited there can't start (`Start` must commit first), but queries and runs already going on it continue, and its jobs are `FAILED` or `LOST` in the new server's store.
  - Admission stays in one server's memory. This is durable job records on an object store, not a queue that servers share.
  - The log has [checkpoints](oltp.md#log-on-an-object-store), and objects they cover are deleted after 3 days. Opening a log of 5,000 jobs with a commit per change (about 15,000 objects) takes at most about 1,000 reads instead of 15,000, plus one checkpoint of every live row. A mirror older than the checkpoint is seeded again from the store.
  - It holds every user's statements, so queries must not reach it: the server writes it outside `RemoteAccess`, whose policy still denies it to queries, and an overlap with `--allow-remote`, or `--duckdb-external-access`, stops the server (`WvletServerConfig.checkJobLog`).
  - Gate: `./sbt "server/testOnly *JobLogTest *ServerRemoteAccessTest"`.
- Retention: a sweep (at start, then hourly) deletes finished jobs created before `--job-retention` (default 90 days) with their events, stages, and tasks; the mirror carries the deletes. Unfinished jobs are kept.

## Access

- `JobApi.getJob`, `getJobStages`, and `listJobs` use the `listQueries` rule (`QueryService.canSee`): own jobs, the org's for an org admin, all for a server admin. Hidden jobs answer NOT_FOUND like missing ones.
- The mirror database holds every user's jobs and grants have no row filters, so only server admins should read it (`import database '<jobs-dir>/wvlet_server' as wvlet_server`).

## Actions

- `cancelJob` and `retryJob` act on jobs the caller can see. For a flow run they are `FlowApi.cancelRun` and `resumeRun`, with the permissions those check. A cancel goes to `QueryService`, whose state is ahead of the store's. A retry is a new job owned by the caller, checked against the caller's grants and queue rules, so it never lends the owner's access. `JobRetryRequest.requestId` deduplicates a request that an HTTP client resends.
- `JobSpec.language` is set only when the row holds the whole text that ran (`QuerySelection.All`), without redacted credentials, and `debugRun` tells how it ran. `retryJob` needs it: a query that ran a selected part of its text can't be retried.

## Tests

- [`JobStoreTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobStoreTest.scala) covers fencing, paging, visibility, restart, a crash before the last mirror cut, retention, the mirror, moving aside, and the lock; [`JobRecorderTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobRecorderTest.scala) the path from `QueryService`, and [`JobActionsTest`](../wvlet-server/src/test/scala/wvlet/lang/server/job/JobActionsTest.scala) the RPC actions as several users: `./sbt "server/testOnly *JobStoreTest *JobRecorderTest *JobActionsTest"`.

# Quint specs

[Quint](https://quint.sh) specs of protocols that run together, checked by the model checker TLC in every order of steps. They ask what the Lean models next door don't: can a query get stuck, although each step is right?

[Lean or Quint](../../design/formal-verification.md#lean-or-quint) says which claims belong to which. A pass here says nothing about more processes than the spec has, and nothing ties a spec to the Scala code but its author: read the spec again when the code it names changes.

## Run

```bash
formal/quint/check.sh            # every check: several minutes on a laptop, most of them for Faults
formal/quint/check.sh LostLease  # those whose name matches
SIZE=small formal/quint/check.sh # what CI runs in a pull request; it runs every check once a day
formal/quint/traces.sh           # replays random traces on the Lean models, about 15 s
```

It needs Node.js and Java 21 or later. The script pins the Quint version, installs it under `target/quint`, and keeps the logs there. Each check has an expected result, and some must find a violation: they are the broken variants, and the proof that the good ends can be reached at all.

`traces.sh` needs elan too. It fails when Lean refuses a step that a spec takes, when the two states differ after a step, when the traces miss a kind of step, and when Lean accepts the traces of a broken variant. It can't tell that a spec takes too few steps: only the checks that must find a violation can.

## `ClusterLifecycle.qnt`

One durable query of two tasks (the second reads the first) on two workers with one slot each, while the server stops by SIGTERM or SIGKILL, starts again, and resumes the query. The steps follow `ClusterCoordinator`, `ClusterWorker`, and `QueryJournal`: registration, heartbeats whose answers arrive late, leases, commits by marker, reports, and the notice that a query ended.

- `queryEnds`: under weak fairness, the query finishes or fails. Weak fairness means that a step that stays possible is taken at some point. A stop, a death, or a loss never has to happen.
- `safe`: no two workers run the same attempt, whatever the order of steps. Its other parts repeat what the guards of the steps say (the server uses the attempt that the marker names, delivers once, and fails only without workers), so they catch a mistake in the spec, not in the code: the commit protocol is Lean's, in `Exchange/`.

| Module | What may happen | `queryEnds` |
| --- | --- | --- |
| `Restart` | the server stops once | holds |
| `RestartWithout3950` | the same, but a worker never forgets which queries ended | violated: the hang of #3950 |
| `Faults` | the server stops once, a worker dies, and a live one is declared lost | holds |
| `NoWorkers` | the server stops once, and both workers die | holds: the query fails |
| `LostLeases` | the server stops once, and the answers to two lease calls get lost | holds |
| `LostLeaseForgotten` | the answer to one lease call gets lost, and the worker doesn't repeat the call | violated |
| `WaitsForGoneWorker` | a worker dies, and the server waits for its task although the tasks that read it are done | violated |

`traces.sh` replays the starts, writes, commits, restarts, and ends of a query on `Exchange/Recovery.lean`, up to the end of the query. They differ in one place: Lean starts no attempt of a task that committed, while a server that didn't hear of the commit does. The replay puts such a start before the commit, where Lean must take it with the same result.

Left out:

- Time. A lease ends when its worker is dead, or once by mistake (`FalseLosses`), and a query fails for want of workers only when all are dead.
- Pages. The second task finishes once the first one's output is in the store, or written on a live worker; losing a page halfway isn't a step.
- Tasks that fail, the limit of attempts, and a query that starts over under a new id.
- Drains, re-planning, writes, sweeps, purges, several queries, and two servers at once (`Exchange/Recovery.lean` has those).

## `FlowRuns.qnt`

One flow run whose first stage saves the run's table and whose second one appends to a table that stays, with one retry each. The process that executes the run may die, or stand still for longer than its lease; the run is then started again, while attempts of the execution before may go on in other processes. The steps follow `FlowExecutor`, `FlowRunState`, and `FlowRunStore`.

- `safe`: each stage adds its rows once, a stage recorded as a success has added them, and a run recorded as skipped has added none.
- `runEnds`: under weak fairness, the run succeeds, fails, or is skipped. This assumes that somebody starts the run again after each death, as nothing does by itself (`runEndsAlone` is violated), and that every attempt ends.
- `successStays`: an execution that was replaced doesn't bring back a run that succeeded.

| Module | What may happen | Result |
| --- | --- | --- |
| `RunDies` | a process dies, an attempt times out, and one fails before or after its commit | all hold |
| `RunStalls` | a live process loses its lease, and the same | all hold |
| `RunFaults` | all of these | all hold (`successStays` isn't checked) |
| `RunFails` | attempts fail or time out until the run fails, and a person resumes it | `safe` and `successStays` hold |
| `NoRequests` | an attempt times out, and attempts have no request id | rows land twice |
| `ResumeMakesRequests` | a process dies, and a resumed run makes new ids, as before #3966 | rows land twice |
| `RestartMakesRequests` | the same for a run that starts again, as before #3967 | rows land twice |
| `RestartIsSkipped` | the same, and the run checks again whether it may run, as before #4088 | a skipped run has added rows |
| `StaleSaves` | a replaced execution goes on saving | a run that succeeded runs again |

`traces.sh` replays the starts, saves, and lease refreshes on `FlowRun/Ownership.lean`, and the commits on `LogCatalog/Requests.lean`.

Left out:

- Stages without a request id, which may run twice, as the docs say: activities, commands, and stages that write files or tables of other connectors. Builds have a spec of their own.
- The horizon below which a request id is forgotten (7 days by default).
- The file store, whose check and write are atomic only within one process. An execution that wakes up in another process just then can write over the record of its successor.
- Cancels, the cleanup of old runs, a start whose answer gets lost, and what a timed-out attempt does in its own process.

## `Build.qnt`

One `wvlet build` of two models, the second reading the first, which commit in one transaction at the end. Attempts time out, their retries start beside them, the build may be cancelled, and its commit refused. The steps follow `FlowExecutor` with `forBuild`, `FlowRunLauncher`, and `LogWarehouse.stagingOnly`. No Lean model has them, so no trace is replayed.

- `safe`: nothing commits outside the build's transaction, and the second model was built from the rows of the first that are published with it.
- `historyIsTrue`: a build recorded as a success has published its tables.

| Module | What is off | Result |
| --- | --- | --- |
| `BuildFaults` | nothing | both hold |
| `LateWriteCommits` | a write that finds the transaction ended fails (#3952) | a stopped attempt commits by itself |
| `LateSaveReplaces` | a stopped attempt may not save (#3954) | the published models don't agree |
| `RecordsBeforePublish` | the record waits for the commit (#4082) | a success that published nothing |

Left out: a process that dies, a commit whose outcome isn't known (the build is recorded as failed, but may be published), builds of several databases (one commit each, so not atomic together), copies of other connectors' tables, data tests, and incremental models.

## `JobPools.qnt`

Two tasks of a pool that runs one at a time, and the processes (queriers) that the server launches for them, twice per task at most. A launch may start no process, two, or one that comes late; the server may restart while the queriers go on. The steps follow `MachineTasks`, `TaskPlacement`, the `QuerierLauncher`s, and the class `Querier` of `runner.py`.

- `tasksEnd`: under weak fairness, every accepted task ends. Fairness covers the server's own steps and a querier that lives, whose command ends too.
- `safe`: a command runs in one process at most, the store knows which, a LOST task has a reason, and its command has stopped, unless its querier is out of the server's reach or its code was used twice.

| Module | What may happen | Result |
| --- | --- | --- |
| `PoolLosses` | the server stops, and a launch starts nothing, reports an error, or both starts a process and reports an error | both hold |
| `PoolRepeats` | a launch starts two processes, and an answer gets lost | both hold |
| `PoolDeaths` | the server stops, and a querier dies | both hold |
| `PoolCancels` | a live querier loses its lease, a task is canceled, and an answer gets lost | both hold |
| `PoolLambda` | an event comes twice and a process dies, which the cloud doesn't tell | both hold |
| `PoolFaults` | a stop, two processes, a lost answer, and a death | `safe` holds (`tasksEnd` takes 11 minutes, so the script leaves it out) |
| `NoDeadline` | a launch that nobody answers isn't given up | a task waits forever |
| `AnyProcessStarts` | the server doesn't check which process has the launch | a command runs twice |
| `RefusedEndsTask` | the end of a refused process counts as the task's | LOST while its command runs |
| `StopsRunning` | a launch whose answer got lost stops its querier, as before #4093 | LOST without a reason |

`traces.sh` replays launches, claims, starts, and ends on `JobQueue/Launch.lean`, and the line for the pool on `JobQueue/Placement.lean`.

Left out:

- Time. So nothing here says that a lease is longer than a command takes to stop.
- A store that refuses every write, after which no task ends until the server restarts.
- Machines that run a runner of their own, memory and CPUs, exclusive tasks, priorities, a task's time limit, and the pause after a failed launch, which is bounded.
- A stranger who uses a code first and reports an end (`design/jobs.md` says what stays open).

## `OltpFailover.qnt`

The OLTP store on its replicated log of three nodes, while up to three writers replace each other, also with two running at once. Each transaction reads the only key and writes it, so any two conflict; it may read at one writer and commit at another. The steps follow `OltpStore`, `ReplicatedCommitLog`, `EpochWriter`, and `LogNode`. It joins the check of a commit, the checks that go on during a sync, and the epochs of the log, which Lean proves apart.

- `safe`: what a writer let anyone read or acknowledged is in every later writer's log (`visibleSurvives`), every visible commit read the version right before it (`noLostUpdate`), and a client that was told "committed" finds its commit.
- `commitsEnd`: under weak fairness, every commit that was accepted is answered, if only with an error. It assumes that at most one node is down, and that a delivery is repeated until it arrives. The code repeats it, too, but stops the writer after a timeout, which `die` stands for. So it says that an answer comes, not that a writer stays up. Nothing in the code starts the next writer either.

| Module | What may happen | Result |
| --- | --- | --- |
| `TwoWriters` | a node goes down, and the answer of one gets lost | both hold |
| `ThreeWriters` | two failovers, without other faults | `safe` holds |
| `NoPromise` | a node takes the log of an epoch before the one it promised | an acknowledged commit is gone |
| `LongestLogWins` | recovery takes the longest log, not that of the latest epoch | a visible commit is gone |
| `ReadsBeforeSync` | a new writer lets others read its log before a majority has it | a visible commit is gone |
| `AnswersBeforeSync` | a commit is acknowledged before a majority has it | an acknowledged commit is gone |
| `LostDisk` | a node loses its disk, and comes back empty | both hold |
| `LostDisks` | two nodes do, one after another | `safe` holds |
| `EmptyNodeAnswers` | the answer of a node that lost its disk counts | a visible commit is gone |
| `HolesPass` | a node takes the end of a log whose start it lacks | a visible commit is gone |
| `AdmitsWithoutClaim` | a writer makes a new disk a member without taking the next claim | a visible commit is gone |
| `OldReadsPass` | the resolvers accept a read version from before their first check | an update is lost |

`traces.sh` replays the nodes and logs on `Oltp/Epoch.lean`, and the decision about each commit on `Oltp/Commit.lean`. `LateDeaths` and `LateLostDisk` are only for that.

`OltpSimulationTest` runs the real log nodes, on faulty disks and networks, and samples orders of events. This spec has every order, for two transactions and at most three writers, and none of the code.

Left out:

- The local log and the log on an object store. A node that restarts, and a log sent or read in parts, which the node puts together before it takes the log.
- Three writers together with lost answers, a node that is down, or lost disks. Lean proves the epochs for any number of writers and lost disks.
- What a fenced writer's reads miss: it may serve an old state until its next commit.

## `OltpSharedStore.qnt`

The checkpoints, the archive, and the claims of an OLTP store on shared storage, while writers replace each other and the replaced ones go on. The steps follow `LogArchive.claim`, `OwnClaims`, and `ClaimedCheckpoints`, one request at a time.

- `safe`: the storage has everything that the last claim names and the log after it, so the next writer can open (`opens`), from the newest checkpoint that was ever published (`goesOn`), and no two writers believe that they made the same claim (`oneOwner`).

| Module | What may happen | Result |
| --- | --- | --- |
| `Shared` | two writers and three checkpoints | `safe` holds |
| `SharedThree` | three writers and two checkpoints | `safe` holds |
| `DeletesNewer` | a writer deletes objects of later epochs | the last checkpoint loses a file |
| `TakesFreeNumber` | a writer trusts a free number, whose claim was deleted | two writers have the same claim |
| `DeletesBeforeClaim` | a writer deletes before it took the claim | the last checkpoint loses a file |

Left out: pins, which Lean has, a claim whose answer is lost, and the leases of replicas (`Checkpoints.lean`).
- The archive and truncation, runs on disk, checkpoints, and replicas.
- Several keys, SI, and the memory limits of the resolvers, which only reject more.

## `OltpSplitLog.qnt`

A design, not code: [writes on several machines](../../plans/2026-12-31-oltp-writes-on-several-machines.md). One sequencer checks and numbers the commits, and the log is split into two key ranges. Up to three writers replace each other, and a replaced one goes on sending. Compare the spec with the code once there is some.

- `safe`: a reader sees a commit in both ranges or in neither, also when it reads them from two writers (`seenWhole`), and so does anyone who reads a writer's log (`keptWhole`). What was visible or acknowledged is in every later writer's log (`visibleSurvives`, `committedSurvives`), and no update is lost (`noLostUpdate`).

| Module | What may happen | Result |
| --- | --- | --- |
| `SplitTwoWriters` | a commit over both ranges, one in each range, and a failover | `safe` holds |
| `SplitThreeWriters` | two failovers, with one commit over both ranges and one over a single range | `safe` holds |
| `KeepsHalves` | a new writer keeps versions that miss a part | a reader sees half a commit |
| `OpensWithOneRange` | a new writer opens once one range has the recovered log | a visible commit is gone, and a reader sees half of one |
| `AnswersOutOfOrder` | a commit is acknowledged before those with lower versions are durable | an acknowledged commit is gone |
| `ReadsNewestRows` | a read of a range returns its newest rows, not those at the read version | a reader sees half a commit |

`Oltp/SplitLog.lean` proves which versions a new writer keeps, for any number of ranges. The log of a range is one step here where `OltpFailover.qnt` has three nodes: `Oltp/Epoch.lean` proves that a recovery finds all that a majority had.

Left out: that every commit gets an answer, moving a key range, truncation, checkpoints, lost disks, and until when a replaced writer may answer reads (`Oltp/ReadLease.lean`).

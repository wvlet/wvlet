# Quint specs

[Quint](https://quint.sh) specs of protocols that run together, checked by the model checker TLC in every order of steps. They ask what the Lean models next door don't: can a query get stuck, although each step is right?

[Lean or Quint](../../design/formal-verification.md#lean-or-quint) says which claims belong to which. A pass here says nothing about more processes than the spec has, and nothing ties a spec to the Scala code but its author: read the spec again when the code it names changes.

## Run

```bash
formal/quint/check.sh            # every check: 4 to 5 minutes on a laptop, most of them for Faults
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

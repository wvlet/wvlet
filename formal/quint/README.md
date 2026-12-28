# Quint specs

[Quint](https://quint.sh) specs of protocols that run together, checked by the model checker TLC in every order of steps. They ask what the Lean models next door don't: can a query get stuck, although each step is right?

- **Lean** owns the rules of a step, safety for any number of tasks and workers, and the fixtures that tests replay.
- **Quint** owns "sooner or later" for a small, fixed number of processes. A pass says nothing about larger ones, and nothing ties a spec to the Scala code but its author: read the spec again when the code it names changes.

## Run

```bash
formal/quint/check.sh            # every check: 4 to 5 minutes on a laptop, most of them for Faults
formal/quint/check.sh LostLease  # those whose name matches
```

It needs Node.js and Java 21 or later. The script pins the Quint version, installs it under `target/quint`, and keeps the logs there. Each check has an expected result, and some must find a violation: they are the broken variants, and the proof that the good ends can be reached at all.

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

Left out:

- Time. A lease ends when its worker is dead, or once by mistake (`FalseLosses`), and a query fails for want of workers only when all are dead.
- Pages. The second task finishes once the first one's output is in the store, or written on a live worker; losing a page halfway isn't a step.
- Tasks that fail, the limit of attempts, and a query that starts over under a new id.
- Drains, re-planning, writes, sweeps, purges, several queries, and two servers at once (`Exchange/Recovery.lean` has those).

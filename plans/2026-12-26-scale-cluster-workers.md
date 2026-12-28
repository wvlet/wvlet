# Scale cluster workers with the waiting work

## Goals

- `wvlet server` starts cluster workers when queries need them and stops them when none do, from 0 up to a maximum.
- No query fails or runs again because the cluster grew or shrank.
- Off unless configured. The first launcher starts processes on the server's own machine; others (containers) fit the same interface.

## Background

- Workers can already join at any time, drain, and leave, and each query is planned for the workers that are live (`liveSizing`). An operator starts and stops them.
- Without a live worker, queries that aren't forced stay on the server. Forced ones fail after 60 s, and jobs of queues with the target `cluster` wait without limit.
- A drain is asked for by a signal to the worker's process. That doesn't work through every launcher: `Process.destroy` closes the worker's stdin, which makes it exit without draining, and container services kill a process minutes after the signal.

## Design

Lane: Standard, pre-approved by the goal.

- **User flow**
  - An operator adds `--cluster-workers 0-4` to a server with `--cluster-port`. No other setup: the server hands its workers the token and the address.
  - A query or a job that needs a worker waits while one starts, and its waiting reason says so.
  - The Cluster view and `/metrics` show how many workers are wanted, starting, and live.
  - If starts keep failing, the waiting queries fail with that reason, and the server's log names the worker's log. Without the option, everything is as before.
- **Policy**: a pure function of the demand, the workers, and the time.
  - Demand is the task slots that running queries can fill now, plus the jobs that wait for a worker.
  - The wanted number is the highest need of the last `--cluster-worker-idle` (5 minutes), within the limits. So it grows at once, shrinks only after a quiet time, and doesn't flap.
- **Scaling down**: the coordinator chooses the workers that hold the least, gives them no new tasks, and releases each once no query needs its output. There is no deadline. If work comes back first, it keeps them instead of starting others.
- **Planning**: a query is planned for the workers that its input can keep busy, up to the maximum, not only for those live now. Mode selection counts the threads the cluster can grow to.
- **Failed starts**: retried with growing pauses. After three in a row the waiting queries fail, and queries in mode `auto` run on the server.
- **Local workers** share the machine: each gets its part of the CPUs and of half the memory.
- Admission rules, the exchange protocol, and stored formats don't change. The tests cover the policy over simulated time, and a load that goes 0 → 4 → 0 with real processes.

## Alternatives and Why Not?

- Average CPU load as the signal: it lags, and says nothing at 0 workers.
- One worker per waiting query only: one large query would never get more than one.
- A drain by signal: it needs a deadline, after which queries run again.

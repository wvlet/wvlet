# Pools: start a querier per task, and run each task once

## Goals

- A task shouldn't wait for a machine whose runner someone keeps up. With a **pool**, the server starts a process (a *querier*) for each waiting task, up to a maximum, and none runs when there is nothing to do.
- However a launch goes wrong (sent twice, late, lost, a server restart in the middle), the command of a task runs at most once.
- One launch protocol for processes on the server's host now, and for AWS ECS and Lambda next.

## Background

- Today a runner has to serve a machine before a task can go there (`MachineTasks`), and it gets tasks by asking (`leaseTask`). The attempt id goes to one runner process only.
- `startTask` answers "go on" again to a repeated start of a running attempt, since the first answer may be lost. That is right for one runner that retries. It is wrong as soon as two processes can hold one attempt, which every launcher allows: a request whose answer is lost is sent again, and both may arrive.
- A runner that goes silent loses its task after a lease of 60 s. A container may need longer than that to start.
- A task that had started is never run again by itself (LOST), as it may have done its work. This stays.

## Design

Lane: Standard (new user-facing setting). The direction was approved with the goal, so this note is for information.

**User flow**

- An operator adds a pool beside `machines` in the machines file: a launcher, the size of one querier, and `maxRunning`. They grant `run_task` on it to users, and `serve` to the queriers' token, as for a machine.
- A user names the pool where they name a machine today: `wvlet job submit -m <pool>`, or `machine:` of a flow's stage. Logs, cancel, time limits, and `$WVLET_OUTPUT` work as on a machine.
- `wvlet job list` says what a task waits for: the pool is at its maximum, a querier is starting, or why the last launch failed.
- A pool that can't launch fails its tasks after 3 launches, with the reason. The operator fixes the file or the host, and the user submits again.

```jsonc
{ "pools": {
    "local-small": {
      "launcher": "local",
      "cpus": 2, "memory": "4GB", "maxRunning": 4,       // of one querier; how many at a time
      "command": ["sudo", "-n", "-u", "wvlet-task", "python3", "/opt/wvlet/runner.py"],
      "account": "wvlet-task", "tokenFile": "/etc/wvlet/querier.token"
      // optional: "launchTimeoutSeconds": 300, "folder": "~", "server": "http://localhost:<port>"
} } }
```

- `machines` may be left out. A task that names no machine is then refused.

**Start at most once**

- `startTask` carries an id of the querier's process. The first one accepted has the task. It may ask again; any other process is refused, and ends.
- Each launch has its own attempt id. When a launch fails, or hasn't started its task within `launchTimeoutSeconds` (300 by default), the task goes back to its place in the line under a new attempt, so a late querier is refused.
- The end of a process counts only for the one that has the task: a refused duplicate that exits says nothing about the task.
- For machines, the id is optional and a start repeated after a server restart is accepted as today, since only one runner gets an attempt there. The next point is about pools.
- After a server restart, nothing tells which process started a running task, because the id isn't stored (that would change the job store's format). A repeated start is then refused, so the task may end as LOST although it never ran. It never runs twice.
- Lean first: pools in the placement model, and a new model of launches with "one process at most ever runs the command" under any order of duplicates, late starts, timeouts, and restarts.

**Pools in the line**

- A pool counts as available without a runner. It has no CPUs to share: each task gets a querier of its own, and `maxRunning` is the only limit.
- Only tasks that name a pool go there. One without a machine keeps going to machines, as pools may cost money.
- `exclusive` and benchmark cores are refused on a pool, since a pool can't promise either.
- After a failed launch a pool pauses, 1 s at first and 60 s at most, so that a broken pool isn't hammered.

**The querier and the local launcher**

- The querier is `runner.py` with one attempt to run. It fetches that task by its attempt (`fetchTask`, which needs `serve` and refuses a task that runs already), runs it with the same supervisor as today, reports, and exits. Asking a pool for tasks, as runners of machines do, is refused.
- The local launcher starts it as a child process of the server. The token comes from a file and goes over stdin, never into arguments, the environment, or logs. The child doesn't inherit the server's environment.
- Commands of a local pool must run under another account than the server's, which could read its keys, policy, and job store. The file names the account, the server refuses its own, and the querier checks it. Whether to allow the server's account with an explicit setting is a decision for the user.
- A querier that exits before it started its task fails the launch at once, with the end of its output as the reason. One that exits after that without a report makes the task LOST 15 s later, when its command has surely been stopped, not after the lease.
- Queriers outlive a server restart, as runners do, and go on reporting. Their own output goes to a file, since a pipe would break then.

- Next, in a PR of its own: the job store keeps which process has a task, so that it may repeat its start after a restart too, and the server makes a token per launch in place of `tokenFile`.

Tests use real processes: duplicate launches, kills, slow starts, and a restart during a launch.

## Alternatives and Why Not?

- **Start a normal runner on demand, which asks for tasks.** A task would no longer be tied to a launch, so a failed launch has no task to report to, and a duplicate launch takes another task's place under the maximum.
- **Pass the command to the querier at launch.** It would show in process lists and cloud consoles, and a duplicate would have all it needs to run it.
- **Extend the lease until the container is up.** The same 60 s also decides how fast a dead runner is noticed.

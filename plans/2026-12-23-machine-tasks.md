# Run commands on named machines through the job queue

## Goals

- Submit a command to a test machine with the CPUs and memory it needs, see why it waits, and trust that a benchmark has the machine alone.
- Use the machines well: two test runs that fit side by side run side by side, and a benchmark isn't pushed back forever by small runs.
- Keep the record of every task with the other jobs, so that waiting time and machine use can be queried.

## Background

- The test machines are shared through one `flock` file. A waiter doesn't know its place, nobody says how much of the machine a run needs, and nothing survives a closed terminal.
- `design/jobs.md` foresees jobs that run outside the server under a runner that leases them and heartbeats, fenced by the attempt id.
- This runs commands on machines as the user who started the runner. On a server without authentication every local caller is an admin, and a web page open in a browser on the same host can send requests to a loopback port.
- `ownership` on an org implies every privilege there, and org admins have it. A privilege on orgs would be gained silently.

## Design

Lane: Standard, approved in advance by the goal's authorization, the stored format 4 included. Posted as an FYI.

- **Flow.** An operator lists the machines in a file and starts the server with `--machines`. A runner on each machine asks the server for work. A user submits a command, sees its state and the reason it waits, reads its log, and cancels or retries it like any job. The runner and the CLI are the next PR; this one has the server's side.
- **A job kind, `task`.** A task names its command, folder, machine or any machine, CPUs, memory, time limit, and whether it needs the machine alone. It is stored, listed, canceled, and retried as the other jobs are, and mirrored with a table of its own (`job_tasks`), so the columns of existing history tables don't change.
- **One line, no overtaking.** Tasks start oldest first on a machine with room. A task that can't start yet holds one machine: the least busy one it could use. Younger tasks go to other machines but never to the held one, so it drains until the older task fits. This is proved in Lean before the code.
- **Tasks don't use the queue tree.** Its limits count what the server runs, and a benchmark on another machine shouldn't take a query's slot.
- **Fenced by attempt.** A runner gets a task, takes the machine's lock, then reports the start, and runs the command only if the server accepts that report. A task whose runner vanishes before the start waits again under a new attempt. One that vanishes after it is `LOST` and is never run again by itself.
- **A server restart loses nothing.** Waiting tasks wait again. A running one goes on under its runner, which has one lease time to report.
- **Format 4.** Version 3 stores are upgraded in place, on disk and on an object store, tested on stores that the last version 3 build wrote. Older builds refuse or move aside a version 4 store.

Security:

- **Off by default.** Without `--machines` every call about tasks is refused. With it, the server doesn't start unless requests are authenticated, on loopback too.
- **Two new privileges on a new kind of object.** `run_task on machine <name>` submits, cancels, retries, and reads logs. `serve on machine <name>` takes the machine's tasks as its runner. Nobody has them from an existing grant, org admins included. Server admins pass, as for every check, but only on a server whose operator turned the feature on.
- **Checked when it matters.** Submit, cancel, and retry check the caller. The owner's grant is checked again when the task is given to a runner, so a revoked grant stops waiting tasks. A runner can only touch tasks of a machine it may serve.
- **No secrets in the record.** A command in which a secret is recognized is refused with a hint to read it from a file on the machine. It could not run after a restart from a redacted record. The environment is neither sent nor stored.
- Every decision goes to the access audit log.

## Alternatives and Why Not?

- **Let small tasks pass a waiting big one when they would end in time.** It needs trustworthy run times. Time limits here are guesses, and a wrong one delays a benchmark.
- **Hold every machine that an old task could use.** Simpler, but one benchmark that may run anywhere would drain all machines.
- **Keep the secret in memory and store a redacted command.** The task then couldn't survive a restart or be retried, which is found out only when it happens.
- **Push work to machines over ssh from the server.** The server would hold credentials for every machine.
- **Reuse `run_job`.** Everyone who may run queries could then run commands.

# Pools on AWS Lambda

## Goals

- A pool for short tasks that start within a second or so, and of which many run at once, without a cluster to set up.
- A task that Lambda can't hold is refused when it is submitted, and one that takes too long says so, instead of being LOST.

## Background

- Pools, one-time launch codes, and signed AWS calls exist (`plans/2026-12-26-task-pools.md`, `plans/2026-12-26-ecs-pools.md`).
- A standard function runs for 30 minutes at most. An asynchronous event holds up to 1 MB, is repeated after an error, and may arrive twice without one.
- AWS has no call that tells how an asynchronous invocation went, or that stops one.
- Lambda reuses an environment, with its `/tmp`, for later events.

## Design

Lane: Standard. The direction is approved with the goal, so this is an FYI.

- **User flow**
  - An operator builds the image of an ECS pool with `--lambda` as its command, creates a function from it, and adds a pool with `"launcher": "lambda"`: the function, its timeout, and the server's URL.
  - A user names the pool and a time limit that fits the function. One that doesn't fit is refused with the longest that does.
  - Logs, cancel, and errors are those of other pools. A cancel arrives with the next heartbeat.
- **The event** holds the arguments of `runner.py` and the one-time code, never the command.
- **`runner.py --lambda`** asks Lambda's runtime API for events, runs one querier per event, and always reports success to Lambda, so that Lambda never repeats a task.
- **The deadline**: the querier stops the command 25 s before the function's end and reports TIMED_OUT.
- **A second delivery runs nothing**, since its code is used. Unlike on ECS, that is normal here and no sign of a stranger, so it doesn't end the task. If the task then fails to start or gets lost, its error says that another process used the code too.
- **No looking after launches**: one that never starts its task is late after `launchTimeoutSeconds`, as in any pool.

## Alternatives and why not

- Reading the function's timeout from AWS: another call and right, for a number that the operator sets.
- AWS's Python runtime client: a dependency for three HTTP calls.
- A synchronous invocation: the server would hold a connection per task, and lose it on a restart.

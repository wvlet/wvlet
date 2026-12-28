# Flow stages on the queriers of a pool

## Goals

- The independent stages of one flow run at the same time on several queriers, so that a wide flow isn't limited by the server's host.
- Killing a querier neither fails the flow nor changes the rows.

## Background

- Stages can already run in processes that share only an L-Store database (#3963), and commit once however often they are repeated (#3966, #3967).
- Pools start a process for each task and tell when it is lost (#3962, #3965).

## Design

- User flow: an admin names a pool as the `target` of a queue. Flow runs of that queue start as before, and their stages show up as tasks of the pool. If a stage can't run there, the run says why.
- Strict by default: a stage that can't run on the pool fails. `"serverFallback": true` runs it on the server.
- The server checks access as the flow's user before it launches. The querier gets only the grants that this check used, and checks again. The credentials of the pool's account are the outer limit.
- The user needs `run_task` on the pool, as for a command.
- Task ids follow from the stage's request id, so a run that resumes after a restart waits for the task that was left.
- The text of a stage is in a file beside the database, since a command is short and is kept in the job history. No stored format changes.

## Alternatives and why not

- Send stages only to machines with a runner: they need a shared folder or a checkout, which pools avoid.
- Always fall back to the server: a mistake in the setup would look like a slow flow.

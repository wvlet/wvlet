# A page for the test machines and CI in the server UI

## Goals

- See in the browser what runs, what waits and why, and what ended on the two DGX Sparks and in GitHub Actions, with logs.
- Make wasted machine time visible: a machine that is held, wanted by others, and idle.

## Background

- `scripts/monitor` records machines, lock holders and waiters, test runs, and CI in the tables of an `oltp` connector named `monitor` ([design](../design/monitoring.md)).
- `submitQuery` could read them, but every poll would be a row in the query list and the job history.
- Command lines and logs come from outside and may be private, so they need the server's access rules.
- An earlier server UI was rejected for looking like Trino's coordinator, so the design is picked from working prototypes.

## Design

Lane: Standard, already approved by the goal's authorization. The page's look waits for the user's pick among three prototypes; the server call doesn't.

- **Flow.** Someone opens the page when they want to run something on a Spark, or when CI seems stuck. They see who holds each machine and for how long, who waits, and what failed, select a task or job, and read its log. An unreachable machine or a collector that is off is named as such, with the time it was last seen.
- **One read-only API** (`MonitorApi`): machines with their tasks, CI runs with their jobs, and one log. The two lists are separate calls since machines change every 10 s and CI every minute.
- **Each call runs as its caller.** It is a Wvlet query compiled under the caller's grants, so a policy on `monitor.tasks` holds here too. Its statements don't show in the query list, and the audit log gets each decision once an hour per caller instead of at every poll.
- **Missing is not empty.** A table that the server lacks or the caller may not see is named in the answer, so that the page doesn't show an idle machine.
- **Bounds.** A window of at most 7 days, load averaged into at most 720 points, capped rows, and the end of a log.
- **Asking for a log** that isn't stored is a statement the page submits as the user, like the Access page's grants, so there is no second write path.
- **Room for the queue lane.** Tasks of the server's own queue come from `JobApi` and will join the same view with their actions. What is recorded here stays read only.

## Alternatives and Why Not?

- Models in `queries.wv` called by name: the server would depend on files outside it.
- Direct reads of the store: faster, but a second path around the access check.

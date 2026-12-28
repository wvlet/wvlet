# Under `durable`, run only the failed task again when its worker is at fault

## Goals

- A long durable query keeps its finished tasks when a worker can't do its part, such as one with a full disk.

## Background

- A task that fails through what may be its worker's fault (`TaskFailure`) ends the run, and the query starts over without that worker. `none` needs this, as the worker's pages may be gone.
- Under `durable`, what the task read is in the exchange store, so a lost worker already costs only its running tasks.

## Design

- **Express lane**: an internal change of recovery with a clear diagnosis, pre-approved in the goal's seventh run.
- The failed attempt counts as lost, and the task is leased again to another worker. The worker gets no more tasks of this query while others can take them.
- A task that fails on a second worker too fails the query with its own error, as now. No worker is blamed then.
- A query that succeeds counts one strike against each worker it went around, as now.
- For the exchange model it is `lose` followed by `start`, so the Lean model stays as it is.

## Alternatives and Why Not?

- Fail the query on the second faulty worker instead of the second failure of one task: an hour-long query on many workers would still start over for two unrelated faults.

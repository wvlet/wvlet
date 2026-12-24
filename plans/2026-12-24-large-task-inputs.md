# Read large stage inputs in more tasks

## Goals

- TPC-DS q23 at SF1000 spills less when a worker runs 10 tasks at once.

## Background

- The cut plans as many tasks per stage as the cluster has slots, so all of a stage's input is in work at once. Each task has one slot's part of the memory.
- q23's largest aggregation reads 5 GB per task. Its tasks spill, and wait for the same disk: the CPU is 24 to 53% busy in that stage.
- With 20 or 40 tasks per stage, q23 takes 169 to 178 s, against 184 and 207 s with 10.

## Design

- Lane: Standard, with the direction pre-approved. No user-facing change, so no prototype.
- When the coordinator maps a stage's buckets from its producers' real sizes, it uses more tasks if each would read more than 1 GB, up to one per bucket.
- Only stages that wait for their producers anyway are mapped this way. Other stages keep their task count.
- The default slot and task counts don't change.
- Toggle: `distributed_large_task_inputs`.
- Tests compare results with the local engine, with the toggle on and off.

## Alternatives and why not

- Fewer slots: it helps q23, but leaves cores idle in queries that don't spill.
- More tasks for every stage: small queries would pay for tasks they don't need.
- Use each worker's real spill threshold: the coordinator doesn't know it, and a query's stages would then depend on where it runs.

# Let a durable write go on after a lost worker or a server restart

## Goals

- A long `save to` or `append to` on a cluster keeps its finished tasks when a worker is lost or the server restarts, and its target holds each row once.

## Background

- Reads can already do this. A write always ran at durability `none`, because a task's commit marker didn't name its files.
- Every commit already records its write id in the target, and a `WriteTarget` can say whether a write landed.

## Design

- **Standard lane**, pre-approved in the goal's seventh run.
- The marker of a write task stands for a stored list of its files, so any coordinator can name them.
- Whether the write is published or given up is decided once, in the query's journal. A paused coordinator and its successor then can't disagree, and none deletes files that the other publishes.
- The write keeps its write id, and the target takes a write id once. No stored format of a table or a job changes.
- After a restart, the server runs the kept statement again, but the cluster goes on with the journaled query. The compiler therefore checks reads and writes again, and a table whose columns changed fails the write.
- Tests stop the coordinator at every task commit, and kill and restart a real server process.
- Iceberg writes keep their tasks when a worker is lost, but don't go on after a restart yet: that needs a search for the write id in the table's snapshots.

## Alternatives and Why Not?

- Journal the target and publish without the statement: the write access would need a check of its own, and each target a stored form.
- Start the write over after a restart: safe, but it loses hours of work.

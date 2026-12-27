# OLTP: garbage-collect replica checkpoints and published runs

## Goals

- Bound object storage: the store publishes a checkpoint and new run files after every flush and compaction, and never deletes them.
- Make `CheckpointStore.latest` cost one GET instead of a LIST of every checkpoint ever published, so replica start and catch-up stay fast.
- Never delete a run that a client replica may still read (the work item's safety rule), and prove that rule in Lean first.

## Background

- Checkpoints (`checkpoints/<version>`) name the runs (`runs/<name>.run`) they read; objects are created once and never changed, so a replica fetches blocks lazily, at any time, from the checkpoint it reads.
- A replica moves to a newer checkpoint only when the store dropped its next version or its tail grew past 64 MB, and `ClientReplica.switchTo` refuses while a transaction reads below the new horizon. So a replica can keep reading an old checkpoint for an unbounded time; a pure time window can't be safe.
- The store already sees every `ReplicaClient`: each one polls `/replica/tail` on `ReplicaServer` about once a second. Nothing in that protocol tells the store which checkpoint a replica reads.
- uni's `ObjectStore` has `put` (overwrite) and `delete`, enough for a pointer object and deletion.

## Design

- Lane: Standard. It deletes objects that replicas read and changes the replica protocol, which the OLTP gate routes through Lean first. Merge is pre-authorized by the launch prompt.
- **Leases on checkpoints.** A tail request carries the replica's id and the oldest checkpoint it may read (its current one, or the one it is switching from). `ReplicaServer` records it with a time; a lease lasts `leaseMillis` (default 30 s) after the store last heard from that replica.
- **Collection rule.** The store's background thread, after it publishes a checkpoint, deletes every checkpoint older than the oldest of: the newest `keepCheckpoints` (default 2), the oldest checkpoint a live lease names, and every checkpoint superseded less than `graceMillis` ago (default 10 min, for readers that hold no lease, e.g. a `ClientReplica` built by hand). Then it deletes every run no kept checkpoint names.
- **After a store restart** leases are gone, so GC deletes nothing until one lease period passed, letting live replicas report again.
- **Replica side.** A replica stops reading published runs once its lease may have expired: when its last acknowledged tail request was sent more than `leaseMillis` minus a margin ago, reads of runs fail with `VERSION_EXPIRED` and the follower moves to the latest checkpoint once it reaches the store again. A run object that is gone reads as `VERSION_EXPIRED`, never as corrupt data.
- **`latest` pointer.** The publisher overwrites `checkpoints/latest` with the newest version after each publish. `latest` reads it and falls back to a LIST only when it's missing (stores published before this change) or names a collected checkpoint.
- **Lean.** A new `Oltp/Checkpoints.lean` models published checkpoints, leases, replicas that `attach` to a checkpoint only through a lease at or below it, expiry, and `collect` below the lease floor. `reads_published` proves every checkpoint a replica reads stays published with all of its runs. `oltp-traces.json` gains `checkpoints` traces that `CheckpointGcConformanceTest` replays against `CheckpointStore`.
- Tests cover the rule (keep newest N, lease floor, grace, restart delay), the pointer and its fallback, and a replica that keeps reading an old checkpoint through a long transaction while the store collects.
- Config: `CheckpointRetention` in `OltpConfig` with `withKeepCheckpoints`, `withLeaseMillis`, `withGraceMillis`, and `noCollection()` to turn GC off.

## Alternatives and Why Not?

- Time window only (keep checkpoints newer than T): unsafe, since a replica may read an old checkpoint for as long as a transaction stays open.
- Replicas write their own lease objects to the bucket: needs write access from every replica and a LIST per collection; the store already talks to each replica.
- Reference-count runs inside the store without leases: the store can't see which checkpoint a replica switched to without the replica telling it, which is what the lease does.

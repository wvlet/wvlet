# Distributed D6: durable mode and coordinator recovery

Goal milestone D6 of distributed execution (`design/distributed.md`): under `durable`, a lost worker costs only its running tasks, and a query survives a coordinator restart.

## What the coordinator must persist

The design (Scope of v1) keeps the coordinator's state in the exchange's object store as `putIfAbsent` objects, so a new coordinator rebuilds it from a listing. Under `<root>/<query>/`:

- `_epochs/<n>`: each coordinator that runs the query claims the next epoch. Attempt numbers are qualified by the epoch, so a restarted coordinator never reuses the prefix of an attempt a zombie worker from the old epoch may still write.
- `_journal/plan`: the cut plan (stage metadata and fragments), written once.
- `_journal/decision/<stage>`: each re-planning decision (broadcast switch or not, bucket assignment), written once. A restarted coordinator replays recorded decisions and decides only the ones not recorded: deciding a stage again after some of its tasks committed would mix two bucket assignments.
- `<stage>/<task>/_commit`: the existing commit markers.
- `<stage>/<task>/<attempt>/`: attempt output (spool segments and index).

Cleanup: a sweep deletes an attempt prefix only when its task's marker names another attempt (or *superseded*); an uncommitted task's attempts may still commit, even from a zombie, so they stay. After the query, the whole `<query>/` prefix is deleted.

## PRs

1. **Lean model** `WvletFormal/Exchange/Recovery.lean`: one consumer stage of T tasks reading B buckets under a re-planning decision; coordinator boot (epoch claim) and crash, decisions, attempts, writes, commits, worker loss, sweeps. Theorems: committed output stays readable, the result equals a run without a restart under the recorded decision, a committed attempt never changes, a restarted coordinator plans with the recorded decision. Necessity: forgetting the decision on restart, attempt numbers not qualified by epoch, and an unguarded sweep each break the result. Traces (`recoveries` in `exchange-traces.json`) replayed by a conformance test against a new `QueryJournal` (epochs, decisions, attempt ids, sweep) with `ObjectStoreCommitMarkers` and `ObjectStoreSpool` on a `MemoryObjectStore`.
2. **Durable write-behind** (reordered ahead of resume, which needs it): `ClusterOptions.durability` and `exchangeStore`; workers write every page behind to an object-store `SpoolTier` (`ObjectStoreSpool` segments) and commit with `ObjectStoreCommitMarkers`; a lost worker's committed output is read from the store (`ProducerLocation.Stored`); the query's prefix is deleted after the result. Under `none`, the object tier also follows local disk past `localSpoolBytes`. Tests: `LocalClusterDurableTest`, TPC-H/DS conformance under `durable`.
3. **Coordinator resume**: the coordinator claims an epoch, numbers attempts by it, writes the plan and decisions through `QueryJournal`; a restarted coordinator resumes a query from the journal (only uncommitted tasks run) and sweeps abandoned attempts. Fault test: stop the coordinator mid-query in `LocalCluster`, start a new one on the same store, rows unchanged.
4. **Stage-by-stage schedule**: when the cluster's slots can't hold every stage, schedule stage waves with `durable` exchanges between them.
5. **S3 request cost model**: PUT/GET counts per segment and page, S3 vs S3 Express prices, segment size choice; counters in `ClusterStats`.

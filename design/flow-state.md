# Flow state

Where a flow run's record lives: the `FlowRunStore` backends and the layout of the one on object storage. Activity items (`ItemStore`) are on [formal verification](formal-verification.md), and server jobs on [jobs](jobs.md).

## Contract

`FlowRunStoreSuite` (`wvlet-runner`, JVM tests) is the contract of every backend; see [testing](testing.md#flow-state-stores).

- Each execution of a run (a start or a resume) has an id, the record's `owner`. `start` and `claimRunSlot` take a run: the caller passes the record it saw, and they apply only if that record is still the stored one, lease aside, and no execution is alive on it. `save` and `refreshLease` apply only for the current owner, and never recreate a deleted run. All return false otherwise. `FlowRunStore.mayStart` and `maySave` are the whole rule; the [Lean model](formal-verification.md) comes first when they change.
- Taking a run over is the only way to end it for another process, so `FlowRunRetention.sweep` does that too, under a new id. An expired lease alone changes no owner: a paused process that nobody replaced goes on.
- An execution that lost its run (`FLOW_RUN_LOST`) cancels its stages and leaves the record, hooks, and jumps alone. It finds out at its next save or lease refresh.
- A record without an owner is of a run that never executed, or from an older version. `save` creates only such records.
- Ownership protects the record. Nothing here makes a stage's external effects happen once, and older versions sharing a store don't check it.
- The file store checks and writes atomically only within one process.
- `refreshLease` runs on another thread than `save`, so it may change only the lease.
- A failed call may have taken effect, so `save` and `claimRunSlot` of one run must be repeatable. The executor repeats only a claim it waits for: a store on a network retries its own requests, and finishes a change even when the calling thread is interrupted (`LogFlowRunStore.request`).

## Object-store log

[`LogFlowRunStore`](../wvlet-runner/.jvm/src/main/scala/wvlet/lang/runner/LogFlowRunStore.scala) (`--run-store lstore`) keeps runs in a log of its own, written with `wvlet-lstore`'s `Committer` and `Follower`. An acknowledged change is durable in the object store itself; no server or [replicated OLTP log](oltp.md) takes part. The location is not an L-Store database: it has no protocol file, tables, or branches, and L-Store tools must not be run on it.

| Path | Content | Written |
| --- | --- | --- |
| `format.json` | `{"format":"wvlet-flow-runs","version":1}` | put-if-absent at creation |
| `log/<seq>` | a batch of changes, in the [L-Store batch envelope](lstore-format.md#batches-logseq) | put-if-absent |
| `roots/<seq>`, `roots/latest` | every run at `seq`, and the seq of a recent root | put-if-absent; replaced |
| `leases/<run id>` | `<saved seq> <lease expiry millis>` as ASCII digits | replaced |

- Operations: 1 `put run` (the JSON of `FlowRunRecord`; keeps the run's cancellation request), 2 `delete run` (id), 3 `set cancellation` (id, whether requested). Condition 1 `free slot` (limit, expired runs as `[id, saved seq]`). Run ids are lowercase in keys and paths. A reader fails on a tag it doesn't know, so a new tag, like any change to these fields, bumps `FormatVersion`. A new field of `FlowRunRecord` must be optional, as for the file store.
- `claimRunSlot` commits the record under a `free slot` condition, which the committer checks again at the version it commits on, after every lost race. The run itself is not counted, so a claim whose answer was lost can be repeated.
- The owner and the record a `start` saw are checked by the committer at the version it commits on (`StoreRules`), and aren't written to the log: only the process that commits decides.
- Lease refreshes stay out of the log: commits are one at a time, so refreshes of many runs would delay every other change. A lease object counts only while its saved seq is at least the version that last saved the run, so a late refresh can't override a newer save, and a lease left by a deleted run means nothing. All owners of a run share the object: a refresh that was checked before a takeover and written after it hides the new owner's lease until that one's next refresh. The run can look stale meanwhile, so it may be taken over again, but only its owner can save it.
- A claim reads the leases of the runs that hold slots before it commits, and names the expired ones with their saved seq. A run saved again in between counts.
- The writer of every 256th batch writes a root. It keeps the two latest. A root only makes opening faster: a missing or unreadable one means reading the whole log. Batches are never deleted, so keep it that way or add truncation marks first (`LogTruncationMarks`).
- The location goes through `LogDatabases.storage`, so a server opens it only under its allowed remote prefixes.

## Gates

- `./sbt "runnerJVM/testOnly *FlowRunStoreTest *FlowRunRegistryTest *FlowExecutorTest *FlowRunRetentionTest"`. The suite replays the ownership traces on every store. `LogFlowRunStoreTest` includes storage faults and the number of requests each operation sends.
- `S3CompatibleFlowRunStoreTest` runs the contract on a real S3 API, with the settings of [L-Store on an S3 API](testing.md#l-store-on-an-s3-api). CI's "L-Store on S3" job runs it.

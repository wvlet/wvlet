# Flow state

Where a flow run's record lives: the `FlowRunStore` backends and the layout of the one on object storage. Activity items (`ItemStore`) are on [formal verification](formal-verification.md), and server jobs on [jobs](jobs.md).

## Contract

The npm and Native CLIs have only the file store, `FileFlowRunStore`, whose files the JVM's `FlowRunRegistry` shares; `FlowRunFiles` owns their format. A lease must stay valid during a stage on every platform; see [platforms](platforms.md).

`FlowRunStoreSuite` (`wvlet-runner`, JVM tests) is the contract of every backend; see [testing](testing.md#flow-state-stores).

- Each execution of a run (a start or a resume) has an id, the record's `owner`. `start` and `claimRunSlot` take a run: the caller passes the record it saw, and they apply only if that record is still the stored one, lease aside, and no execution is alive on it. `save` and `refreshLease` apply only for the current owner, and never recreate a deleted run. All refuse otherwise. A refused `claimRunSlot` says whether the run is lost or only waits for a slot. `FlowRunStore.mayStart` and `maySave` are the whole rule; the [Lean model](formal-verification.md) comes first when they change.
- Taking a run over is the only way to end it for another process, so `FlowRunRetention` (the sweep and `session clean --stale`) does that too, under a new id. An expired lease alone changes no owner: a paused process that nobody replaced goes on.
- An execution that lost its run (`FLOW_RUN_LOST`) cancels its stages and leaves the record, hooks, and jumps alone. It finds out at its next save or lease refresh.
- A record without an owner is of a run that never executed, or from an older version. `save` creates only such records.
- Ownership protects the record. It doesn't make a stage's external effects happen once, and older versions sharing a store don't check it.
- The file store checks and writes atomically only within one process.
- `latestExecutedRunOf` ignores skipped runs. `depends on X` compares two of its answers: X's latest run must be a success that ended after the flow's own latest run started (`FlowRunState.unmetDependency`). So `FlowRunRetention` keeps, of each flow, the latest finished run and the latest one that wasn't skipped.
- A stage's `version` is the L-Store version its table was committed at, recorded only for runs whose [stages run in other processes](jobs.md#flow-stages-in-other-processes). It is optional: a record without it is from an older version or another kind of run.
- A stage's `request` is the [request id](lstore-format.md#request-ids) that all attempts of its write to L-Store pass, so its rows are there once. `FlowRunState.start` makes the ids of all stages, so the first save of the run, which comes before any attempt, holds them. A resumed run takes them from the record, and so does a run that starts again under its id: a process lost in the first stages leaves a record in which nothing has started, though its stages may have written. Such a run doesn't pass its flow's `depends on` and `concurrency:` again (`FlowRunRecord.mayHaveRun`): skipped, it could never be resumed, and a new run would write the same rows once more. A new run makes new ones. Never make one at a retry: two attempts would then both commit.
- Only the query stages of a run on an L-Store connector get one. Activities and `sh` stages replace the table of their items, builds commit all their models in one transaction, and the external effects of a stage (activations, files, other connectors) still happen again.
- `refreshLease` runs on another thread than `save`, so it may change only the lease.
- A failed call may have taken effect, so `save` and `claimRunSlot` of one run must be repeatable. The executor repeats only a claim it waits for: a store on a network retries its own requests, and finishes a change even when the calling thread is interrupted (`LogFlowRunStore.request`).

## Object-store log

[`LogFlowRunStore`](../wvlet-runner/.jvm/src/main/scala/wvlet/lang/runner/LogFlowRunStore.scala) (`--run-store lstore`) keeps runs in a log of its own, written with `wvlet-lstore`'s `Committer` and `Follower`. An acknowledged change is durable in the object store itself; no server or [replicated OLTP log](oltp.md) takes part. The location is not an L-Store database: it has no protocol file, tables, or branches, and L-Store tools must not be run on it.

| Path | Content | Written |
| --- | --- | --- |
| `format.json` | `{"format":"wvlet-flow-runs","version":1}` | put-if-absent at creation |
| `log/<seq>` | a batch of changes, in the [L-Store batch envelope](lstore-format.md#batches-logseq) | put-if-absent |
| `roots/<seq>`, `roots/latest` | every run at `seq`, and the seq of a recent root | put-if-absent; replaced |
| `truncations/<n>` | a [truncation mark](lstore-format.md#log-truncation): batches below this seq may be deleted | put-if-absent, before the deletes; never deleted |
| `leases/<run id>` | `<saved seq> <lease expiry millis>` as ASCII digits | replaced |

- Operations: 1 `put run` (the JSON of `FlowRunRecord`; keeps the run's cancellation request), 2 `delete run` (id), 3 `set cancellation` (id, whether requested). Condition 1 `free slot` (limit, expired runs as `[id, saved seq]`). Run ids are lowercase in keys and paths. A reader fails on a tag it doesn't know, so a new tag, like any change to these fields, bumps `FormatVersion`. A new field of `FlowRunRecord` must be optional, as for the file store.
- `claimRunSlot` commits the record under a `free slot` condition, which the committer checks again at the version it commits on, after every lost race. The run itself is not counted, so a claim whose answer was lost can be repeated.
- The owner and the record a `start` saw are checked by the committer at the version it commits on (`StoreRules`), and aren't written to the log: only the process that commits decides.
- Lease refreshes stay out of the log: commits are one at a time, so refreshes of many runs would delay every other change. A lease object counts only while its saved seq is at least the version that last saved the run, so a late refresh can't override a newer save, and a lease left by a deleted run means nothing. All owners of a run share the object: a refresh that was checked before a takeover and written after it hides the new owner's lease until that one's next refresh. The run can look stale meanwhile, so it may be taken over again, but only its owner can save it.
- A claim reads the leases of the runs that hold slots before it commits, and names the expired ones with their saved seq. A run saved again in between counts.
- The writer of every 256th batch writes a root in the background, unless it is still writing one, so that no save waits for it; closing the store does, for up to a minute. It then cleans up (`LogRoots.cleanUp`): it keeps the two latest roots and deletes the batches before both that are older than the grace period (3 days, by modification time). The order is roots, mark, deletes, and it deletes nothing unless both roots can be read. It starts once the oldest batch is a day past the grace period, so marks, which every opening may read, grow by about one a day.
- A store with fewer than two roots is never truncated. After a run is deleted, its record stays in old batches and roots until they are cleaned up.
- Opening uses the hinted root and reads the later batches by name, without listing. It sends 64 requests at a time on every host (`LogCatalog.parallelRequests`). If that root is missing, unreadable, or older than a truncation, it lists `roots/` and takes the latest usable one. Without any, it reads the whole log, or fails if a mark shows that batches were deleted. It never returns part of the runs ([Lean model](formal-verification.md)).
- A process that was idle for 1.5 days checks the log before it commits, and opens it again if a truncation passed it. A commit that was suspended that long checks the marks after its put (`Committer`), and fails if its name had been deleted.
- Marks and this way of deleting need no new `FormatVersion`: every version with this store fails on a marked log it can't follow, but one before truncation needs a restart then.
- The location goes through `LogDatabases.storage`, so a server opens it only under its allowed remote prefixes.

## Gates

- `./sbt "runnerJVM/testOnly *FlowRunStoreTest *FlowRunRegistryTest *FlowExecutorTest *FlowRunRetentionTest"`. The suite replays the ownership traces on every store. `LogFlowRunStoreTest` includes storage faults and the number of requests each operation sends.
- `S3CompatibleFlowRunStoreTest` runs the contract on a real S3 API, with the settings of [L-Store on an S3 API](testing.md#l-store-on-an-s3-api). CI's "L-Store on S3" job runs it.

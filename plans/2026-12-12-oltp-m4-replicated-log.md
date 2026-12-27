# OLTP M4: replicated log tier with epoch fencing

## Goals

- Make a commit durable on a quorum of 3 log nodes (`fsync` plus group commit) instead of one local file, so losing the writer or one node loses no acknowledged commit.
- Fence a failed writer: once a new writer takes the next epoch, the old one can't acknowledge anything new.
- Archive sealed log segments to object storage, so log nodes keep only a tail.
- Replay the `epochs` traces of `Epoch.lean` against the code, and measure commit p50/p99 against L-Store's 159 ms S3 p50.

## Background

- `plans/2026-12-12-oltp-engine.md` (M4 row, "Durability" and "Recovery") sets the protocol; `formal/WvletFormal/Oltp/Epoch.lean` proves it: an acknowledged prefix is in every later epoch's log, and a node sealed by a later epoch rejects earlier ones.
- `OltpStore` takes a `CommitLog` (`append` returns once durable, `readFrom`, `lastVersion`, `truncateBefore`). M1 part 1 ships `MemoryCommitLog` and `SegmentCommitLog`.
- A parallel session is changing `OltpStore`, resolvers, and replicas (M1 part 2). This PR plugs in through the `CommitLog` trait and leaves those files alone.
- `wvlet-oltp` depends only on `api` and uni. uni's `ObjectStore.putIfAbsent` is the CAS; L-Store's `MemoryObjectStore` (with fault hooks) serves the tests.
- Versions are dense, so a log's length equals its last version; the model's `L.take n` is "versions 1..n".

## Design

Lane: Standard, already approved with the OLTP plan (user, 2026-12-12), merge-authorized for the M1–M7 chain.

- **`ReplicatedCommitLog`, a `CommitLog`.** `OltpStore` runs on it unchanged. Opening it claims the next epoch, seals a quorum, and recovers. `append` sends the group to all nodes and returns once a majority has synced it; a node that has promised a later epoch answers "fenced", and the append fails, which stops the store as any failed append does.
- **Writer steps mirror `Epoch.step` one to one:** start, seal, recover, append, deliver, ack. The log composes them; the conformance test drives them one at a time against real nodes and compares each step's result, every node's promise, epoch, and log, and each writer's log with the fixture.
- **`LogNode`, one node.** It keeps its promise and epoch in a small meta file (written to a temp file, synced, renamed) and its records in a `SegmentCommitLog` per epoch.
  - A delivery of the node's own epoch appends the records it lacks.
  - A delivery of a later epoch replaces the log: the node writes the new epoch's records into a fresh folder, syncs, switches the meta file, then deletes the old folder. A crash in between leaves the old log, which was never acknowledged as the new one.
  - Writers reach nodes through a small client trait: in-process for the conformance and fault tests, or over HTTP with uni's server and client (`LogNodeServer`, `RemoteLogNode`), with records as binary bodies in the log's own framing.
  - All file and object-store access goes through uni (`FileSystem`, `IOPath`, `ObjectStore`), so the module can build on Scala Native once M1's files move to uni too (user, 2026-12-13).
- **Epoch claim by put-if-absent.** Epoch e is the object `epochs/<e>`; a writer takes e only when `epochs/<e-1>` exists and its put of `epochs/<e>` creates the object. Two writers racing for e: one wins, the other retries e+1 or gives up.
- **Archive of sealed segments.** When `OltpStore` truncates the log after a flush, the writer puts the acknowledged records below the cut as one immutable segment object (put-if-absent, named by its first version) and tells the nodes to drop them.
  - A node's log is then "the archive up to its start" plus its local tail. A replacing delivery carries the tail after the writer's archive point, which is a prefix of the writer's log because only acknowledged prefixes are archived (`acked_in_later`).
  - `readFrom` reads archived segments first, so a new writer on a fresh LSM replays the whole history.
  - This is a refinement of the model's node log, not a protocol change, so `Epoch.lean` and its fixture stay as they are.
- **Tests:** the epoch-trace conformance test; fault tests that kill the writer mid-run and a node (close without cleanup, reopen from its folder), checking that every acknowledged commit survives, the old writer is fenced, and a torn node tail is cut; `OltpStore` end to end on the replicated log.
- **Benchmark:** an `oltp-replicated` target in `OltpBench` (3 node folders on local disk), run on a DGX Spark under `flock ~/wvlet-bench.lock`, recording commit p50/p99 next to `oltp-disk` and L-Store's 159 ms; numbers go in the PR, with no target.

## Alternatives and Why Not?

- **Raft-style per-entry terms and log matching:** needs an epoch in every record (a `TxnRecord` format change) and a back-off search; whole-tail replacement per epoch is simpler, and the archive bounds what it resends.
- **uni's JSON RPC (`RPCRouter`) for nodes:** would encode every record's bytes as JSON; plain HTTP with binary bodies reuses the log's framing.
- **Epoch claim by `putIfMatch` on one object:** works too, but put-if-absent on per-epoch objects leaves an audit trail of writers and matches L-Store's fencing.

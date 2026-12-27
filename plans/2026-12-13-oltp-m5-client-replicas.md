# OLTP M5: client replicas with lazy file fetch and read-your-writes

## Goals

- A client replica reads at a version without copying the whole database: it starts from a checkpoint of sorted runs on object storage, fetches only the blocks its reads touch, and follows the log tail.
- A client sees its own commits (read-your-writes) and never reads backwards (monotonic reads), even when its replica lags.
- Done when (plans/2026-12-12-oltp-engine.md, M5): a replica reads at a version without the full database, and a client sees its own commits.

## Background

- The M1 replica (`Replica.scala`, #3115) copies the store's whole snapshot through `store.scan`, then receives committed groups in memory. Its own Scaladoc defers log following and lazy fetch to M4 and M5.
- The store's LSM runs live on local files (`LsmStore.open`), written whole and read whole (`SortedRun.read`). Nothing is on object storage yet except the epoch claims and archived log segments (`LogArchive`, M4).
- Log nodes may hold entries that a later epoch discards (`Epoch.lean`), so a replica must not read the tail from a log node. Only the writer knows the acknowledged prefix.
- `Replica.lean` proves reads at v on a replica built from the log prefix, and that GC at a horizon h keeps reads at v ≥ h. It does not cover starting from a GC'd checkpoint, tail batches that repeat or skip versions, switching to a newer checkpoint, or read-your-writes.
- uni's `ObjectStore.getRange` makes block-level lazy fetch possible on S3, GCS, Azure, and the in-memory store, on every platform.
- M3 (L-Store mirror) and M6 (simulation harness) are in flight in parallel and also extend `Traces.lean` and the fixture.

## Design

Lane: Standard, already approved. The user set the OLTP direction on 2026-12-12 and allowed auto-merge for M1–M7.

- **Lean first** (`Replica.lean`, PR 1):
  - Replica state: a checkpoint (version F, GC horizon h ≤ F), the applied version a, and the tail entries after F.
  - Steps: a tail batch is applied only when it starts at or before a + 1, and only its part after a is taken, so repeats are no-ops and gaps are rejected. Switching to a newer checkpoint (F', h') keeps the tail entries above F'.
  - Proved: every read at v with h ≤ v ≤ a equals the state after the log prefix 1..v, across any sequence of steps.
  - Proved: a read touches only blocks that hold its key (from `read_per_key`), so fetching only those blocks gives the same answer.
  - Proved: read-your-writes. A read that waits until a ≥ t, where t is the session's token (the newest version it committed or read), sees the session's last write of each key unless a later commit overwrote it.
  - The fixture gains a `replicas` section: a log, a checkpoint, tail batches (repeats, gaps, overlaps), checkpoint switches, reads at versions (value, expired, or not yet applied), and token reads.
- **Published runs and checkpoints** (PR 1):
  - A run published to object storage uses a block format: sorted entries in blocks of a few KB, then an index of each block's first key and offset, then a footer. A reader fetches the footer and index once, then fetches blocks by range on demand and caches them.
  - A checkpoint object (`checkpoints/<F>`) lists F, h, and its runs newest first, with each run's key range so reads skip runs that can't hold the key. Objects are created with put-if-absent and never changed.
- **Tail and commits over HTTP** (PR 2):
  - The store serves `/replica/checkpoint`, `/replica/tail?from=v&wait=ms` (long poll of acknowledged records), and `/replica/commit`, with uni's HTTP server and client, as `LogNodeServer` does.
  - After each flush or compaction, the store publishes the new runs and a checkpoint in the background, so commits never wait on object storage.
  - The client replica starts from the latest checkpoint and follows the tail. When its tail memtable grows past a limit, it switches to a newer checkpoint, but only when no open transaction reads below that checkpoint's horizon.
  - Read-your-writes: a commit returns its version, the session keeps the largest version it committed or read as its token, and a read first waits until the replica applied the token. A wait past the timeout throws.
  - The replica reports lag in versions and milliseconds, blocks fetched, and cache hits.
- **The in-process replica**: `store.newReplica()` stays as the M1 replica (an in-memory snapshot copy fed by the sequencer), since an in-memory store has no object store to publish checkpoints to; the M1 benchmark and conformance tests keep using it.
- **Benchmarks** (PR 3): replica lag, read latency with a cold and a warm block cache, and the read-your-writes wait, run on the DGX Sparks under `flock ~/wvlet-bench.lock` and recorded without targets.
- **Tests**: the conformance test replays the `replicas` traces. Integration tests run a store, a `MemoryObjectStore`, and HTTP on localhost, and assert that a replica serves a point read after fetching fewer blocks than the database holds.

## Alternatives and Why Not?

- **Tail from log nodes**: a node can hold entries that the next epoch discards, so a replica could read a version that is later replaced.
- **Fetch whole run files**: after compaction there is one run, so the first read would download the whole database, which misses the M5 goal.
- **Change the local `SortedRun` file format to blocks now**: it would touch the store's flush and recovery paths. Only published runs need blocks; the local format can move later.
- **Read-your-writes by routing reads to the writer**: it puts every client read on the writer and gives up local reads.

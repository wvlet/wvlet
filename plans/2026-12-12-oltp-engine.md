# Wvlet OLTP engine: a log-as-database store with commit-time conflict checks

## Goals

- Serve many concurrent small writers with low commit latency: agent sandboxes, application metadata (flow runs, activity items), and key lookups over CDP tables. The current stores don't fit them:
  - L-Store is a log of catalog batches on object storage, at 159 ms p50 per commit on S3 Standard.
  - Iceberg copy-on-write rewrites whole files for an update.
- Keep analytics where they are. L-Store stays the catalog and the analytical store, and the engine and distributed engine run OLAP. The OLTP engine is a separate front-end store, and L-Store subscribes to its changes in batches.
- Prove the concurrency, recovery, and replication rules in Lean before the code depends on them, and replay the model's traces against the code, as the L-Store catalog does.

## Background

- The direction was chosen on 2026-12-12 after a survey of Aurora, Aurora DSQL, Neon/Lakebase, Socrates, SlateDB, FoundationDB, TiFlash, Snowflake Unistore, and SQLite-shaped systems. That survey had first recommended keyed tables inside the L-Store log. The user chose a separate OLTP store fed into L-Store instead, the TiFlash, Unistore, and LTAP pattern.
- Commits never wait on an object-store put. The log is the commit point on a fast replicated tier (Socrates' "landing zone"), and object storage holds only the sorted files built from it.
- Lock-free transactions with conflict checks at commit are what FoundationDB and Aurora DSQL use. Transactions read a snapshot at a read version without locks. A sequencer orders commits, and resolvers that each own a key range reject a transaction whose reads (SSI) or writes (SI) another transaction changed since its read version. There are no locks or lock waits, and a resolver's state can be rebuilt from the log.
- Wvlet already has the parts this reuses:
  - `uni` for object storage, RPC, and Arrow
  - L-Store's ideas of dense versions, put-if-absent fencing, followers, and roots
  - `FaultyLogStorage` and `MemoryObjectStore` for fault tests
  - Lean models with conformance traces (`design/formal-verification.md`)

## Design

Lane: Standard, already approved. The user set this direction on 2026-12-12 and allowed auto-merge for the M1–M7 chain.

### Roles

- **OLTP engine** (new): the system of record for keyed tables with high write concurrency.
- **L-Store**: the catalog and the analytical store. Its mirrored tables are copies of OLTP tables at a version.
- **Engine and distributed engine**: OLAP over L-Store. For fresh reads they also merge the OLTP changes after the mirror's version (the LTAP read).

### OLTP engine

- **Module and package.** `wvlet-oltp`, package `wvlet.lang.oltp`, a cross-built project like `wvlet-lstore`. It depends only on uni (through `api`, as `wvlet-lstore` does), not on wvlet-lang or the engine, so it could move to uni later. (2026-12-13: the M3 mirror and the M7 PostgreSQL front end were folded into this module, which now depends on the engine; the engine must not depend on it.)
- **Transactions.**
  - A transaction gets a read version and reads a snapshot at that version from a replica or a storage server.
  - It buffers its writes, and on commit it sends its read set (key ranges), its write set (keys with new values, or deletes), and its isolation level.
- **Commit.**
  - The sequencer assigns each committed transaction the next version. Versions are dense (1, 2, 3, …), one per committed transaction. A group commit writes several consecutive versions in one log append.
  - Each key-range resolver checks the part of the transaction in its range against the writes it has recorded:
    - **SSI** rejects a transaction when a key in its read set was written after its read version. Blind writes don't conflict, as in FoundationDB.
    - **SI** rejects a transaction when a key in its write set was written after its read version (first committer wins).
  - A transaction commits only if every resolver accepts it. A resolver records the writes of committed transactions only, so splitting the key space among resolvers decides exactly as one resolver would.
  - Resolvers keep writes only for a window of recent versions. A transaction whose read version is older than the window is rejected as too old.
- **Durability.** A commit is acknowledged once a quorum of the log tier holds it: 3 nodes, `fsync`, and group commit. It never waits on S3.
- **Recovery.**
  - Each writer (sequencer plus log writer) holds an epoch. A new writer takes the next epoch by CAS on an object-store file, then seals a quorum of log nodes.
  - A sealed node rejects appends from older epochs.
  - The new epoch starts from the most up-to-date log among the sealed quorum: highest epoch first, then longest.
- **Storage.**
  - Storage servers replay the log into an LSM keyed by (key, version) on object storage.
  - Secondary index entries are rows of a hidden keyed range, written in the same write set as the row.
  - Old versions are dropped below the oldest read version still in use.
- **Client replicas.** Clients follow the log tail, fetch sorted files lazily, and read locally at a version. Their writes go through the same commit path.

### Batch subscription into L-Store

- Each batch applies whole OLTP transactions up to a cut version V. L-Store's one log per database turns the batch into one commit for all mirrored tables.
- The commit records V in its `reads` map (for example `"oltp:<db id>": V`). That makes a retry idempotent, and resuming the subscription becomes a lookup.
- The subscriber is the only writer of mirrored tables; L-Store users read them but never write them.
- The subscriber's last applied V pins the OLTP log's truncation.
- Updates and deletes become L-Store keyed rewrites for now. Merge-on-read deletes may become a later L-Store format feature.
- The same change feed can drive incremental models (`design/incremental.md`, change source).

### Milestones

Each milestone is a PR chain with its own work item. Benchmarks are recorded without targets, as L-Store did.

| | Milestone | Done when |
| --- | --- | --- |
| M1 | Single-process prototype: sequencer, one or more resolvers, an in-memory log with group commit, LSM apply, and one client replica | YCSB-A and TPC-C NewOrder/Payment with N clients report commits/s, p99 latency, and replica lag against Postgres; the conformance test replays the M2 traces |
| M2 | Lean models (`formal/WvletFormal/Oltp/`) | The proofs below build with `--wfail`, and `lake exe oltp-traces` writes the fixture |
| M3 | Batch subscription into L-Store | A Lean model shows that the mirror at V equals the OLTP snapshot at V, and a retry of a batch is a no-op |
| M4 | Replicated log tier: 3 nodes, `fsync`, group commit, epoch fencing by object-store CAS | The conformance test replays the epoch traces against the log tier, and fault tests kill the writer and nodes |
| M5 | Client replicas (log tail plus lazily fetched files) and read-your-writes | A replica reads at a version without the full database, and a client sees its own commits |
| M6 | Deterministic simulation harness | A seeded simulator runs sequencer, resolvers, log nodes, storage, and clients over faulty storage, and checks the Lean invariants |
| M7 | PostgreSQL wire front end (optional) | Only if drivers or agents need it |

### What the Lean models prove (M2)

- **Commit order** (`Commit.lean`):
  - When every committed transaction is SSI, the history equals running the committed transactions one at a time in version order, each reading the state at the version before its own. This holds for transactions that compute their writes from what they read.
  - Under SI, two committed transactions that write a common key never overlap: the later one's read version is at or after the earlier one's version.
  - Under SI, a transaction that reads only keys it also writes runs as if serial.
  - Splitting the key space among any number of resolvers decides the same as one resolver.
  - A resolver that keeps only a window of writes decides the same as full history for every read version inside the window.
- **Recovery epochs** (`Epoch.lean`):
  - The model covers any interleaving of epoch starts, seals, appends, deliveries, acks, and recoveries, over N nodes and any quorum system whose quorums intersect (majority of 3 is one instance).
  - A prefix acknowledged in epoch e is contained in the log of every later epoch, so no acknowledged commit is lost.
  - A node sealed by a later epoch rejects every append of an earlier one. A fenced writer can only acknowledge entries that the new epoch already holds, so it never commits anything new.
- **Reads at a version** (`Replica.lean`):
  - A replica's versioned store, built from the log in order and read at V, equals the state after the log prefix 1..V, as long as V is at most what the replica has applied.
  - Dropping versions shadowed at or below a GC horizon h keeps every read at V ≥ h.
- **Secondary index** (`Index.lean`):
  - Transactions maintain the index in their own write set, under SI or SSI.
  - At every version, an index entry `(v, pk)` exists exactly when row `pk` exists with indexed value `v`, which includes index ⊆ table.

### Conformance traces

`cd formal && lake exe oltp-traces` writes `wvlet-oltp/.jvm/src/test/resources/wvlet/lang/oltp/oltp-traces.json`. The M1 conformance test replays `commits` and `index`, the M4 log tier replays `epochs`, and the Formal workflow fails when the fixture is stale. Keys, values, and versions are natural numbers.

Every case has a `name`. Rejected transactions take no version, so versions stay dense.

- `commits`: cases that submit transactions in order to an empty store.
  - `txns`: each gives `iso` (`"si"` or `"ssi"`), `readVersion`, `reads` (ranges `[lo, hi]` holding the keys k with lo ≤ k < hi; a point read is `[k, k + 1]`), and `writes` (`[k, v]`, or `[k, null]` for a delete, applied in order).
  - `window`: `null`, or the number of recent versions the resolvers keep. A transaction whose read version is below the latest version minus the window is rejected, and so is one whose read version is past the latest version.
  - Expected: `results`, one `{"accepted": bool, "version": n or null}` per transaction, and `states`, the sorted `[k, v]` pairs of a read at every version from 0 to the last.
  - The test runs each case with 1, 2, and 3 resolvers, and reads every version on the replica too.
- `index`: cases whose transactions are row operations on one table with one index on its column `col`.
  - `txns`: each gives `iso`, `readVersion`, and `ops`, each `{"upsert": [pk, col, payload]}` or `{"delete": pk}`, applied in order. A transaction reads the rows it changes and writes each row with its index entries.
  - Expected: `results` as above, and `versions`, one `{"table": [[pk, col, payload], …], "index": [[col, pk], …]}` per version from 0, sorted.
- `epochs`: runs over 3 log nodes (0, 1, 2) with majority quorums. Epoch 0 is the first writer and starts with the empty log; nodes start at epoch 0 with the empty log.
  - `steps`: `{"start": e}` (take epoch e by CAS; it must be the next one), `{"seal": [e, node]}`, `{"recover": [e, [node, …]]}` (start epoch e from the most up-to-date seal reply of those nodes), `{"append": [e, [entry, …]]}`, `{"deliver": [e, node, length]}` (send the first `length` entries of epoch e's log), and `{"ack": [e, length, [node, …]]}`. Entries are numbers.
  - Rules (`Epoch.step`):
    - `seal` applies only to a started epoch that has not recovered, on a node whose promise is at most e; the node then promises e.
    - `recover` needs a quorum whose every node replied to e's seal.
    - `deliver` applies when epoch e has a log, the length is between e's base length and its log length, the node's promise is at most e, and the log is newer than the node's: a later epoch, or a strictly longer log of the same epoch. The node then promises e and replaces its log; a late, duplicate, or shorter delivery does not apply.
    - `ack` applies when every node of a quorum ever took a log of epoch e at least `length` long, even if it has moved on since.
  - Expected: `results`, one `{"applied": bool}` per step, with `"log"` for an applied recovery; `nodes`, each node's `promised`, `epoch`, and `log` at the end; and `logs`, `[e, log]` for every epoch's writer that has a log.

- `replicas`: a client replica over a log of write sets (`log`, versions 1, 2, …) that starts from the checkpoint `[F, h]`: the versions 1..F compacted at horizon h.
  - `steps`: `{"tail": [first, last]}` (a batch of the log's versions first..last), `{"switch": [F, h]}` (a newer checkpoint), `{"read": [v, k]}`, and `{"readSince": [t, k]}` (wait for token t, then read at the applied version).
  - Rules (`Replica.rstep`): a batch applies when first is at most the applied version plus 1, and takes only its versions after the applied one; a switch applies when F is not older than the current checkpoint, and keeps the tail above F.
  - Expected: `results`, one per step: `{"applied": bool, "version": n}` (the applied version after it) for a batch or switch, and `{"value": n or null}`, `{"read": "expired"}` (below the horizon), or `{"read": "pending"}` (not applied yet) for a read.

## Alternatives and Why Not?

- **Keyed tables inside the L-Store log** (the survey's first recommendation): one log for OLTP and analytics, but every commit pays L-Store's commit path, and conflict checks would be serialized through the catalog committer.
- **Embedding Postgres or SQLite**: a second data format and a forking server (Postgres), or one writer per file (SQLite). Neither matches lock-free concurrent writers.
- **Locks with two-phase commit**: lock waits and deadlocks under contention, and the lock state would also need recovery. Checks at commit keep the resolvers stateless enough to rebuild.

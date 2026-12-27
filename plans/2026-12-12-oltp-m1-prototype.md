# OLTP M1: single-process prototype

## Goals

- Answer the question the OLTP direction raises first: can a log-as-database store with lock-free transactions, group commit, and an LSM keyed by (key, version) sustain high concurrent write throughput in one process?
- Ship it as small PRs. The parts that don't depend on the M2 Lean model come first; the commit-time conflict checks, secondary indexes, and the client replica follow once M2's model of the commit check merges.
- Record commits/s, p99 latency, and replica lag under YCSB-A and TPC-C NewOrder/Payment against Postgres, with no targets.

## Background

- Direction: the goal `wvlet-oltp-engine` and its survey note ("Revised direction", 2026-12-12). The OLTP engine is a separate store; L-Store later subscribes to its log in batches (M3).
- The engine plan `plans/2026-12-12-oltp-engine.md` fixes the module (`wvlet-oltp`, a cross-built project depending only on `api`), the package (`wvlet.lang.oltp`), dense versions (one per committed transaction), and the conformance trace format M1 must replay.
- Repo rule: a Lean model comes before protocol code. M2's models under `formal/WvletFormal/Oltp/` are not on main yet.
- L-Store is the model to copy in layout: a module that depends only on `wvlet-api` (uni plus `StatusCode`) and never on `wvlet-lang`.
- Benchmarks run only on the DGX Sparks under the bench lock; this PR adds the harness, not numbers.

## Design

Lane: **Standard** (a new module with its own on-disk log format). The direction is pre-approved by the work item and the launch prompt, which also authorizes auto-merge for this chain.

- **PR plan for M1.**
  1. This PR: module, key-value API, versions, group-commit log (in memory and a local fsync segment log), LSM apply and reads at a version, and the benchmark harness.
  2. After M2's model merges: the resolver (SI, then SSI) with a conformance test against the model's traces.
  3. Then: secondary-index entries in the same write set, and one client replica that follows the log tail, with read-your-writes by waiting for a version.
- **Module.** `wvlet-oltp` as a cross project with only the JVM platform for now (threads, `FileChannel.force`), so the M2 fixture path `wvlet-oltp/.jvm/src/test/resources` already fits. Not published. Native and JS come when the design settles.
- **API.**
  - `begin()` takes a snapshot at the latest applied version. A transaction offers `get`, `scan(from, until)`, `put`, `delete`, and `commit()`.
  - Keys and values are byte strings ordered as unsigned bytes. Tables and indexes are key prefixes, encoded by the caller (the TPC-C harness has its own encoding).
  - A transaction records its read set (points and ranges) and its write set; buffered writes are visible to its own reads.
  - `commit()` hands both sets to a `CommitCheck`. This PR ships only an accept-all check, so concurrent writers get last-writer-wins. PR 2 replaces it with the resolver; nothing else changes.
- **Sequencer and group commit.**
  - One commit thread drains a queue of pending commits, asks the check about each in order, assigns consecutive versions to the accepted ones, writes them as one log batch, syncs once, applies them to the memtable, and then completes every waiter.
  - A commit is acknowledged only after the sync and the apply, so a client always reads its own committed writes.
- **Log.**
  - One record per transaction: version, then its writes, framed with a length and a CRC32.
  - In-memory log for tests and for measuring the commit path without disk; local segment log that appends to files, rolls them at a size, and calls `force` once per group.
  - Recovery reads the segments in order and stops at the first torn or corrupt record, then truncates it. Replay rebuilds the memtable.
- **LSM keyed by (key, version).**
  - Memtable: a concurrent sorted map from (key, version descending) to a value or a tombstone.
  - When it passes a size threshold, it freezes and a background thread writes it as an immutable sorted run: a local file of entries in (key, version) order with a CRC, listed by a manifest. The prototype reads a run whole into memory; lazy reads through a sparse index come with object storage. A run is published together with the log position it covers, so log segments before it can be dropped.
  - A read at version v takes, for each key, the newest entry with version ≤ v across the memtable and the runs, newest first. Point reads stop at the first hit.
  - Compaction merges runs and drops versions older than the oldest open snapshot, keeping the newest one below it. Object storage for runs comes later through uni.
- **Benchmark harness** (test scope, `Test/runMain`).
  - Targets: the prototype (memory log or fsync log) and Postgres over JDBC at REPEATABLE READ (SI), set by a JDBC URL. Postgres holds the same keys in one table `kv(k bytea primary key, v bytea)`, so both run the same key-value transactions.
  - Workloads: YCSB-A (50% reads, 50% updates, zipfian) and TPC-C NewOrder and Payment on a scaled-down warehouse count.
  - N client threads for a fixed duration; reports commits/s, aborts, and p50/p99 commit latency. Replica lag joins when the replica lands.
- **Tests.** Encoding and ordering of keys, reads at a version across memtable and runs, log framing and torn-tail recovery, restart from the segment log, group commit under concurrent writers, and the harness on a tiny scale.

## Alternatives and Why Not?

- Build on L-Store's log as the commit log: the revised direction makes the OLTP engine a separate store whose commit point is a fast replicated log tier, not object-store puts.
- Cross-build JVM, Native, and JS now: the prototype's value is measuring the commit path; Scala.js has no threads, and the API may still change after M2.
- Land the resolver now with an ad hoc check: it would be protocol code ahead of its Lean model, which the repo rules forbid.

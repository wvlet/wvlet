# OLTP M6: a deterministic simulation harness

## Goals

- Find the bugs that unit and fault tests miss: interleavings of writer failover, node crashes, lost and delayed messages, and concurrent transactions that only show up together.
- Run the real OLTP components (`LogNode`, `SegmentCommitLog`, `EpochWriter`, `LogArchive`, `Resolver`, `LsmStore`, `Transaction`, `IndexedTable`) under a seeded scheduler, so a failing run replays exactly from its seed.
- Check the properties the Lean models prove (`formal/WvletFormal/Oltp/`) on every simulated run, not only on the fixed traces of the conformance tests.

## Background

- The parent plan (`plans/2026-12-12-oltp-engine.md`) names M6 as the FoundationDB / TigerBeetle VOPR-style harness; the user approved the M1–M7 direction and auto-merge on 2026-12-12.
- `OltpStore` and `ReplicatedCommitLog` run on threads (sequencer, one sender per node, flush), so they can't be scheduled deterministically. Their building blocks are synchronous and can: `EpochWriter` mirrors `Epoch.step`, `LogNode` is a synchronous state machine over files, and `Resolver` is a pure check.
- Files go through uni's global `FileSystem` object, which has no per-instance hook. `LogNode` and `SegmentCommitLog` are the only code whose crash behaviour matters for the log tier.
- M4's fault tests use `LogNodeClient` wrappers and `MemoryObjectStore`; L-Store's `FaultyLogStorage` is the seeded fault-plan precedent.
- Live parallel sessions: M3 edits `Traces.lean` and the trace fixture, M5 edits `Replica`. The simulator must not touch those.

## Design

Lane: Standard, pre-approved by the parent plan (M6) and the user's M1–M7 authorization; no always-gate area is touched (the storage seam is test-facing, and no stored format changes).

- **One thread, simulated time.** A seeded event queue orders every message delivery, timer, crash, and restart; time and randomness come only from the seed, so the same seed gives the same history. Ordering never depends on hash iteration.
- **Real components, simulated environment.** The simulator lives in `wvlet-oltp`'s shared test sources, so it builds and runs on the JVM and on Scala Native.
  - Log nodes are real `LogNode`s, each over its own in-memory faulty filesystem.
  - Writers are real `EpochWriter`s, with epochs claimed in a `LogArchive` over `MemoryObjectStore`.
  - A sequencer per epoch checks commits with a real `Resolver`.
  - Clients run real `Transaction`s over an `IndexedTable`, reading snapshots from appliers and replicas, which are `LsmStore`s that follow the acknowledged log.
  - The simulator re-implements only the thread orchestration of `OltpStore` and `ReplicatedCommitLog`: group commit, quorum waiting, and failover.
- **Two small seams in main code, behaviour unchanged.**
  - `LogNode` and `SegmentCommitLog` take a uni `FileSystemBase`, defaulting to `FileSystem`.
  - `EpochWriter` splits a seal or delivery into "the message to send" and "record the node's answer", so an answer can arrive later over the simulated network. The existing synchronous methods stay as their composition.
- **Faults.**
  - Network: drops, delays (which reorder messages), RPC timeouts with late answers, and partitions that heal.
  - Storage: unsynced data lost on a crash, torn writes of the unsynced tail, unsynced renames and creates lost, and crashes at any write.
  - Processes: crashed and restarted log nodes; the writer killed or merely partitioned while a new writer takes the next epoch, so two writers race.
- **Invariants checked on every run.**
  - Lean trace agreement: every epoch step the code takes (start, seal, recover, deliver, ack) is replayed on a Scala transcription of `Epoch.step`. It must apply exactly when the model's does, and the nodes' state must match the model's, including after a crash mid-step (the node must end in the state before or after the step).
  - No acknowledged commit lost: every prefix a client saw acknowledged is a prefix of every later epoch's log, and appliers never disagree on a version.
  - Serializability: each committed SSI transaction read, at its read version, what it would read at the version before its own. Each committed transaction also passes `Commit.accept` against the final log, and the bank-transfer workload keeps its total.
  - Index ⊆ table: at the end, and at sampled versions, the index entries are exactly the rows' indexed values.
  - Replay determinism: each CI seed runs twice and must produce the same history digest.
- **Reproducing and sweeping.**
  - A failure message names the seed and the exact command: `OLTP_SIM_SEEDS=<seed> ./sbt "oltpJVM/testOnly *OltpSimulationTest"`. It uses an environment variable because system properties don't reach the forked test JVM.
  - CI runs a fixed set of seeds in seconds.
  - A `runMain` entry point sweeps seed ranges; a script runs long sweeps on the DGX Sparks under `flock ~/wvlet-bench.lock`.
- **PR split.**
  - #3138: three log-tier bugs the first runs found (an unsynced first log folder, overlapping archive segments, a truncate that mixed two epochs' logs), with the file-system seam and `SimFileSystem`.
  - PR 2: the `EpochWriter` seam, the event loop, and the log tier (nodes, writers, failover) with Epoch-model agreement, no-lost-ack, determinism, and the bugs' seeds as regressions.
  - PR 3: sequencer, resolvers, clients, appliers, and replicas with the serializability and index invariants.
  - PR 4: the Sparks sweep script and the `design/` page updates.
  - Bugs the simulator finds in merged code get their own fix PR with a regression seed.

## Alternatives and Why Not?

- Run the threaded `OltpStore` with random sleeps (Jepsen-style): runs don't replay from a seed, and they are slow.
- Simulate log nodes with a model instead of `LogNode`: it would never find a crash-atomicity bug in the real file handling.
- Add a pluggable backend to uni's global `FileSystem`: it would change every caller process-wide and need a uni release. Passing a `FileSystemBase` instance is local.
- Generate traces for Lean to check offline: it is slower to iterate on, and the Scala transcription of `Epoch.step` is small. Exporting runs into the fixture format can come later.

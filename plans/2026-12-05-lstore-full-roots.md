# L-Store full roots, bounded open, and log truncation (reliability phase 5)

Phase 5 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md). It revisits [2026-12-04-lstore-stats-compaction.md](2026-12-04-lstore-stats-compaction.md), whose roots hold only statistics, and extends the retention floor of [2026-12-05-lstore-expiry.md](2026-12-05-lstore-expiry.md) and [2026-12-05-lstore-gc-and-undrop.md](2026-12-05-lstore-gc-and-undrop.md) from data files to the log.

## Goals

- Opening a database costs its retained state plus the commits since the last root, not a replay of its whole history. Before truncation (PR 1) a root still holds every row version and every commit, so open avoids decoding and validating the log but loads all of history; after truncation (PR 2) a root holds only what retained versions read.
- Catching up reads the tail with one listing and parallel reads, not one GET per seq (and one failed GET at the end).
- Log records below the retention floor are deleted, so `log/` stops growing with every commit, without changing a read at any retained version.
- An older build never misreads a truncated log as a shorter one.

## Background

- Today `LogCatalog.open` adopts the latest root (statistics of covered files only) and then replays every batch from seq 1. `Follower.catchUp` GETs `log/<n>` until one is missing.
- The stats-compaction plan kept file identity in memory from replay so a node with a root and one without check liveness alike during replay (`CatalogApplier` throws if a committed retire names a file that isn't live). A root that holds every relation, file identity included, gives the same state as replay at its seq, so this concern goes away: both nodes hold equal relations.
- `CatalogRelations` holds 10 `LogRelation`s (names, tables, columns, partitions, partition sets, tombstones, set tombstones, changes, snapshots, commits), each a map from key to row versions with `added_seq` / `removed_seq`. The applier also keeps derived counters: the protocol revision seen, retired bytes, inline bytes.
- Replay re-validates every committed operation and throws if one fails. `CloneTable`, `CreateSnapshot`, and restore read `past(seq)`, so every node must still hold what a committed operation read at that seq, or replay from one root fails where replay from another passes.
- Retention (phase 2) records per-branch floors, with per-table overrides that can be lower, in `retention/<n>.json`, outside the log. A version below the floor and not named by a snapshot fails with `VERSION_EXPIRED`; reads at retained versions must not change.
- A branch reads its parent's `log/<seq>` up to `fork_seq`, and may adopt a parent root at or below the fork.
- The spec ([design/lstore-format.md](../design/lstore-format.md)) says root formats need no feature, because a reader that skips a root replays the full log. A truncated log breaks that: a build that doesn't know truncation would find no `log/1` and open an empty catalog.
- Phase 4 (Parquet field ids) and `restore table` (#2872) are in flight; whichever lands second rebases. Restore adds no relation of its own (it commits ordinary operations), so it doesn't change the segment list.

## Design

Lane: Standard, with the direction given in the launch prompt (pre-approved transcription; merge authorized for the L-Store reliability chain on 2026-12-05). It changes the storage format and deletes log records, so the safety rules below are the review focus.

User flow:

- Nothing changes for queries. Opening a long-lived database gets faster once a root exists; roots are written as today (automatic compaction after writes, `LogCatalog.compact`).
- `call expire()` and automatic expiry also truncate the log: they commit a horizon at or below every floor, write a root if none is at or above it, and delete batches below the horizon that are older than the grace period. The result row adds `log_batches_deleted`. `show versions` keeps marking versions below the floor `expired`.
- The first truncation adds the `log_truncation` reader feature to `catalog.json`; builds without phase 5 then refuse to open the database with `UNSUPPORTED_LOG_FORMAT` instead of reading a partial log. There is no way back other than keeping the log (no truncation happens unless expiry runs).
- The horizon commit appears in `show versions` and `system.commits` with kind `horizon`; it changes no table.
- `wvlet catalog check` compares every root with replay of the retained log, and reports a truncated log with no usable root at or above its horizon.

Decisions, full roots (PR 1):

- **Root payload format 3** holds every relation as of its seq, plus the applier's counters (protocol revision, retired bytes). A root is still `root/<seq>`, put-if-absent, CRC-checked, and records the state hash.
- **Files**: each table's file entries (path, rows, bytes, schema version, CRC, added and removed seqs) and removal rows go into a per-table segment, reused while the table's files don't change; statistics stay in the root partition sets, so the Parquet schema of root sets is unchanged.
- **Other relations** go into segment files `segments/<seq>-<ulid>.seg`, shared by branches like partition sets, each a CRC-checked MessagePack list of row versions `[key, added_seq, removed_seq, row]`. The small relations share one segment per root; `commits` is split into append-only chunks by seq range that later roots reuse, so a root doesn't rewrite the whole commit history.
- **History kept in a root**: every row version and every commit, with no pruning, until a horizon exists (PR 2). The floor lives outside the log, so pruning by it would make replay validation of a later `CloneTable` depend on which root a node adopted.
- **Adoption**: open = latest valid format-3 root + replay of the tail. A node adopts a root before validating commits on top of it, so replay validation and commit conditions read the same relations on every node. Format 1 and 2 roots (statistics only) keep working as today and still need the full log.
- **Cost before truncation**: open loads every row version and commit, so it grows with history (no decoding or validating of batches, though). PR 1 measures it.
- **In memory**: PR 1 loads every row version of the root into the same relations replay builds, so every read path is unchanged. The PR measures memory; if covered file rows dominate, PR 3 replaces them with a liveness index (file id, seqs, bytes per table) and reads paths and statistics from the root sets on demand.
- **Tail reads**: `Follower.catchUp` lists `log/` after its applied seq and reads the listed batches in parallel (JVM; sequential on JS and Native), applying them in seq order. A gap in the listing means truncation: the follower adopts a root at or past the gap, or fails with a clear error.
- **Validation**: a root that fails its CRC or names a missing segment or set is ignored; open falls back to an older root or the log. `check` replays from the oldest usable root (or seq 1) and compares every later root's state hash with the replayed state at its seq.
- **Garbage collection** treats `segments/` like root partition sets: a segment no kept root names is garbage after the grace period.
- **Format feature**: none for format 3 roots, per the spec: a build that doesn't know them skips them and replays the complete log.

Decisions, log truncation (PR 2):

- **Horizon in the log**: truncation first commits a `SetHorizon(H)` operation (new tag 13, so `log_truncation` is a reader feature). Every node reads the same horizon at every seq, which makes pruning and validation node-independent.
- **H** ≤ the branch floor, every table floor of the branch, and, for each live child branch, its `fork_seq` and its own floor (a child forked at `F` reads its parent's versions up to `F` and may retain older ones than the parent). H never moves back.
- **Commit rule**: an operation that reads `past(seq)` (`CloneTable`, `CreateSnapshot`, restore) at `seq < H` is rejected unless `seq` is a snapshot's version. Statement checks already fail with `VERSION_EXPIRED` there; the rule closes the race with a floor that moves after the check.
- **Roots prune** row versions and commits that no read at or above the horizon in effect at their seq sees, keeping versions visible at snapshot seqs (`WvletFormal/LogCatalog/FullRoots.lean`, `keep`). Roots stay proportional to the retained state.
- **Deletion**: batches below H are deleted only when a validated format-3 root at or above H exists, and only batches older than the orphan grace period (3 days). `log/H` and every later batch stay, so the log is never empty and a listing always shows the oldest kept seq.
- **Writer check**: catch-up lists `log/` after its applied seq; a first listed seq above `applied + 1` is a gap, and the node adopts a root at or past it before validating anything (or fails). Because `log/H` stays and only batches older than the grace period go, a writer that listed within that period can't take a deleted seq. A deleted seq is never taken again.
- **Idempotency**: commits below H are pruned, so a retry of a transaction whose outcome is unknown must happen before its version falls below the horizon (at least the retention window, 7 days by default). Documented as a limit.
- **Old processes**: a process of a build without phase 5 that stays open and idle past the grace period after the first truncation could still GET a missing `log/<n>` and put it. Documented: upgrade every process, or restart long-lived ones, before the first truncation. The `log_truncation` feature stops old builds from opening the database again.
- **Branches**: a child adopts its parent's root at or below its fork and replays the rest. Garbage collection keeps, besides today's roots, the newest root at or above H on each branch and, for each live child, the parent's newest root at or below its fork.
- **`check`**: seqs are dense from H, every root at or above H matches replay from the oldest one, and no file a retained version reads is missing.

Lean first (in PR 1, extended in PR 2):

- Extend `WvletFormal/LogCatalog/Roots.lean` with a root that holds every relation's retained row versions at S: adopting it and replaying the tail gives the same reads as full replay at every retained version N (N ≥ floor, or a snapshot's seq), before or after S.
- Truncation: with a root at S pruned below a floor `f ≤ S`, the batches up to S are never read, so deleting them changes no retained read (`read_truncated`); a root pruned under an earlier floor still serves a later one (`read_root_tail_later_floor`); a child forked at `F` with a parent root at `S ≤ F` reads the same (`read_branch_fork`). These are proved in `FullRoots.lean` already; PR 2 adds the horizon commit rule to `Commit.lean`.
- Regenerate the fixture and run `LogCatalogConformanceTest` with a root and a truncated prefix at every S.

Tests and measurements:

- A `LogStoreModelTest`-style random run of commits, roots, expiry, and truncation compares reads at every retained version from the log alone, from each root, and after truncation; branches and snapshots included.
- Golden databases: `format-1-full-root` (a format-3 root over a complete log) in PR 1, `format-1-truncated` (feature listed, prefix deleted) in PR 2.
- Measure open time, catch-up time, and heap after open for 1,000 / 10,000 / 100,000 commits, without a root, with a root, and after truncation; record the numbers in the PRs, no targets.

Docs: update `design/lstore-format.md` (root format 3, segments, `log_truncation`, dense-from-the-point rule), `design/engine.md` (L-Store), and the website L-Store page. `for-ai-agents.md` and the bundled skill change only if `call expire()`'s result columns are documented there.

## Alternatives and Why Not?

- **Keep file identity replayed and add segments only for the other relations**: open would still replay every `AddFiles`, which is most of the log.
- **One snapshot file per root with everything inline**: simple, but rewrites the whole commit history and every table's files on each root.
- **Truncate with no grace period, relying on the floor alone**: a writer that read the log just before truncation could put a deleted seq and fork history.
- **Prune roots by the floor in `retention/`**: the floor is outside the log, so nodes adopting different roots would validate a later clone differently.
- **Marker files at deleted seqs** (protects idle old processes): `log/` would keep one object per commit forever.
- **Keep every commit for idempotency**: open would grow with history forever.
- **Gate format 3 roots as a feature too**: blocks older builds for no reason while the log is complete; only truncation makes old reads wrong.
- **Liveness index in PR 1**: every read path that lists files would change at once; measure the eager load first.

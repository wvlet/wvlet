# L-Store retention and file expiry (reliability phase 2)

Phase 2 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md). It is two PRs: this one (Lean model, retention policy, floor, `expire`, automatic expiry) and a follow-up for orphan removal (`remove_orphans`, staging, dropped branches, superseded roots).

## Goals

- ETL pipelines that recreate derived tables on every run (`save to`, drop and re-create) keep only the copies of a retention window on disk, not one copy per run.
- Expiry never changes a read at a retained version and never deletes a file a retained version references, across clones, branches, partition sets, and roots. Lean checks this.
- A read below the retained range fails with a clear `VERSION_EXPIRED` instead of a missing file.

## Background

- Every `save to` stages `RetireAll` + `AddFiles`, so the previous files stay in `data/` forever; nothing deletes data files today.
- The catalog keeps each file row's `added_seq` / `removed_seq`, and `system.commits` keeps each version's commit time, so the files a version reads can be computed without the files themselves.
- A clone reads its parent's files at its `forkSeq`, which can be older than any window. "Retired at or before the floor" alone would delete files a live clone still reads.
- A branch reads its parent's log up to `fork_seq` and shares `data/` and `partition_sets/`.
- `LogStorage` has put-if-absent, list, put, and delete, but no compare-and-replace on local folders.

## Design

Lane: Standard, with the direction given in the launch prompt (pre-approved transcription; merge authorized for this chain). It deletes user data, so the safety rules below are the review focus.

User flow:

- A pipeline runs `save to daily_sales` every hour. With the defaults (7 days, last 1 version), after a write retires more than a budget of bytes, the session expires by itself (toggle `log_catalog_expiry`, on), and storage stays at about 7 days of copies.
- An operator runs `call expire()` (or `call prod.expire()`) in a session, or `wvlet catalog expire ./prod` from a shell. One row comes back: per table, versions expired and files and bytes deleted, plus the new floor.
- `call set_retention(days: 30, versions: 5)` changes the database's policy; `call set_retention(table: 'events', days: 90)` overrides it for one table (a table property, so it is a commit). `days: 0` keeps only the last K versions.
- `show versions in t` marks versions below the floor `expired`. `from t at version 3` below the floor fails with `VERSION_EXPIRED`, naming the oldest version still readable.
- There is no undo: expired versions can't be read again. The window is the safety margin, and `create snapshot` or a branch keeps a version beyond it.

Decisions:

- **Retained versions of a branch**: every version at or above its floor, plus each named snapshot's version. The floor is the older of "first version committed within the window" and "the K-th latest version" (K counts the database's versions, or the table's own versions for a table override). The floor never moves back.
- **Kept files** = for each table, the files a read sees at its floor (inherited ones included) ∪ every file and partition set added after it ∪ a clone's inherited files when the clone was created after the floor ∪ the files at each snapshot. Kept sets are unioned over all branches, so a branch's fork point holds its parent's files without a special case. A file is deleted only when no branch keeps it; a partition set only when no retained version has its pointer live.
- **Floors are recorded before deleting.** The record holds the policy and, per branch, the floor and per-table floors that differ from it. It is written as `retention/<n>.json` with put-if-absent (the latest `n` wins, a lost race re-reads and retries), which is a compare-and-replace on every storage and needs no new `LogStorage` method. Older records stay (deleting one lets a writer holding a stale number re-create that slot below the latest); the orphan-removal PR prunes old ones.
- **Not a commit**: like roots, expiry changes no read at a retained version, so it stays out of the log and `show versions`. Log records are kept (truncation is phase 5).
- **Automatic expiry** after a write, behind the `log_catalog_expiry` toggle, when bytes retired since the last pass exceed 256 MB (`expiryBytes`); skipped inside transaction blocks and builds until they end, like compaction.
- **Pinned readers**: a reader holding a version that leaves the window can lose files; the follow-up's orphan grace period does not change that. Documented as the contract.
- **Lean first**: `WvletFormal/LogCatalog/Expiry.lean` over the partition-set model proves that every file visible at a retained version is kept, that a later floor keeps a subset of an earlier floor's set (so racing expirers are safe), and that a deleted pointer is never live at a retained version. The fixture adds the kept ids per floor for every partition-set run, and `LogCatalogConformanceTest` checks `LogCatalog`'s kept set against it.
- Tests: a `save to` loop keeps only the window's files; reads at every retained version equal those before expiry; `VERSION_EXPIRED` below the floor; a clone of an old version, a branch's fork, and a snapshot hold their files; `call expire()`, `set_retention`, and the CLI.

## Alternatives and Why Not?

- **Delete files retired at or before the floor**: deletes the files of a live clone forked from an old version.
- **A single `retention.json` replaced in place**: local folders have no atomic compare-and-replace; numbered put-if-absent records give the same semantics on every storage.
- **Expiry as a commit**: would conflict with writers and show in `show versions`.

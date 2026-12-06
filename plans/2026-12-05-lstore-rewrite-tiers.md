# L-Store phase 6, PR 2: bounded rewrite cost and expiry for small files

Phase 6 of [the L-Store reliability plan](2026-12-05-lstore-reliability.md), after [PR 1](2026-12-05-lstore-rewrite-files.md) (#2880, `rewrite_files`). This PR acts on the follow-ups PR 1 measured.

## Goals

- Automatic rewrites of a frequently appended table write O(N log N) bytes over N appends instead of O(N²).
- Retired small files are reclaimed without waiting for 256 MB of retired bytes.
- Expiry deletes thousands of data files in seconds, not tens of seconds.

## Background

- PR 1's measurement: every automatic rewrite re-merges the previous merged file with the new small ones. At 10,000 single-row appends, that left 21.7 MB of data files, against 3.4 MB without rewrites.
- Automatic expiry fires only after 256 MB of retired bytes, which tiny files never reach. An explicit `expireNow` took 36 s for 10,312 files, because expiry deletes data files one at a time, with an fsync each. #2881 added `LogStorage.deleteAll`, which syncs each folder once, for log batches.
- The catalog's retired bytes are stored in full roots. Only the change since the last expiry matters to the trigger.

## Design

Lane: Express. It changes only the automatic trigger's policy and the expiry path, with no format, syntax, or CLI change. The launch authorization for the L-Store chain covers merging.

- **Tiered automatic rewrite.** `RewriteOptions` gains `tiered`, which `rewriteIfDue` sets.
  - It merges only the newest run of small files: the newest two, then each older file while it's at most twice the run so far (and the target size allows it). A simulation picked 2: a strict "no larger" rule shrinks groups until the trigger fires on every append.
  - Only the newest run, because merged files take the rewrite's new ids: an unmerged file between two merged groups would move ahead of rows appended before it.
  - Each byte is rewritten a logarithmic number of times, and the trigger keeps live small files at 33 or fewer.
  - When the newest two files exceed the target size, it falls back to the plain grouping, so a due trigger always merges.
  - An explicit `call rewrite_files()` still merges everything, as before.
- **Expiry trigger counts files too.** A write expires once it retired more than `expiryBytes` (256 MB) or more than `expiryFiles` (1,000) data files since the last expiry.
  - The file count is kept in memory only, like the inline-bytes counter. It isn't stored in roots, so the format doesn't change.
- **Batched deletes.** Expiry deletes data files, then partition sets, with `deleteAll`. Files still go before the sets that list them.
- **Measurement.** Rerun `LogSmallAppendBench` on a Spark (1,000 and 10,000 appends, rewrites on and off). Record data bytes written, live files, automatic expiry runs, and expiry time in the PR and in `design/engine.md`. No targets.
- **Tests:**
  - the tiered grouping (logarithmic rewrite cost, the fallback, the target cap)
  - the file-count expiry trigger
  - expiry still deleting files before sets
- **Docs:** `design/engine.md` (L-Store rewrite and expiry triggers) and the website L-Store page's note on automatic rewrite and expiry.

## Alternatives and Why Not?

- Tier by size classes (powers of 4) across the whole table: merges files that aren't neighbors in id order, which breaks append order for unsorted tables.
- Store a retired file count in roots: a format change for a counter only the change since the last expiry needs.
- Expire on every rewrite: an expiry pass lists the database, and most rewrites retire files still inside the retention window.

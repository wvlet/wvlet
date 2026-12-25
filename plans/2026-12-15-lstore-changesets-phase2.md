# L-Store changesets, phase 2: delete files in `changes()`

Phase 2 of [2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md) (phase 1: [2026-12-14-lstore-changesets-phase1.md](2026-12-14-lstore-changesets-phase1.md), #3273, #3315, #3320). The parent plan holds the full design; this note records what phase 2 settles.

## Goals

- `changes(t, from: a)` reads tables with delete files: keyed upserts, merge-on-read deletes, and OLTP mirror cuts, which fail with `NOT_IMPLEMENTED` today.
- Incremental models read the net form of `changes` instead of `LogWarehouse.fileChanges`, so a model over a mirrored or upserted table refreshes incrementally instead of `full (… has delete files)`.

## Background

- A delete file (`AddDeletes`) hides the rows of a data file dated before it (`PartitionRow.sinceOf(f) < d.seq`) whose key columns equal one of its keys. Readers apply it per data file, pruned by key statistics (`LogDeletes.applying`, `lstore_delete_pruning`).
- A delete file leaves after a `RetireFiles`, a `RetireAll`, or a `RewriteFiles` that applied it. The committer accepts the rewrite only when no live data file is still dated before it (`stillHiding`, `Mirror.appliedB`); a plain `RetireFiles` of a delete file has no such check, so it can un-hide rows.
- A compaction's output holds the rows its sources showed at its base and is dated so later delete files still apply to it (`compact_visible`, `later_delete_applies`).
- Phase 1's `txFiles` walks each transaction against the files the earlier transactions of its batch left, and skips a `RewriteFiles` and the add it names. It doesn't track delete files or the `since` a rewrite stamps on its output, so phase 2 extends it to do both as the committer does.
- L-Store's own writers retire delete files only through a `RewriteFiles` that applied them. A plain `RetireFiles` of a delete file is legal in the format but unchecked: it can un-hide rows, and a compaction that read before it still commits and drops those rows (`Mirror.Compat`'s last clause isn't checked). `DeleteFiles.lean` models a delete-file retire only under `appliedB`, so the model and the committer disagree here.

## Design

Lane: Standard — new behaviour of `changes()` and of incremental refresh. The launch prompt carries the approved parent plan, so work proceeds; merging waits for the user's approval.

- **One rule for every case.** A transaction's change is the visible rows after it minus those before it, split three ways:
  - retired data files: their rows visible under the delete files live before the transaction, as deletes;
  - added data files: their rows visible under the delete files live after it, as inserts;
  - data files live on both sides whose applying delete files changed: rows hidden after but not before are deletes (an `AddDeletes`), rows hidden before but not after are inserts (a retired delete file).
- This one rule gives each row of the parent plan's table: `AddDeletes` as key-matched deletes of older rows not already hidden, retired delete files as inserts of the rows they un-hide, and nothing for a `RewriteFiles` that applied delete files.
- **Compactions still contribute nothing.** A `RewriteFiles` and the add it names are skipped as in phase 1. Its output counts as a file live on both sides, so a delete file added in the same transaction still shows as deletes. This holds when the compaction's output shows its sources' rows under the delete files live before it (`compact_visible`, under `Compat`); see the open question on plain delete-file retires.
- **Cost.** Only files whose applying delete set changed are read for the third part, and the same key-statistics pruning as reads decides "applying", so an OLTP mirror cut reads only the files its keys overlap. A transaction with both deletes and inserts is held in memory to consolidate, as in phase 1.
- **Updates.** With no `key:` and no single declared key, a transaction that adds delete files pairs by their key columns, so an upsert reads as `update_before` / `update_after`. When its delete files have different key columns, nothing pairs.
- **Clones.** A clone made after `from` starts with its inherited rows as inserts, read under the delete files it inherits.
- **Net form.** `net: true` applies the same rule between the files and delete files at `a` and at `b`. It still works after expiry removed the log entries in between.
- **Incremental models.** `fileChanges` becomes the net form of `changes`: its added and retired tables are the inserts and deletes above, and "has delete files" leaves the `full (...)` reasons. Its other reasons stay (schema change, replaced or dropped table, expired version), so `design/incremental.md` keeps its gates.
  - It keeps reading the staged state inside a transaction block, as today.
  - The insert-only merge path checks for no deletes at all, not for no retired files, since an `AddDeletes` deletes without retiring a file.
  - The changed-bytes cost counts the data files re-read for hidden or un-hidden rows and the delete files.
- **Lean first.** `DeleteFiles.lean` gets the layered change, the delete-file counterpart of `ZSet.lean`'s `txChange` and `changes_compose`: the three parts sum to `view after − view before` for any transaction, an `AddDeletes` contributes exactly the rows visible before that it hides after, retiring delete files contributes exactly the rows they un-hide, and a compaction that retires applied delete files contributes nothing. "Before" is the state the earlier transactions of the batch left. Trace cases with delete files go into the incremental fixture, and `IncrementalConformanceTest` replays them.
- **Tests.** A model test of random group-committed batches (appends, copy-on-write deletes, keyed upserts with delete files, retires of delete files, compactions, expiry): applying `changes(t, from: a)` to the rows at `a` gives the rows at `b`, and per-transaction changes sum to the net form. An OLTP mirror checked cut by cut. An incremental model over a mirrored table refreshes incrementally.
- **One PR.** Lean, the committer check, `changes()` with delete files, the incremental switch, trace cases, and docs: `design/engine.md`, `design/incremental.md`, `design/lstore-format.md`, `design/formal-verification.md`, the L-Store page of `website/docs`, `for-ai-agents.md`, and the skill. The incremental switch reuses the net form directly, so it stays small.

## Decided

- **Plain `RetireFiles` of a delete file** (2026-12-15, user): the committer rejects one that would un-hide a row of a live data file, as it does for a `RewriteFiles`, matching `DeleteFiles.lean`'s `retire`.

## Alternatives and Why Not?

- **Special-case each operation (key join per `AddDeletes`, separate un-hide scan per retire).** Same rows, but more code paths to prove; the per-file before/after rule covers a transaction that both adds and retires delete files.
- **Write-time change files.** Exact and cheap to read, but a format change; the parent plan defers it until measurements ask.

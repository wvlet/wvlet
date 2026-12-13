# Keep a restored table's files when its floor falls between the drop and the restore

## Goals

- Stop L-Store expiry from deleting the data files of a live table that was dropped and then restored after its expiry floor.
- Close the gap between the Lean expiry model and `CatalogExpiry.kept` that let the bug through: the model has no table visibility, the implementation does.

## Background

- `CatalogExpiry.kept` keeps, per table, (a) what a read at the table's floor sees, (b) every file and partition set added after the floor, and (c) for a clone created after the floor, what a read at the clone's creation sees.
- (a) reads nothing when the table is not visible at the floor, e.g. the floor is the `DropTable` version.
- `RestoreTable` whose files are unchanged stages only the table row, no file operations, so (b) adds nothing either.
- So with floor = the drop and a later restore, the restored table's files, all added before the floor, are kept by nobody: expiry deletes them. Repro: replace, drop, restore, `setRetention(versions = 2)`, expire.
- The Lean model (`Expiry.keepIds`) keeps the floor read unconditionally, so `expire_keeps` holds there but does not describe the implementation; the traces never drop a table before the floor and restore it after.
- Found while writing golden database `spec/lstore/schemas-1` in #3134; that PR orders its writes around the bug, this fix is independent.

## Design

Lane: Standard — touches deletion of user data (an always-gate area).

- Rule: a table's kept files are a read at the floor (when the table is visible there), a read wherever the table becomes visible after the floor and up to the pass's head (a create, clone, or restore: a row version not continuing an open one), and every file added after the floor.
  - Row versions come from create, rename, schema change, clone, property change, and restore; this generalizes the existing clone-after-floor case, which goes away.
  - No over-keeping: every such version is retained. While the table stays visible, a later read sees only floor-read files plus files added after the floor, so only reads where the table becomes visible again (create, clone, restore) add anything.
  - Row versions are rare (not one per append), so the added reads are cheap.
- Lean first: extend the expiry model with table visibility (file operations interleaved with drops and restores) and a kept set that mirrors the implementation: the floor read only when visible, plus a read wherever the table becomes visible after the floor.
  - Prove the visibility version of `expire_keeps`: every file a read at a retained, visible version sees is kept. The existing `keepIds` theorems stay as the no-drop case.
  - New trace per partition-set scenario: drop, floor at the drop, restore at the version before the drop with unchanged files (the bug path; a restore to an older version re-adds its files and is already covered). `LogCatalogConformanceTest` checks `kept` against it; it fails on main.
- Regression test in `LogCatalogExpiryTest` (days 0, versions 2): create, add, drop, restore, expire; the restored table's file stays and reads are unchanged. Branches use the same per-branch `kept`, so no separate branch path.
- Docs: restate the kept-set rule in `design/engine.md` (it names the clone case today) and add the new trace to `design/formal-verification.md`. No format change, no golden database change.

## Alternatives and Why Not?

- **Make `RestoreTable` re-stage its files as added operations.** Rewrites log records for a pure catalog fix, changes the stored format's meaning, and leaves already-written databases exposed.
- **Read at the table's last visible version before the floor.** Over-keeps a dropped-and-never-restored table past its protection window; reading at the restore is exact.
- **Clamp the table floor to before the drop while a later restore exists.** Keeps older versions alive than retention asks for and complicates `floorOf`.

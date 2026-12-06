# L-Store phase 6: data compaction (`rewrite_files`) and small appends

Phase 6 of [the L-Store reliability plan](2026-12-05-lstore-reliability.md). Owning page: `design/engine.md` (L-Store); Lean gate: "rewrite preserves rows at every version".

## Goals

- A frequently appended table no longer grows without bound in data files: small files are merged into fewer, sorted ones by a real commit, and expiry (phase 2) reclaims the small files afterwards.
- The merge never fails an append, and a concurrent `delete` (or keyed append) fails only when it touches the same files.
- `call compact()` stops being misleading: it compacts the catalog (roots), not data.
- Measure, with no targets, whether an automatic rewrite keeps the file count bounded for single-row appends, and only then decide on inlined small appends.

## Background

- Every append writes at least one data file; nothing ever merges them. `compactNow` writes a root (statistics only) and is not a commit.
- A rewrite is `RetireFiles(small files) + AddFiles(merged files)`. `RetireFiles` already fails when a file is no longer live, so with no condition at all a rewrite never conflicts with appends, and conflicts with a delete that committed first only when that delete retired one of its files.
- The other order is wider: a delete that read at base `b` and commits after a rewrite checks `NoMatchingFileSince(b, predicate)`, which sees the merged file as "added after `b`". The merged file's statistics span all its sources, so the delete conflicts whenever they overlap its predicate, for example `delete where user_id = 42` against an event table whose merged file holds every user id. Nothing in today's log says a file holds only rows that were already there.
- Phase 4 made tables with files of several schema versions read as a schema-evolved folder with no row filter pushdown; files rewritten at the current schema version bring a table back to the fast path.
- Phase 5 (#2878, open) moves file entries into per-table root segments, so open stops replaying the whole log. Anything this phase keeps per file entry has to survive that.

## Design

Lane: Standard (new procedures, CLI command, and a log format feature); the launch prompt carries the design and the merge authorization.

User flow:
- An operator with a frequently appended table runs `call rewrite_files('events')` (or `wvlet catalog rewrite-files <path> [table]`). It returns one JSON row like the other procedures: per table, files and bytes before and after, and the files merged.
- They can set the order once: `call rewrite_files('events', sort_by: 'time')` stores the table property `rewrite.sort_by` in the same commit (alone when there is nothing to merge), and later rewrites, the automatic ones too, sort merged files by it.
- With the `log_file_rewrite` toggle on (the default, like every toggle), a write that leaves a table with more than 32 small files rewrites that table right after the commit, like `log_catalog_compaction` and `log_catalog_expiry` do (`TableWriter` calls `LogWarehouse.rewriteIfDue`). It is skipped inside a transaction block, and a failure or conflict only logs a warning, since the write is already committed.
- `show versions in events` shows the rewrite as its own change, `rewrite` (`LogSystemTables` derives it from the `rewrite_files` op name), and every version before it still reads the old files until expiry moves the floor past it.
- To back out: the rewrite is a normal version, so `at version` reads before it, and a failed or conflicting rewrite leaves the table as it was.

Decisions:
- Rename `compact` to `compact_catalog` (procedure) and `compact-catalog` (CLI); `compact` stays as an alias for one release, documented as deprecated.
- "Small" means a live file under 32 MB (`small_bytes`). Small files are merged in file-id order into outputs of up to 128 MB (`target_bytes`), and only when there are at least 2. Both are named options of the procedure; the defaults are constants on `LogWarehouse`.
- The sort key is the table property `rewrite.sort_by` (comma-separated columns, ascending). Without it, merged files keep the order rows were appended in, which for an event table appended in time order is already close to time order; wvlet declares no event-time column to fall back on.
- Merged files are written at the table's current schema version through the same path as `alter`'s rewrite, so columns of older files are read by id and widened.
- The commit is a new operation `RewriteFiles(table, files, added)`: it retires `files` like `RetireFiles` and states that the add operation `added` of the same transaction holds exactly their rows. Replay treats it as `RetireFiles`. Validation requires `added` to be an earlier `AddFiles` or `AttachPartitionSet` of the same table in the same transaction that no other `RewriteFiles` names, and every retired file to come from an earlier commit.
- Each file a rewrite adds dates its rows from the newest seq among its sources, where a source a rewrite added counts its own date. So re-merging a merged file, which the automatic trigger does all the time, keeps the date.
- `NoMatchingFileSince(b, ...)` skips a file or partition set added after `b` whose rows date from `b` or earlier. Those rows were in files live at `b`, so the delete read them, and if one matched, the delete retires its file and fails on liveness. So a delete conflicts with a rewrite only on overlapping files, in both orders. `NoFileChangeSince` (`save to`, rewriting `alter`) still conflicts with any rewrite, as it already does with any append, a follow-up.
- `RewriteFiles` is a reader feature `rewrite_files`, added by the first such commit (`CatalogCodec.featureOf`), with a new golden database under `spec/lstore/` and a spec update in `design/lstore-format.md`. Databases that never rewrite stay readable by older builds.
- Each file entry keeps that date in memory (not in the state hash). If #2878 lands first, its per-table segment carries it. Otherwise #2878 adds it on rebase, so commit decisions never depend on which root a node adopted.
- The toggle is listed in `OptimizerOptionsTest` and, since it changes no plan text, in `EngineOptimizerToggleTest`'s `noPlanChange`.
- Docs: `design/engine.md`, `design/lstore-format.md`, the LogCatalog row of `design/formal-verification.md`, the website L-Store page, `for-ai-agents.md`, and the bundled skill (`syntax.md`, `cli.md`) cover the rename and alias, the new procedure, and the CLI command.
- Lean first: a new `WvletFormal/LogCatalog/Rewrite.lean` (over `Pruning`'s files, rows, and statistics) proves the following:
  - At every version, a run of appends and rewrites holds the same rows as the appends alone.
  - A rewrite's acceptance is unchanged by appends before it.
  - A delete that commits first conflicts with the rewrite exactly when they share a file.
  - A delete accepted after rewrites, with the new skip, gives the rows of deleting after them.
  - Such a delete is accepted when it retires none of the rewrites' sources.
  - The fixture gains rewrite runs that `LogCatalogConformanceTest` replays against the real committer.
- Measurement on a Spark under the bench lock: 1,000 and 10,000 single-row appends through the engine, with expiry on and the automatic rewrite on and off. It records file count, planning and scan time, and storage over time. The numbers go in the PR and in `design/engine.md`. Inlined appends are added only if the file count isn't bounded; otherwise they are listed as a follow-up.
- Tests cover the following:
  - The same rows at every version and `at version` reads across a rewrite.
  - A delete conflicts on overlapping files only, in both orders, and appends never conflict.
  - Rewrites on clones (inherited files) and branches, and sorted output.
  - The toggle on and off, and the `compact` alias.

## Alternatives and Why Not?

- No new operation, keep `RetireFiles + AddFiles`: no format feature, but concurrent deletes against an automatically rewritten table conflict on almost every statistics overlap, which breaks "conflicts only on overlapping files".
- A trailing flag on `RetireFiles`: older builds decode operations by exact field count, so it needs the same feature as a new operation, and is harder to read in the spec.
- A sort key from a `TableSpec` declaration: there is no declared event-time column today, and adding one is a syntax change beyond this phase.
- Retrying a conflicting delete automatically: it hides the conflict instead of removing it, and a delete's cost is a full re-read.

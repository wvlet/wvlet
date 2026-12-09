# Incremental models

`materialized: 'incremental'` models: what a build does with each one, the refresh state it records, and the rules that keep an incremental table equal to a full rebuild. The plan and its later steps are in [`plans/2026-12-07-incremental-materialization.md`](../plans/2026-12-07-incremental-materialization.md). Builds and their storage are in [`ModelBuild.scala`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/pipeline/ModelBuild.scala) and [`ModelBuildPlan.scala`](../wvlet-runner/src/main/scala/wvlet/lang/runner/ModelBuildPlan.scala).

## Semantics

- After a build, the model's table equals its defining query evaluated at the source versions recorded with it (delayed view semantics). Skipping or refreshing a model is an optimization only: any case the rules can't prove unchanged is a full rebuild.
- The build decides each model's action inside its L-Store transaction (`WvletEngineSession.decide`), so it reads the same versions the model's query reads:
  - `no data`: the definition and every source are unchanged since the recorded build, so the model isn't written.
  - `incremental (N changes)`: a source changed and the query has a delta rule; the model's change (N rows inserted or deleted) is applied to its table. A dry run prints `incremental`, as it doesn't compute the change.
  - `full (<reason>)`: the model is rebuilt and its new state staged.
- A failed build commits nothing, the state included, so the previous data and state stay consistent.

## Delta rules

The rules are DBSP's Z-set algebra, modeled in [`formal/WvletFormal/Incremental/`](../formal/WvletFormal/Incremental/ZSet.lean) ([`Join.lean`](../formal/WvletFormal/Incremental/Join.lean) for joins) and replayed by `IncrementalConformanceTest`.

- `IncrementalDelta.noDeltaRule` accepts table scans, filters, projections (`select`, `add`, `exclude`, `rename`, `shift`), `concat` (`union all`), and inner joins (`join`, `cross join`, `from a, b`) whose condition has no subquery or window. Outer and asof joins, window functions, aggregations, subqueries, `distinct`, `order by`, `limit`, `values`, and pinned reads give `full (<source> changed, <operator> has no delta rule)`.
- Linear operators pass a change through; an inner join is bilinear: Δ(L ⋈ R) = ΔL ⋈ R_new + L_old ⋈ ΔR, with L and R read at the version the model last read (old) and the one the build reads (new). Applied operator by operator (the chain rule), this covers chains of joins, self-joins, and joins under or over the linear operators.
- The delta plan is a list of ordinary queries (`IncrementalDelta.terms`), one per scan of a changed source: the model's query with that scan reading the source's change, the scans of the right side of each join it is in reading the new version, those of the left side the old version, and those of the other side of each `union all` an empty table. Scans of unchanged sources read the table as is. Each term runs once over the inserted rows and once over the deleted rows; `ZSet.consolidate` cancels rows both sides return, so a compaction's unchanged rows change nothing.
- A changed source's old version is its file-diff base version (`LogWarehouse.fileChanges`), or, for an upstream model refreshed earlier in the same build, the version the build's transaction reads. Only sources left of a join whose right side changed read it (`IncrementalDelta.oldReads`).
- The change is applied by whole-row match (`TableWriter.applyChanges`): each deleted row removes that many copies, compared by value with NULL equal to NULL, by rewriting only the files that hold them, and the inserted rows are appended. A delete of more copies than the table holds means the change is wrong: the build fails without committing, and `--full-refresh` recovers.
- Volatile functions still force `full`, before any delta rule (see below).

## Change source

- A source's change is the file diff of its L-Store table (`LogWarehouse.fileChanges`) from the version the model last read to the version this build reads: rows of retired files are deletes, rows of added files inserts. `RewriteFiles` (compaction) retires and adds files of the same rows, which cancel, so it is never skipped. No format change or row ids are needed.
- The model last read an external source at the recorded `base` of the source's database, and a source the same build wrote at that `base + 1` (the table check, or for another database the commit check below, guarantees that commit landed there).
- A source in another L-Store database under the build's storage root (another schema with `lstoreSchemas`) is followed the same way, in its own database: the file diff, the version check, and the cost rule's bytes all use that database, and its own `retention.days` applies. A build reads each database at its own build base plus the build's staged writes, so every model of one build reads a database at the same version, but databases aren't a consistent cut, and each model records the versions it read.
- An upstream incremental model refreshed earlier in the same build passes its applied change (`BuildChange.Applied`) instead of a reread, when the downstream last read the upstream as it was before this build's write; otherwise the downstream takes the file diff, staged files included.
- These give `full (<reason>)`: an upstream the same build rebuilt (`<source> was rebuilt`, as any `table` model is), a table dropped or replaced by another of the same name, a schema change, a recorded version past retention (`version <v> of <source> has expired`; builds more than the sources' `retention.days` apart need a longer retention), and the cost rule.
- Cost rule (`IncrementalBuild.isTooMuchChange`): a model is rebuilt with `full (too many changes: ...)` when the bytes a refresh reads beyond a rebuild's reads exceed half of its sources' bytes and 8 MiB: its sources' retired plus added files, and the old versions the delta of a join reads. A `RetireAll` (a `save to` of a source) retires every file, so it falls under this rule. A join whose two sides both change reads the left side's old version in full, so a large left side with any change on the right rebuilds.

## Refresh state

- The state is table properties of the model's L-Store table, staged in the build's transaction with the data ([`IncrementalState`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/pipeline/IncrementalModel.scala)). The `wvlet.incremental.*` keys are a stored format: renaming one, or changing how a value is encoded, makes every existing model rebuild once, so bump `IncrementalState.RulesVersion` with it.
- `base` is the transaction's read base, not its commit version: other commits may land during the build.
- Each source records its table id, schema version, and version of its last file change (`TableChange.lastFileChangeSeq`, which property-only changes don't move). A source is unchanged when all three are equal (`SourceState.sameVersion`).
- A source in another database also records that database's read base, as a fifth field of its `wvlet.incremental.sources` entry. Same-database entries keep four fields. An older build reads a five-field entry as no state and rebuilds the model once.
- A source that the same build wrote records the transaction's provisional version (`base + 1`) and, if the build created it, its provisional table id. Both equal the committed values unless another commit landed during the build, in which case the next build is `full`, never `no data`.
- Databases commit one at a time, so the model's commit doesn't prove that a write to another database landed at its `base + 1`: that commit may have failed, or another one landed there first. Before anything trusts such a source, even an equal one, the next build checks that the source's properties at that version hold the upstream's refresh state with that base and this model's refresh time (`committedByBuild`). Every model of a build records the build's start time as its refresh time for this. Anything else, a `table` model's write included, gives `full (the last build's write to <source> is unconfirmed)`.
- The state also records the model table's own id, schema version, and last file change after the build's write. A write by anything else (a `table` build of the same name, `append to`, `rewrite_files`) keeps the properties but moves these, so the next build is `full (table changed since its build)`.
- The fingerprint hashes the model's generated build SQL, so formatting changes don't rebuild a model, but any change to its query, target, or the upstream relations it reads does.

## What can't be skipped

A model is `full` on every build when `IncrementalSources.of` or the session can't follow its sources:

- its target isn't an L-Store table: Iceberg and in-memory engine tables, and SQL connectors (`no change feed on <target>`);
- a source is outside the build's L-Store databases (a database added with `use '<path>' as x` or `import database`, another connector), or isn't an L-Store table (files, `sql"..."`, table functions);
- it calls a function whose result changes between builds: `current_date` and the other time functions, `random`, `uuid`, `nanoid`, also inside inlined stdlib functions. Add a new volatile function to `IncrementalSources.volatileFunctions`, or such a model reports `no data` while a full rebuild would differ.

Reads pinned with `at version` are constant and aren't sources; `at snapshot` and `at branch` reads can move, so they give `full`.

## Gates

- Changing what makes a source unchanged, how a source in another database is confirmed, or adding an action, needs a case in [`IncrementalBuildTest`](../wvlet-cli-core/src/test/scala/wvlet/lang/cli/IncrementalBuildTest.scala) (sequential builder on JVM, Node.js, and Native) and, for the flow executor, in `WvletBuildCommandTest`.
- A change to the delta rules, the change source, the cancellation, or the apply updates the Lean model first and runs `IncrementalConformanceTest`, per [formal verification](formal-verification.md). A new operator in `IncrementalDelta.nonLinear`'s linear set needs a Lean proof that it commutes with Z-set sums (`evalZ_add`, `evalZ_neg`) and a case in `IncrementalDeltaTest`; a new bilinear operator, or a change to how `IncrementalDelta.terms` binds scans, needs its case in `JQuery.delta` and `JQuery.terms` with `delta_correct` and `terms_correct` passing, and a join query in the fixture.

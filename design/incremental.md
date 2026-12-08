# Incremental models

`materialized: 'incremental'` models: what a build does with each one, the refresh state it records, and the rules that keep an incremental table equal to a full rebuild. The plan and its later steps are in [`plans/2026-12-07-incremental-materialization.md`](../plans/2026-12-07-incremental-materialization.md). Builds and their storage are in [`ModelBuild.scala`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/pipeline/ModelBuild.scala) and [`ModelBuildPlan.scala`](../wvlet-runner/src/main/scala/wvlet/lang/runner/ModelBuildPlan.scala).

## Semantics

- After a build, the model's table equals its defining query evaluated at the source versions recorded with it (delayed view semantics). Skipping or refreshing a model is an optimization only: any case the rules can't prove unchanged is a full rebuild.
- The build decides each model's action inside its L-Store transaction (`WvletEngineSession.refreshOf`), so it reads the same versions the model's query reads:
  - `no data`: the definition and every source are unchanged since the recorded build, so the model isn't written.
  - `full (<reason>)`: the model is rebuilt and its new state staged.
- Incremental refresh of changed sources (`incremental (N changes)`) comes with the delta rules; until then a changed source gives `full (<source> changed)`.
- A failed build commits nothing, the state included, so the previous data and state stay consistent.

## Refresh state

- The state is table properties of the model's L-Store table, staged in the build's transaction with the data ([`IncrementalState`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/pipeline/IncrementalModel.scala)). The `wvlet.incremental.*` keys are a stored format: renaming one, or changing how a value is encoded, makes every existing model rebuild once, so bump `IncrementalState.RulesVersion` with it.
- `base` is the transaction's read base, not its commit version: other commits may land during the build.
- Each source records its table id, schema version, and version of its last file change (`TableChange.lastFileChangeSeq`, which property-only changes don't move). A source is unchanged when all three are equal.
- A source that the same build wrote records the transaction's provisional version (`base + 1`) and, if the build created it, its provisional table id. Both equal the committed values unless another commit landed during the build, in which case the next build is `full`, never `no data`.
- The state also records the model table's own id, schema version, and last file change after the build's write. A write by anything else (a `table` build of the same name, `append to`, `rewrite_files`) keeps the properties but moves these, so the next build is `full (table changed since its build)`.
- The fingerprint hashes the model's generated build SQL, so formatting changes don't rebuild a model, but any change to its query, target, or the upstream relations it reads does.

## What can't be skipped

A model is `full` on every build when `IncrementalSources.of` or the session can't follow its sources:

- its target isn't an L-Store table: Iceberg and in-memory engine tables, and SQL connectors (`no change feed on <target>`);
- a source is outside the model's L-Store database (with the default `lstoreSchemas`, another schema is another database), or isn't an L-Store table (files, `sql"..."`, table functions);
- it calls a function whose result changes between builds: `current_date` and the other time functions, `random`, `uuid`, `nanoid`, also inside inlined stdlib functions. Add a new volatile function to `IncrementalSources.volatileFunctions`, or such a model reports `no data` while a full rebuild would differ.

Reads pinned with `at version` are constant and aren't sources; `at snapshot` and `at branch` reads can move, so they give `full`.

## Gates

- Changing what makes a source unchanged, or adding an action, needs a case in [`IncrementalBuildTest`](../wvlet-cli-core/src/test/scala/wvlet/lang/cli/IncrementalBuildTest.scala) (sequential builder on JVM, Node.js, and Native) and, for the flow executor, in `WvletBuildCommandTest`.
- Delta rules start from a Lean model of the Z-set algebra, per [formal verification](formal-verification.md).

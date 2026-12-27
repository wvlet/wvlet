# Snapshots

`materialized: 'snapshot'` models: how a build turns the present rows of a source into a history, and the rules that protect a history nobody can rebuild. The syntax is in [the user docs](../website/docs/syntax/model-pipelines.md#snapshots), the SQL in [`SnapshotModel.scala`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/pipeline/SnapshotModel.scala).

## Contract

- Each version of a row is one row of the table, identified by the model's key and `valid_from`. `valid_to` is NULL in the current version. The periods of a key never overlap, and no two versions of a key have the same `valid_from`, whatever the clocks say (`__wv_next`): a row that returns after a delete starts at the later of its `updated_at` and the last `valid_to`. So `valid_from` can be later than `updated_at`, and a change is found by comparing `updated_at` with the stored one, not with `valid_from`. dbt starts it at `updated_at`, which can lie inside the closed period, so the results differ there on purpose.
- A build writes all its changes in one statement or transaction, matched to the table by (key, `valid_from`). The statement is computed from the source and the latest version of each key, so running a build again finds nothing to write, and no state is stored outside the rows.
- Nothing replaces a history: `--full-refresh` is ignored, and an existing table without the validity columns is an error, not something to overwrite.
- Fail closed. A NULL or repeated key, a NULL `updated_at`, and columns or types that differ from the history fail the build before it writes. A new rule for one of them must hold on both engines: DuckDB checks inside the statement (`error(...)`), the wvlet engine in `WvletEngineSession.saveSnapshot`, on the source rows it read once.
- Times are UTC timestamps without time zone. SQL that casts a `timestamp with time zone` directly depends on the session's zone in DuckDB, hence `make_timestamp(epoch_us(...))`.
- An engine without a `SaveSnapshot` path is `NOT_IMPLEMENTED`. Don't add one without running `SnapshotBuildTest` on it.

## Typing

`Typer` wraps the model's body with the two columns (`SnapshotModel.withValidity`), so readers type-check against the table's schema and an inlined read has the same columns. A build strips the wrapper (`sourceOf`) and computes the columns itself.

## Gates

- `./sbt "cli/testOnly *SnapshotBuildTest"` builds three days of a changing source on both engines, with the flow executor and the sequential builder, and compares the tables with those of dbt in `spec/snapshots/expected/`.
- It also builds the models that `wvlet import dbt` makes of the dbt project in `spec/snapshots/dbt/`.
- The expected rows come from dbt-duckdb running that project. Regenerate them with `spec/snapshots/regen-expected.sh` after changing the project or `spec/snapshots/source/`, and never edit them by hand.

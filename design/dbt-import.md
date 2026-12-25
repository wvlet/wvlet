# dbt import

`wvlet import dbt <project> -o <folder>` converts a dbt project into a folder of Wvlet models. The converter is [`wvlet.lang.dbt`](../wvlet-lang/src/main/scala/wvlet/lang/dbt/) in `wvlet-lang`, so the JVM, npm, and Native CLIs share it; the command is [`WvletImportCommand`](../wvlet-cli-core/src/main/scala/wvlet/lang/cli/WvletImportCommand.scala). The plan is [`plans/2026-12-12-dbt-import.md`](../plans/2026-12-12-dbt-import.md).

## Contract

- Convert only what has one systematic translation; leave the rest to an AI agent guided by the skill's [`references/dbt-migration.md`](../plugins/wvlet/skills/wvlet/references/dbt-migration.md). Don't widen the Jinja subset or render `dbt_utils` macros: make the TODO easier to resolve instead.
- Never drop anything silently. A model, seed, or test that can't be converted is written as a `TODO(dbt)` comment with the original code, the model definition to write (`-- Rewrite as:`), the relations it references (`-- Reads:`), and the guide's name, and listed under TODO in `dbt-import-report.md`. A conversion that changes meaning (such as a removed `is_incremental()` block) and everything left out are listed under Notes.
- The importer lists the keys it converts (`modelConfigs`, `resourceKeys`, `sourceKeys`, `projectKeys`, and the others next to them in `DbtImporter`), and notes any other key with a value: descriptions, tags, hooks, freshness, exposures, analyses, packages, and dbt features added later. When a key gets a conversion, add it to its set. Don't add a list of ignored keys.
- A snapshot, from a `{% snapshot %}` block or a YAML file, becomes a [`snapshot` model](snapshots.md) in `snapshots/<name>.wv`. A config that changes the rows or columns of the history (`hard_deletes: new_record`, `dbt_valid_to_current`, `snapshot_meta_column_names`, a custom strategy) makes it a TODO, and so are the models that read it.
- Models and tests that read a snapshot, also through other models, get `valid_from` and `valid_to` for `dbt_valid_from` and `dbt_valid_to` (`historyReaders`). Other relations keep a column of these names, since a source can be the snapshot of another project. A reader of `dbt_scd_id`, `dbt_updated_at`, or `dbt_is_deleted` is a TODO.
- Never guess. The Jinja subset in [`DbtJinja`](../wvlet-lang/src/main/scala/wvlet/lang/dbt/DbtJinja.scala) throws `DbtUnsupportedException` for any name, statement, filter, or method it doesn't know. Add a construct only with a rendering that matches dbt's output.
- Every written model and test file parses as Wvlet: the converter re-parses its output and turns a failure into a TODO, so a `WvletGenerator` gap shows in the report, not as a broken project.
- `is_incremental()` is `false` and `this` is unavailable outside such a block, since a Wvlet incremental model equals its full rebuild. The rendered model is therefore dbt's full-refresh SQL.
- The `unique_key` of an incremental model becomes a `type <model>_key` of `any primary key` columns that the model `extends` (`any` matches every type, so no column types are guessed). A key that isn't a list of column names stays a note.
- Config precedence follows dbt: `config()` in the model, then the model's `config:` in a property file, then the deepest `+key` folder of `dbt_project.yml`, then `view`.
- A generic test becomes a query returning the failing rows plus `test _.size should be 0`, as dbt's test SQL does. A test with `severity: warn` or that reads no model, such as a source's, becomes an ephemeral model with the `test` line in its body (`dataTest`): that is where a build finds a severity, and a query that names no model isn't a data test. Tests of a model that wasn't converted are commented out, because a reference to an undefined model fails the whole folder's compile.

## Output layout

- `dbt_project.wv` at the root, models in `models/`, seeds in `seeds/`, tests in `tests/`, snapshots in `snapshots/`, all flat. dbt's nested model folders are not mirrored; the compiler reads nested folders only in a project with a `wvlet.json` (`SourceFolders.listWorkFolder`).
- Never write `.sql` files into the output: the compiler reads them as queries.

## Gates

- `./sbt "langJVM/testOnly *DbtYamlTest *DbtJinjaTest *DbtImporterTest"`, also on `langJS`.
- `./sbt "cli/testOnly *WvletImportDbtTest"` converts [`spec/dbt/jaffle_shop`](../spec/dbt/jaffle_shop) and compares each model's rows with `spec/dbt/jaffle_shop/expected/*.csv`, the tables dbt-duckdb built from the same project. When the sample project changes, run [`spec/dbt/regen-expected.sh`](../spec/dbt/regen-expected.sh) (needs `uv`) and commit the CSV files.
- `./sbt "cliCoreJVM/testOnly *DbtShopParityTest" "cli/testOnly *WvletDbtShopParityTest"` applies three days of inserts, updates, and deletes to the raw tables of [`spec/dbt/shop`](../spec/dbt/shop) and compares every model with `dbt build` after each day: the native models in `spec/dbt/shop/wvlet` with both builders, and the converted ones, whose TODO models come from the native project. The native test also requires the models it lists to refresh incrementally on the later days, and its data tests to warn about as many rows as dbt's in `expected/tests.csv`. A difference is a bug to fix or a finding to file. Never change `expected/` or add a workaround to a model for it. After changing the dbt project or the days, run [`spec/dbt/regen-shop-expected.sh`](../spec/dbt/regen-shop-expected.sh), which also checks that dbt's incremental build equals its full build.

# Convert a dbt Project into Wvlet Models

## Goals

- Give dbt users a one-command way to try Wvlet on a project they already have: turn a dbt project into a folder of `.wv` models that `wvlet build` builds in the same order dbt would.
- Keep every model readable as flow-style Wvlet, so the converted project is a starting point to maintain, not a compiled artifact.
- Never lose anything silently: whatever the converter can't translate stays in the output as a `TODO(dbt)` comment and is listed in a conversion report.

## Background

- Wvlet already covers dbt's core workflow (see "Feature Parity with dbt" in `website/docs/syntax/model-pipelines.md`): `model name with { materialized: ... } = { ... }`, dependency order inferred from model references, `wvlet build -s` selectors, `incremental` models with no `is_incremental()` filters, and `test` assertions.
- SQL to Wvlet conversion already exists: `wvlet to_wvlet` parses SQL with `SqlParser` and prints it with `WvletGenerator`. The converter reuses it per model.
- A dbt model is SQL with Jinja: `{{ ref('x') }}`, `{{ source('s', 't') }}`, `{{ config(materialized=...) }}`, `{% if is_incremental() %}` filters, `var()`, and project or package macros. Configs also come from `dbt_project.yml` (`+materialized` per folder) and `schema.yml`.
- dbt's default materialization is `view`. The wvlet engine can't build `view` models yet (`wvlet build -t duckdb` can), so a faithful conversion of a typical project builds only on DuckDB, Trino, or Snowflake today.
- Wvlet has no YAML parser; profiles moved to JSON. The converter needs to read `dbt_project.yml` and `schema.yml`.
- The known issue that `wvlet run "<inline SQL>"` parses SQL as Wvlet doesn't affect the converter: it always parses model bodies as SQL.

## Design

Lane: Standard — a new CLI command and a new user-facing workflow.

User flow:

- A dbt user runs `wvlet import dbt ~/jaffle_shop -o jaffle_wv` (dbt need not be installed).
- The command writes `jaffle_wv/models/<model>.wv` (one file per dbt model, flat: the compiler scans a subfolder only when its parent has a `.wv` file), `jaffle_wv/seeds/<seed>.wv`, `jaffle_wv/tests/<model>.wv` (data tests), and `jaffle_wv/dbt-import-report.md`.
- It prints a summary: models converted, tests converted, and the number of TODOs with their files and lines. The exit code is 0 even with TODOs; the report says what to fix.
- They fix the TODOs, run `wvlet build -w jaffle_wv` (or `-t duckdb` while the project has `view` models), then `wvlet run -w jaffle_wv -f tests/customers.wv` to check the data tests. Like any `wvlet run`, the tests inline the models over their sources rather than reading the built tables.
- Until every TODO model is fixed, `wvlet build` fails at compile time naming the missing model, even with `-s`, because a build compiles the whole folder. The report lists exactly those models.
- To redo the conversion, they rerun the command. It refuses to write into a non-empty folder unless `--force` is given, so hand edits are never overwritten by accident.

Decisions:

- **Input: render a common Jinja subset ourselves, not dbt's `manifest.json`.** It needs no Python or dbt install, works in the npm and Native CLIs (pure Scala in `wvlet-lang`), and keeps `ref()`/`source()` as names instead of the resolved `"db"."schema"."table"` strings of compiled SQL. Reading `manifest.json` for macro-heavy projects can come as a later `--manifest` option.
- **Jinja subset in phase 1:** `ref` (one or two arguments), `source`, `config(...)`, `var(name, default)` with `vars` from `dbt_project.yml`, `this`, `{# comments #}`, whitespace control (`{%-`/`-%}`), and `{% if is_incremental() %} ... {% endif %}`, which is removed because Wvlet incremental models need no such filter. `{% set %}`/`{% for %}` over literal lists can come next.
- **Unsupported constructs** (other macros, `{% ... %}` blocks, `dbt_utils` calls): the model file keeps the original dbt SQL in a comment with a `TODO(dbt)` line naming the construct and its line, and the model definition is left commented out. The folder then fails to compile, naming the model, instead of running a wrong query. The same happens when the rendered SQL doesn't parse.
- **Output per model:** `model <name> with { materialized: '<m>' } = { <to_wvlet output> }`, plus `schema:` and `alias:` when the dbt config sets them. Materializations map one to one: `view`, `table`, `incremental`, `ephemeral`. `unique_key` and `incremental_strategy` are reported, not translated, in phase 1.
- **Config precedence follows dbt:** `config()` in the model, then the model's `schema.yml` `config:`, then the most specific `+materialized` folder in `dbt_project.yml`, then `view`.
- **Sources map to table names:** `source('jaffle', 'orders')` becomes `<schema>.<identifier>` from the source's yml (schema defaults to the source name, identifier to the table name), with `database` prefixed when set.
- **Seeds become VALUES models:** each `seeds/*.csv` becomes `model raw_orders with { materialized: 'table' } = { from [[...]] as raw_orders(id, ...) }`, so `ref('raw_orders')` stays a model reference and needs no CSV type guessing at run time. Column types are inferred per column as dbt's seed loader does (integer, decimal, boolean, ISO date, else string), and `column_types` in `dbt_project.yml` overrides them. Seeds over 1,000 rows are copied as CSV and read with `from 'seeds/x.csv'` instead, with a report note.
- **Generic tests to `test` lines** (both `tests:` and `data_tests:` keys): each becomes a query that returns failing rows followed by `test _.size should be 0`, the same contract as dbt's test SQL. `unique` and `not_null` skip nulls as dbt does; `accepted_values` uses `not in`; `relationships` uses a left join to the referenced model. Other generic tests become TODOs. Singular tests (`tests/*.sql`) are converted the same way.
- **YAML:** a small YAML subset reader (block maps and lists, flow lists and maps, quoted and plain scalars, comments) in `wvlet-lang`, enough for `dbt_project.yml` and `schema.yml`. Anchors and multi-document files are reported as unsupported.
- **CLI:** `wvlet import dbt <project dir> -o <out dir>`, an `import` command group in `WvletCliCommands` (room for other importers later), so the JVM, npm, and Native `wvlet` all have it. Needs `./sbt cli/clean` once after adding it. Docs: a "Migrating from dbt" section in `model-pipelines.md`, plus `for-ai-agents.md` and the bundled skill.
- **Contract page:** `design/dbt-import.md` owns the supported Jinja subset, config precedence, the test mapping, and the TODO/report contract.
- **Validation:** a jaffle_shop-style project under `spec/dbt/jaffle_shop/` with CSV seeds, `view`/`table`/`incremental` models, an `is_incremental()` block, `var()`, a source, and all four generic tests, plus one unsupported macro to check the TODO path.
  - A test converts it, plans the build (the whole folder compiles), runs every model query and data test on the wvlet engine (models inlined, so `view` models need no build), and compares each model's rows with expected rows.
  - The expected rows are the result of dbt's compiled SQL: `dbt build` with dbt-duckdb, dumped per model to `spec/dbt/jaffle_shop/expected/`. A script next to it regenerates them; CI doesn't need dbt.
  - Sources point at tables that don't exist in the spec, so the source mapping is checked on the converted text, not by running it.

- **Fixes found by the sample project:** `wvlet build` rewrote a CTE named like a materialized model (jaffle_shop's `orders` model has an `orders` CTE) to the model's stage table, and SQL's `numeric(p, s)` parsed as an unknown type. Both are fixed here.

## Alternatives and Why Not?

- **Read `manifest.json` / `target/compiled` only:** needs dbt and a warehouse connection to compile, and compiled SQL has lost `ref()` structure, so dependencies would have to be mapped back from relation names.
- **`import-dbt` / `import_dbt` as one flat command:** works too; a group reads better if more importers come.
- **Extend `to_wvlet` with `--dbt`:** `to_wvlet` prints one query to stdout; a project import writes a folder and a report, so a separate command reads more clearly.
- **Map dbt `view` to `ephemeral`** so every project builds on the wvlet engine today: changes what lands in the warehouse; better to build views on the engine later.
- **Add a YAML library:** SnakeYAML is JVM-only; the npm and Native CLIs need a pure Scala reader anyway.

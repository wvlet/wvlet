# Standard library and function catalogs

This page owns the stdlib (`wvlet-stdlib/module/standard/*.wv`), the per-engine function catalogs generated from it, and the docs page that lists it. Function naming follows [the stdlib naming ADR](../adr/2026-11-23-stdlib-function-naming.md): the stdlib is Wvlet's engine-neutral function contract, so new functions get stdlib names, not engine-specific ones. In aggregations the grouped column is the receiver (`product.max_by(amount)`): don't add `_.f(column)` overloads, as `_` is the group of rows and takes no column. The rules and names of later families go on this page, not into the ADR.

## Freshness gates

The stdlib is freshness-gated in CI. After changing `wvlet-stdlib/module/standard/*.wv`, or bumping an engine dependency, regenerate:

- The DuckDB catalog: `./sbt "runnerJVM/Test/runMain wvlet.lang.runner.StdLibFunctionCatalogGenerator"`
- The Trino catalog: `./sbt "runnerJVM/Test/runMain wvlet.lang.runner.StdLibTrinoFunctionCatalogGenerator"`
- The docs reference page, with the results of the `-- @example` lines run on the engine: `./sbt "engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator"`
- The engine's function names (`WvletEngineFunctionNames`, after adding or removing an engine function): `./sbt "engineJVM/Test/runMain wvlet.lang.engine.EngineFunctionNamesGenerator"`
- The Snowflake SQL of the stdlib specs (`spec/snowflake-sql/`, after a change to a stdlib function or a stdlib spec): `./sbt "langJVM/Test/runMain wvlet.lang.compiler.codegen.SnowflakeSqlGolden"`

`StdLibCatalogFreshnessTest`, `StdLibDocFreshnessTest`, `EngineFunctionNamesTest`, and `SnowflakeSqlGoldenTest` fail on drift and print the exact command to run.

## Loading on demand

A new compiler parses no stdlib file up front, as the whole library took most of the time of a short native `wvlet run`. `GlobalSymbolIndex` asks `StdLibLoader` for a name before it looks it up, and the loader compiles the files that define it, through the phases that the compilation has begun.

- Code that needs a definition looks it up by its name. A list of all compilation units has the stdlib units with an empty plan until they are loaded. Only files with a model are always loaded, as builds and `show models` list the models.
- A type's members are in one file, and other files may not add to them: a lookup of the type loads only the files that name it.
- The build writes the names of each file to `StdLibNames`, from the lines that start with a definition. A definition starts in the first column. `StdLibNamesTest` compares the names with those that the parser finds.
- What a lookup finds may not depend on the order in which files were loaded: entries of the same name are ordered by path.
- `StdLibLoaderTest` compiles files under `spec/` with the used files and with the whole library, and compares plans, SQL, and errors. After a change to the loader, name lookup, or the phases, run it on all of them with `WVLET_STDLIB_LOADER=all`.

## Reference page and examples

- The [Standard Library page](../website/docs/syntax/stdlib.md) (generated: the hand-written `_stdlib-intro.md`, then every function) and the playground's Reference tab are built from one model, `StdLibReference` (wvlet-lang): entries by category, one entry per function name and arity, merged across receiver types (`T.abs: T` with T: int, long, ...) and dialect variants.
- `StdLibCategories` assigns categories by receiver type, with name overrides (`regexp_*` → Pattern Matching, `sum` on arrays → Aggregate). A new function always gets a category; add a name override when the type default is wrong.
- A `-- @example <expr or query>` line in a definition's doc comment adds an example. `StdLibExamples` (wvlet-engine) runs it on the engine; the page shows that result and the playground computes it live, so results are never written by hand. Generating the page fails when an example fails, so `StdLibDocFreshnessTest` gates both. Keep examples deterministic (no `uuid`, `current_date`), on inline values, without `val` or model definitions (a playground page compiles each example alone), and without backslashes (the stdlib is embedded as a Scala string literal).

## Snowflake variants

CI has no Snowflake account and the repository no credentials. Emulators don't replace it: fakesnow translates to DuckDB, so it can't tell whether Snowflake accepts the SQL. So Snowflake SQL is checked in two steps:

- In CI, `SnowflakeSqlGoldenTest` pins the Snowflake SQL generated for `spec/basic/stdlib_*.wv` in `spec/snowflake-sql/`, so every change to it shows in the PR diff. A function with no `in snowflake` variant falls back to another engine's variant on Snowflake (`dialectCompatible`), and the golden SQL shows which one.
- Before adding or changing an `in snowflake` variant, run the stdlib specs on Snowflake with your own account and note the result in the PR: `SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_DATABASE=... SNOWFLAKE_PRIVATE_KEY_FILE=... ./sbt "runnerJVM/testOnly *SnowflakeStdLibSpec"`. Snowflake no longer accepts a password alone (MFA for people, no passwords for service users), so use a key pair (`SNOWFLAKE_PRIVATE_KEY_FILE`) or a programmatic access token (`SNOWFLAKE_TOKEN`); the variables are listed in `SnowflakeTestEnv`. Without them it is skipped. The specs query literal tables only.

## Agreement between engines

`StdLibAgreementTest` runs every `-- @example`, and edge cases of its own, on Trino and Hive, and compares the rows with the Wvlet engine's. `spec/stdlib-agreement/<engine>.tsv` lists the examples that fail (`error`) or give other rows (`differs`); the test fails when the list is out of date in either direction. It is an `Integration` test, and Hive needs `WVLET_TEST_HIVE` ([testing](testing.md)).

- A `differs` line is worse than an `error` line: the query runs and its rows are wrong. Fix it, or keep the query off that engine.
- Not in the list, as it depends on the time zone of the client: Hive's JDBC driver reads a timestamp through `java.sql.Timestamp`, so a time that the local zone skips when daylight saving starts moves by an hour.

## Dialect contexts

- `def ... in <context>` variants are selected by `DBType.dialectContextChain`, most specific first. Each engine has one context, except the wvlet engine: `type wvlet extends duckdb`, so `in wvlet` wins over `in duckdb`, which wins over a dialect-neutral def.
- The wvlet engine inherits the hand-written `in duckdb` variants, but not the generated DuckDB catalog (`standard/duckdb/functions.wv`). A catalog def is kept only when the engine binds its name (`WvletEngineFunctionNames`), which keeps its typed signature.
- A target with no variant of a function borrows another engine's, but not Hive's while there is any other: Hive spells NaN, regular expressions, and dates in its own ways, so its variant could run elsewhere and give other rows.
- On the wvlet target, `EngineFunctionValidator` rejects a call that resolves to no def for the dialect and is not an engine function, with `FUNCTION_NOT_FOUND`. When the name is what another engine's stdlib variant expands to (e.g. Trino's `approx_distinct`), the message names that stdlib function. Other targets pass unknown names through as SQL. Raw `sql"..."` is not checked.

## Binary values

- `binary` (binary.wv) is DuckDB's BLOB and Trino's VARBINARY; the engine holds it as `Blob`. Its methods are the portable form: DuckDB's top-level `sha256(blob)` returns hex text and Trino's returns bytes, so `b.sha256` maps to `unhex(sha256(b))` on DuckDB.
- The engine keeps DuckDB's semantics for function names DuckDB also has (`sha256`, `hex`, `unhex`, `encode`, `decode`, `from_base64`), because `EngineBasicSpecTest` runs the engine's SQL on DuckDB; names only Trino has (`to_utf8`, `from_big_endian_64`, `to_base64url`, `substr` over binary) follow Trino, and `in wvlet` variants call them.

## Engine support

Engine coverage of the stdlib is measured by `EngineStdlibCoverageCheck`; see [the engine page](engine.md#function-coverage-ratchets).

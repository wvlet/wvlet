# Testing

This page owns the spec-driven test layout, the CI ratchets outside the engine, and test-run pitfalls. Engine gates are on [the engine page](engine.md); Lean conformance tests are on [formal verification](formal-verification.md).

## Spec-driven tests

`.wv` and `.sql` files under `spec/` are executable test cases, run by the spec runners in `wvlet-runner` and parsed by the parser specs in `wvlet-lang`.

- `spec/basic/`: core functionality. `spec/neg/`: expected compilation or execution errors. `spec/cdp_*/`: Customer Data Platform behavior.
- `spec/incremental/`: incremental models that `IncrementalRandomCheckTest` checks against full rebuilds under random source changes; see [incremental models](incremental.md#gates).
- `spec/tpch/`, `spec/tpcds/`: benchmark queries in Wvlet. `spec/tpcds/*.wv` is generated from `spec/sql/tpc-ds/*.sql`: `./sbt "langJVM/Test/runMain wvlet.lang.compiler.codegen.TPCDSWvletSpecGenerator"`. `EngineTPCDSTest` fails when a query returns other rows than its SQL.
- `spec/snowflake-sql/`: the golden Snowflake SQL of the stdlib specs; see [stdlib](stdlib.md#snowflake-variants).
- `spec/sql/basic/`, `spec/sql/tpc-h/`, `spec/sql/tpc-ds/`: SqlParser tests. They run against DuckDB, so use `VALUES` instead of tables that do not exist.

`.wv` files carry their assertions in `test` statements:

```wv
from 'data.json'
test _.size should be 10
test _.columns should contain 'user_id'
```

A test that can't be evaluated (an unsupported expression, incomparable values, no query result, truncated rows) fails, so a passing test is always a comparison that was made. Each `spec/neg` file starts with `-- error: CODE text`: the status code it must fail with, and a part of the message. `spec/engine-neg/` does the same on the wvlet engine.

Run one spec file with `./sbt "runnerJVM/testOnly *RunnerSpecBasic -- spec:basic:hello.wv"` (wildcards like `query*.wv` work); parse one with `./sbt "langJVM/testOnly *ParserSpecBasic -- spec:basic:query.sql"` or `*ParserSpecSqlBasic -- spec:sql:basic:query.sql`. TPC-DS runs with `*RunnerSpecTPCDS` (Wvlet) and `*RunnerSpecSqlTPCDS` (SQL, full compile plus DuckDB execution).

## Ratchets and gates

- Typing coverage over spec/basic: `./sbt "langJVM/testOnly *TyperCoverageCheck"`. Raise its thresholds when type resolution improves; never lower them. A new spec/basic file can fail it, so type the expression at its source.
- The npm CLI (`sdks/cli-node`) bundles no DuckDB. The Scala.js CI job runs the koffi DuckDB tests of wvlet-lang against a libduckdb installed from the DuckDB release named in `DUCKDB_VERSION`.
- Agent docs and the bundled skill have their own snippet and freshness tests; see [agent docs](agent-docs.md).
- Flow examples: `./sbt "runnerJVM/testOnly *FlowDocExamples*"` compiles every `wvlet` block of `website/docs/syntax/flow.md` and runs it on DuckDB, the Wvlet engine (Iceberg and L-Store), and an embedded Trino, checking the state of every stage. An example that reads a new table needs that table in `FlowDocCases.tables`, and a stage that is meant to be skipped goes in `skippedStages`. Examples with activities or `sh` stages are only compiled. When only docs change, the docs job runs them on the JVM. `*FlowExecutorDocRunsTest` and `*SequentialFlowDocRunsTest` (also on JS and Native) compare each stage's state and rows with `spec/flow-docs/runs.txt`. After adding or changing an example, write the file again with `WVLET_UPDATE_FLOW_DOC_RUNS=1 ./sbt "runnerJVM/testOnly *FlowExecutorDocRunsTest"`.
- Docs examples: `./sbt "docsRunner/testOnly *DocExamplesTest"` parses every ```` ```wvlet ```` block of `README.md`, `website/docs`, and `website/blog` (embedded at build time by `docExamplesGen`), except `skip` ones. It runs each ```` ```wvlet run ```` block on `PlaygroundEngine`, the engine the site runs them on, and fails on a compile or run error, a failing `test` line, or a file it can't read. It runs in the Scala.js job, and in a job of its own when only these files change. Mark a block `skip` only when it isn't a complete statement, never to keep an outdated example. Mark a block `run` only when it runs on the TPC-H tables (`nation`, `tpch.tiny.customer`) or inline values and returns rows.
- Docs examples that keep tables: more tests cover the blocks that can't run in the browser. They run with the tests of their module, and in the docs job when only docs change. Each lists what it leaves out, with a reason.
  - `./sbt "runnerJVM/testOnly *DocPagesTest"` runs the plain `wvlet` blocks of each page outside the book in order, in one session on the Wvlet engine with an L-Store database. It reads each model that a block defines, and compares a result box that directly follows a block. Put tables that a page reads but doesn't make in `spec/docs/<page>.wv`, and files in the folder `spec/docs/<page>/`. Statements at the top of the `.wv` file run first. Those after `-- before: <text>` run before the block that has the text, and `-- in a new session before: <text>` also starts a new session. A page or block that can't run goes in `notRunPages` or `notRunBlocks`, and one that shows an error in `failing`. For the pages about federated queries, DuckDB databases have the names `td`, `sf`, and `local`, and the Slack connector has fixed answers, so a block in the SQL of Trino or Snowflake goes in `notRunBlocks`.
  - `./sbt "server/testOnly *DocServerPagesTest"` runs `usage/remote-server.md` and `usage/team-server.md` on servers with the settings files that the pages show, and a local store for S3. Each block runs as the person that the page names, and what a grant allows must be refused before it with an access error. A new `wvlet` block on these pages fails the test until the test runs it.
  - `./sbt "runnerJVM/testOnly *StaticCatalogExportTest"` compares the files that `usage/catalog-import.md` shows with those that the import writes, and compiles its queries without a database.
  - `./sbt "cli/testOnly *BookPagesTest"` follows each chapter of the book in one folder: it writes the files with a `title`, runs the `bash` blocks with the CLI, and checks that each printed the lines that the next block shows, in order. IDs, times, and durations may differ. Edits that a page asks for in its text go in `spec/docs/book/<page>.sh`, after `# before: <text>`.
  - `./sbt "server/testOnly *DocSettingsTest"` loads each settings file that a `json` or `jsonc` block shows with the reader of the product. It knows the file by the block's `title`, or else by a key.
- CLI reference: `./sbt "cli/testOnly *CliReferenceTest"` compares `website/docs/usage/cli-reference.md` with the launcher of the JVM CLI, which has the commands of every CLI. Each command needs a line in a `title="Usage"` block that names exactly its options. `[options]` stands for the tables of its section whose first column is `Option`, and `[query options]` for those of the section "Query options". Each option also needs a description with its default. What users don't type goes in `internalCommands` or `internalOptions` with a reason. The test runs with the CLI's tests, and in the docs job when only docs change.
- Settings reference: `./sbt "server/testOnly *SettingsReferenceTest"` compares the `WVLET_*` environment variables, the keys of `wvlet.json`, `profiles.json`, and the server's files, and the properties of connectors with the tables of the website that list them, in both directions. `allSections` in the test names the tables. Each row needs its default, or says that the setting is required or optional. What users don't set goes in `internalVariables` or `internalProperties` with a reason. It finds variables and properties by searching the code, so add a new helper that reads properties to `propertyReaders`. It runs with the server's tests, and in the docs job when only docs change.
- Compiler performance: compare before and after with `WVLET_TYPER_BENCH=1 ./sbt "langJVM/testOnly *TyperBench"` (a log-only timing probe, ignored without the variable).

## Flow state stores

Every `FlowRunStore` test extends `FlowRunStoreSuite` and every `ItemStore` test extends `ItemStoreSuite` (`wvlet-runner`, JVM). The suites hold the contract: atomic saves, run-slot claims across processes, attempt fencing, run ownership, leases, and cancellation requests. A test class of its own holds only a backend's schema and migrations, so put a rule all backends keep in the suite.

- A new `ItemStore` also joins `withStores` of `ActivityModelConformanceTest`, which replays the [Lean model](formal-verification.md).
- The file run store keeps slot limits and lease refreshes atomic only within one store object (`claimsAcrossStores = false`).
- Gate: `./sbt "runnerJVM/testOnly *FlowRunStoreTest *FlowRunRegistryTest *ItemStoreTest *ActivityModelConformanceTest"`. The PostgreSQL tests skip when the embedded server can't start.

## L-Store on an S3 API

`S3CompatibleStoreTest` (engine, JVM) runs L-Store against a real S3 API: conditional puts with racing writers, commits of catalogs racing on one log, open and commit without listing (from a root and after truncation), expiry, and garbage collection. It runs only when `WVLET_LSTORE_S3_TEST` (`s3://bucket/prefix`) and `WVLET_LSTORE_S3_ENDPOINT` are set, with credentials from the AWS environment, and deletes what it writes.

- CI's "L-Store on S3" job runs it against [versitygw](https://github.com/versity/versitygw) (an S3 gateway over a local folder, pinned by version and SHA-256 in `test.yml`) when L-Store, flow run stores, flow or remote stages, distributed execution, the jobs of the server, `runner.py`, the build, or the workflow changes. It fails if the test skips. MinIO no longer publishes binaries or images.
- Locally: start a versitygw release binary with `ROOT_ACCESS_KEY=k ROOT_SECRET_KEY=s versitygw --port 127.0.0.1:7070 posix <dir>` and `mkdir <dir>/lstore-test`, then run `AWS_ACCESS_KEY_ID=k AWS_SECRET_ACCESS_KEY=s AWS_REGION=us-east-1 WVLET_LSTORE_S3_TEST=s3://lstore-test/ci WVLET_LSTORE_S3_ENDPOINT=http://127.0.0.1:7070 ./sbt "engineJVM/testOnly *S3CompatibleStoreTest"` (unset `AWS_PROFILE`).
- The job also runs the flow run store (`S3CompatibleFlowRunStoreTest`), the flow stages of the runner (`S3CompatibleFlowStagesTest`) and of the server's pools (`S3CompatibleFlowPoolTest`, which starts `runner.py` processes and takes about 45 s: the server waits 20 s to call a killed querier lost).
- Timing and real AWS buckets are `ObjectStoreProbeTest`'s; see [the engine page](engine.md).

## Verification modes

`VerificationModesTest` (JVM) reruns spec/basic and TPC-H in other execution modes: parallel at any size, hash joins that stop after every 2 pairs (`wvlet.engine.joinStepPairs`, for tests only), sequential, spilling, without pruning, unoptimized, with random sets of optimizations off, and over other Parquet layouts. Each result must have the same raw values as the default mode (`RawRows`: types, value classes, scales, the sign of zero) in the same order of the ORDER BY columns, and the same rows as DuckDB. Each select item or aggregate computed alone must equal its column of the whole query (`Decomposition`, both without a LIMIT at the end).

- The report in `target/verification-modes/` counts, per mode, the queries compared, compared with the default mode only (DuckDB rejects them), empty, skipped with a reason, and failed. The floors on compared queries only go up.
- A failure prints the mode's disabled optimizations (`WVLET_ENGINE_OPTIMIZER_DISABLED` takes the same names), properties, and spill threshold.
- `WVLET_ENGINE_VERIFY=all ./sbt "engineJVM/testOnly *VerificationModesTest"` also runs TPC-DS and 20 random sets; with it, `EngineConformance.compare` reruns each query in every mode, so it works on any conformance class (`*ConformanceTest`). `EngineOptimizerToggleTest` then runs every query without each toggle instead, in the default mode only. Add `WVLET_ENGINE_PARALLELISM=<n>` for another thread count. Not for PR runs.
- The modes that would need a production hook, and what each would cost, are in [the plan](../plans/2026-11-29-verification-modes.md#modes-that-need-a-hook).

## Generated queries

`GeneratedQueryTest` (JVM) generates queries over tables of edge values (`generated/`), runs them on the engine and on DuckDB, and compares the rows. The expected rows come from `OracleSql`, which shares no code with Wvlet, so a wrong parse or binding can't hide on both sides. Routes: `flow` and `sql` run text on the engine, inline and over Parquet; `gensql` runs the SQL generated from the flow on DuckDB.

- PRs run only the first 300 fixed seeds, 40 of `SharingGenerator`, and 20 each of the correlated, aggregated, NaN, and volatile families, the known differences, and the seeded faults. The full run (6,500 fixed seeds with the floors, then 20,000 fresh ones) is too heavy for PRs: `generated-queries.yml` runs it nightly on main and on dispatch (`gh workflow run generated-queries.yml --ref <branch>`), and it isn't part of "CI passed". Dispatch it, or run `WVLET_DIFF_FULL=1 ./sbt "engineJVM/testOnly *GeneratedQueryTest"`, for a change of the parser, typer, SQL generator, optimizer, or engine, and for a new rule or floor of the suite.
- `GeneratedFlowTest` is a seed family of its own for the forms only flow has: models with arguments, vals, defs, fragments, methods, interpolated strings, and operators in any order. `FlowProgram` is the program with both its flow text (`FlowPrinter`) and its meaning as a `Query`, which `OracleSql` prints, so the expected rows depend on nothing Wvlet resolves. The names come from a small pool, so that a column, a val, a parameter, and an alias often share one. A seed has four programs, and the first that returns rows runs. PRs run 100 seeds and one seeded fault per kind of mistake (`FlowFaults`); the nightly run has 3,000 fixed seeds with a floor per form, then 5,000 fresh ones. Rows are compared, not the names of their columns, which `test _.columns` in the specs checks. The environment variables are the same, and the report is `flow-report.txt`.
- `WVLET_DIFF_CASES=20000` runs fresh seeds, and `WVLET_DIFF_SEED=<n>` replays one. A failure prints the reduced query and rows, both results, and the replay command; the report in `target/generated-queries/` counts every outcome.
- Only "compared" is evidence. Empty and all-NULL results, queries both reject, forms a language lacks, time-outs, and queries on which DuckDB disagrees with itself when its optimizer is off are counted apart. One side failing, and rows or column types differing, fail the test. Doubles must match exactly, except the results of `avg` and `/`.
- `KnownDifferences` holds the shapes the generator avoids. Each has fixed queries that must still differ exactly as recorded, so a fix fails the test until its entry and rule are removed. Adding an entry, or accepting a mismatch any other way, needs the maintainer's approval.
- Damaged SQL: Wvlet must reject what DuckDB rejects, or return its rows. Only Wvlet rejecting is counted, not failed. `DamagedSql` lists the shapes Wvlet is known to accept; they excuse neither differing rows nor words added at the end. On fresh seeds (`WVLET_DIFF_CASES`), other text that only Wvlet accepts is reported and doesn't fail; the fixed seeds stay strict.
- `FeatureFloors` holds the fewest non-empty comparisons per feature; they only go up. Only a cast or an operation alone in a select list, and casts under min or max, over one table without a filter (`mayFail`), may fail on both sides, and only on a value.
- Six families of queries: seeds below 3,700 are of `QueryGenerator` alone and keep their queries, and from there on every even seed is of `SharingGenerator`. It puts an expression and near misses of it (one thing changed, at any depth) where an engine may merge them: aggregates and FILTER, group keys, windows, OR branches, readers of one CTE, subqueries over one table. A new place where the engine matches expressions gets its shape there. One in ten of the odd seeds from there on is of `SharingGenerator.correlated`: correlated scalar subqueries of at most one row, where an item without an aggregate is NULL over no rows and an aggregate has its value over none. A scalar subquery needs `Query.isAtMostOneRow`, also while a failure is reduced: several rows are an error. Another one in ten is of `SharingGenerator.aggregated`: scalar subqueries and EXISTS whose item is an expression over an aggregate, some correlated by a constant. The last two put NaN in MIN, MAX, COUNT DISTINCT, and IN (`QueryGenerator.isNaNShaped`), and `random()` in correlated scalar subqueries (`isVolatile`). Damaged SQL is of the first family only.
- A new node of the query AST goes into `OracleSql`, `PlainSql`, and `WvletFlow`, and gets a seeded fault in `SeededFaults` when its meaning can be dropped.
- `MetamorphicOracleTest` checks the same queries against themselves on each route, so it also holds where DuckDB can't be the reference: TLP (a query without its WHERE returns the rows of `where p`, `where not p`, and `where p is null` together; plain selections only) and NoREC (`count(*)` of `where p` equals the rows whose projected `p` is true). A violation counts only when DuckDB keeps the relation on the same parts; a part that fails on the engine and runs on DuckDB fails the test too, by the rules of `GeneratedQueryTest`, which never runs these parts themselves. Other failing parts are only counted. PRs run the seeds `GeneratedQueryTest` runs on PRs; the nightly run takes its fixed seeds and 5,000 fresh ones. The fixed seeds of both leave out the NaN and volatile families; the fresh ones include them.
- `RuleAblationTest` runs the same queries with every optimizer rule on and with the rules that fired on the plan turned off (and the rules that need them, read from "Needs `x`" in `OptimizerOptions.scala`), on the flow and sql routes. Other rows fail the test, which names the smallest set of rules that changes them (`Reduce.ddmin`) and the side DuckDB disagrees with; so does a query that runs only with the rules on (not a time-out, nor a value error of a query that may fail on one). Queries with LIMIT are skipped. PRs run the first 300 seeds, 40 of `SharingGenerator`, and 20 correlated ones; the nightly run takes all fixed seeds of these three families.

## Fuzz tests

Fuzz tests change texts and bytes at random with uni-test. Each is named `*FuzzTest`, which `fuzz.yml` runs, except the one of statement requests in `StatementHandlerTest`.

- **Parsers** (`ParserFuzzTest`): any text must end in a plan or a syntax error, within 2 seconds, and a `.wv` text that parses must print as one with the same plan and comments, and print the same again. SQL converted to Wvlet must read as the same query too, or end in an error that names what Wvlet has no form of. `PlanShape` says when two plans are the same query: a new equal form of a printer goes there. SQL that parses must print for DuckDB, Trino, Snowflake, and Hive without a crash, and the text for DuckDB and Trino must read as the same query. The seeds are the texts under `spec/`. All of them are also formatted, and `spec/**/*.sql` converted to Wvlet, in each run.
- **Printed SQL** (`PrintedSql`): `PlanShape` writes a plan without positions, comments, quotes, and parentheses, and the shapes before and after printing must be equal. When a dialect needs another form of the same query, such as `trim(x from y)` for `trim(y, x)`, teach `PlanShape` that the two are the same. Text for Snowflake and Hive isn't read back, as `SqlParser` doesn't read their escapes.
- **Compiler** (`CompilerFuzzTest`): any `.wv` or SQL text must end in SQL or an error for its author, in every phase, for DuckDB, Trino, Snowflake, and Hive, within 2 seconds. An exception that isn't a `WvletLangException` is a crash, and so are `INTERNAL_ERROR`, `NON_RETRYABLE_INTERNAL_ERROR`, and `UNEXPECTED_STATE`, although `isUserError` is true for the last two. Random edits rarely parse, so `TextMutator` swaps whole tokens, expressions, and steps between the texts under `spec/`, and `CompiledText` has the tables they read. The test logs how many inputs reached the typer and SQL generation, and fails when too few do. A long list isn't a deep text: 100,000 items must compile. Save the text of a crash under `wv-compile/` or `sql-compile/`, not the crash file, which only replays while the generator stays the same.
- **Editor support** (`EditorFuzzTest`): completions, hovers, and definitions at any place of a changed or half-written `.wv` text must answer within 2 seconds, without a crash as the compiler's test defines it. The providers drop every error, so each `catch` there calls `IgnoredErrors.ignore`, where the test sees what was dropped.
- **Scala.js and Native** (`SavedInputsTest`): the saved texts of the parser and compiler tests run on every platform, as do deeply nested ones. There a stack overflow is matched with `StackOverflow()`, since on Scala.js it isn't a `StackOverflowError`. The fuzz tests of the compiler, the editor support, and the codecs are in test folders that the platforms share (the OLTP store and cluster messages: JVM and Native only), so `langJS/testOnly *FuzzTest` and `engineNative/testOnly *FuzzTest` run them. The jobs of `test.yml` leave them out, and `fuzz.yml` runs them every night. Two things only fail there:
  - Scala Native ends the process when a recursion through function values or overridden methods runs out of stack. Walk over a parsed tree with `SyntaxTreeNode.foreachNode`.
  - An index past the end of an array isn't an exception in the optimized code of Scala.js, but a wrong value. Read bytes that may be damaged with `CheckedBytes.byteAt`, and check a number from a file before using it as an index.
- **Files and messages** (`ReaderFuzzTest` and its subclasses): any bytes must end in a value or a `WvletLangException`, within 2 seconds, without allocating more than 8 MiB and 512 bytes for each byte read. The seeds are the golden databases under `spec/lstore` and values that the writers encode. Tests make checksums right after a change, since a checksum otherwise hides the reader behind it.
- **Queries on the engine** (`QueryFuzzTest`, in `fuzz/`): any query that reads and computes must end in rows or an error for its author, stop when it is interrupted, and leave no memory reserved and no spill file. `query-wv` changes the `.wv` specs that run. `query-odd` calls every function of the engine with odd values, types, and windows, on tables with NULLs and nested columns (`OddQueries`). Both fail when fewer than 100 inputs reach the engine.
- **Scans of damaged files** (`ScanFuzzTest`, in `fuzz/`): a query that filters, groups, and reads every column of a changed Parquet file, Iceberg metadata file, or gzipped CSV or JSON file must end in rows or in an error that names the file, within the limits of `ReaderFuzzTest`. An error about changed Iceberg metadata may name another path, since the metadata lists the data files. The seeds have the encodings and compressions that the engine and DuckDB write. A reader's error names its file through `FileErrors`.
- **Settings and the command line** (`ConfigFilesFuzzTest`, `ServerFilesFuzzTest`, `REPLFuzzTest`, `CommandLineFuzzTest`): any text of `profiles.json`, `wvlet.json`, or a file of the server must load or end in an error that names the file and hides its passwords. Any keys typed into the REPL must leave it running. `JsonMutator` changes whole values and keys, so that most files still parse. The tests never run what an input names: the REPL's queries, shell, and clipboard are stubs, and command lines are only parsed.
- A changed query could write a file, run a program, or open a connection, so `ReadOnlyPlan` refuses every plan that isn't on its list, before the query compiles and again before it runs. Add a new plan node to the list only if it can do nothing but read and compute, with a query in `ReadOnlyPlanTest`.
- **HTTP API** (`HttpFuzzTest`): any request to a running server must get an answer within 2 seconds that isn't a 5xx other than 501 and shows no stack trace, a refused one must change no token, project, or file, and no RPC method answers without a token. `HttpRequestGen` makes the requests from the types of the RPC methods, so a new method of a listed API is covered; list a new API or HTTP path there. Queries come from a fixed list that reads nothing. The work folder needs a `.wv` file, or the server uses `~/.cache/wvlet`.
- A new codec or file format gets a target there. Its reader checks each length against the bytes that are left before it allocates: `WireInput` in the engine, `TxnRecordCodec.readCount` in the OLTP engine.

- PRs run 1,000 inputs per target with a fixed seed, which takes a second. `fuzz.yml` runs each target for 5 minutes with a fresh seed every night on main, and opens the issue "Fuzz tests failed on main" when one fails. `gh workflow run fuzz.yml --ref <branch> -f seconds=600` checks a branch.
- `UNI_FUZZ_SECONDS=60 UNI_FUZZ_SEED=$RANDOM ./sbt "langJVM/testOnly *ParserFuzzTest"` runs longer locally. A failure prints a reduced input and saves it under `target/fuzz/` (`wvlet-oltp/.jvm/target/fuzz/` for the OLTP engine on the JVM).
- After a fix, save the input under `src/test/resources/fuzz/<target>/` with a name that says what it shows. Every run replays these files first.
- Random edits don't nest deeply. A construct that can hold itself gets a line in the tests of deep nesting, which run on a 1 MiB stack, as Linux gives threads.

## Wvlet corpus

`WvletCorpusTest` (JVM) runs the cases of `spec/corpus`: forms that SQL files can't express, such as pipe order, `where` after `agg`, models, and stdlib methods. A case is a query after a `-- case: name` line and `-- sql:` lines, whose SQL says which rows it must return.

- The SQL is written by hand, never converted from the query or copied from what Wvlet prints. DuckDB runs it over `tables.sql`, so the expected rows don't pass through Wvlet. `tables.wv` has the same rows.
- The query runs on the engine over inline values and over Parquet, and as generated SQL on a DuckDB without the tables. Rows, type classes (not widths or precisions), and the order of a final ORDER BY must be the same. Column names and the outcomes of `test` statements aren't compared.
- A case has one query, names everything it defines, and returns rows, unless the empty result is its point and `empties` names it.
- A case must be able to fail: check that the rows differ from those of the mistake it is about.
- A difference is fixed or filed, and the case stays out until then. Don't change the SQL to what Wvlet returns.

## sqllogictest corpora

`SqliteLogicTest` (JVM, `logictest/`) runs the sqllogictest files of SQLite that DataFusion keeps, at a pinned commit: queries and expected rows written by others, so the rows pass neither through our parser nor through DuckDB. DuckDB runs the statements and writes the tables to Parquet, and the engine runs the queries as SQL.

- PRs run the sample under `src/test/resources/logic-tests`. `SltRunnerTest`, which checks that the suite can fail, runs daily, as does the sample of `SqliteFlowLogicTest`. The whole corpus is too heavy for PRs: `logic-tests.yml` fetches it by git and runs it weekly and on dispatch (`gh workflow run logic-tests.yml --ref <branch>`), and it isn't part of "CI passed". Locally: `WVLET_SLT_FULL=1 ./sbt "engineJVM/testOnly *SqliteLogicTest"`, with `WVLET_SLT_WORKERS=<n>` for the number of JVMs, and `WVLET_SLT_SQLITE=<folder>` for a copy of the files. Workers are JVMs, not threads: compiling on several threads of one JVM isn't safe.
- A failure prints the file, line, SQL, both results, and the command that replays the query. `target/logic-tests/sqlite.txt` counts every outcome, with an example of each reason.
- Only "compared" is evidence. Empty and all-NULL results, rejections, exceptions, and skips (each by reason), and time-outs are counted apart. A rejection, or one of the few errors counted as exceptions, doesn't fail by itself: a query that stops working lowers `SltFloors`, the compared queries per folder, which only go up. In a run of DuckDB's whole corpus, every folder with a compared query needs a floor. A whole corpus also fails when more queries are rejected than `sqliteRejected` or `duckdbRejected`, since no floor counts a query without rows.
- These fail: rows that differ, the same values in a column of another type class, a time-out, an internal error (a bug of the compiler or engine by the rule of the fuzz tests, `QuerySurvival.isCrash`, also for a query that must fail), and a file that disagrees with both the engine and DuckDB. DuckDB is asked only when the engine's result isn't the file's. For that last kind the query also runs on DuckDB under the rules of the file's database (`SltDialect.rules`, e.g. integer division), and the report says whether one gives the file's rows and types.
- A query is skipped when it names a relation that isn't what the file says: a view, a table with types that Parquet changes, one a statement touched that went other than the file says, or one written from such a table. An unknown directive or control skips the rest of the file, because it may change what later records mean.
- The files aren't SQLite's word everywhere: DataFusion replaced results by its own errors, types, and in places values. Queries that expect its errors are skipped.
- `SltAccepted` holds the differences that don't fail, each with a narrow rule, a reason, and a ceiling in `SltFloors` that only goes down. In a run of the whole corpus the numbers must be equal, so that a fix takes its entry along. Adding one needs the maintainer's approval.

`SqliteFlowLogicTest` runs the same files with each query converted to Wvlet (`WvletGenerator`) before the engine gets it. The rows are still the file's, so they check the converter and the parser and typer of flow queries; DuckDB, the second opinion, gets the file's SQL. It has its own floors and report (`sqlite-flow.txt`), the same accepted differences, and a job of its own in the weekly workflow (`-f corpus=SqliteFlow`). Most converted queries are `from`, `where`, `select`, so forms that only Wvlet has need tests of their own.

### DuckDB's files

`DuckDBLogicTest` runs DuckDB's own `test/sql` at the tag of the DuckDB that the tests run on (bump both together, and sort what differs anew). The same runner, with these differences:

- The type letters of these files are only a number of columns, and their values are text. A query runs once on DuckDB, into a temporary table; its text is compared with the file as DuckDB's `result_helper.cpp` does, and then its typed rows with the engine's. So a compared query agrees with the file, but through DuckDB's types: unlike SQLite's files, the file's rows alone don't check the engine.
- Files of others run in a sandbox: DuckDB may read and write only the run's own folder, and loads no extension.
- `statement error` with a query is compared: "both fail" is weak evidence, since any error for the query's author counts, and "the engine accepts what must fail" is a difference.
- Skipped, by reason: what isn't a query (it runs, and what it changes is read), queries after a setting that changes what a query means (`DuckDBDialect.harmless` lists those that don't), macros, types of the file, collations, calls that aren't repeatable, and values inside lists that JDBC gives no text for. An unknown directive (`load`, `restart`, named connections, ...) skips the rest of the file, and `DuckDBDialect.excluded` names files that don't end or fill the heap, and `unstable` queries whose result is of the machine. The sample runs in JVMs of its own, so that what other tests left in theirs doesn't matter.
- A time limit that a file sets (`max_execution_time`) holds only while the file's own statements run. The runner's queries on that connection (listing tables, reading rows back, writing Parquet) run without it, since they would fail depending on the machine.
- Differences are listed one by one in `logic-tests/duckdb-known.tsv`, with their cause and a hash of the query and both results: a difference that changes is a new one. An entry that isn't seen any more fails, so a fix removes its entries in the same PR. `target/logic-tests/duckdb-differences.tsv` has every difference in that form, with the new ones marked, the SQL, and both results. Adding an entry needs the maintainer's approval.
- Floors are in `duckdb-floors.tsv` and only go up. The whole corpus takes minutes: `WVLET_SLT_FULL=1 ./sbt "engineJVM/testOnly *DuckDBLogicTest"` (`WVLET_SLT_DUCKDB=<folder>` for a copy of `test/sql`). In the weekly workflow it is a job of its own (`-f corpus=DuckDB`).

## OLTP simulation

The OLTP simulator (`OltpSim`, `OltpSimulationTest`), its seed sets, and its sweeps are on the [OLTP page](oltp.md#simulation).

## Bug replay and mutants

`replay/run.py` puts known wrong-result bugs and semantic mutants back on main, one at a time, and reports which tests notice. It is run by hand, not in CI; `--generated` runs only the generated queries, and counts only rows that differ or one side failing, and `--logic-tests sqlite,duckdb` runs only the sqllogictest corpora (with `--full` whole ones); see [`replay/README.md`](../replay/README.md) for the commands and [the first baseline](../plans/2026-11-29-bug-replay-baseline.md) for the results.

## Benchmark cells

`bench/run.py` A/Bs engine toggles on the bench hosts. A cell is one line, `suite queries sf heap toggles`, e.g. `tpcds q67 100 8g spilled_routing_remix`, with the options `jvms=2 runs=3 warm=1 spill=<bytes> need=<counter> timeout=<s>`. Use it instead of a new probe.

```bash
bench/run.py build                                         # kit of a clean commit in target/bench-kit/
bench/run.py submit <name> cells.txt --kit <kit> --screen  # one run per arm: counters and plan diff say which cells to time
bench/run.py submit <name> cells.txt --kit <kit>           # time them; the same command resumes
bench/run.py wait <name>                                   # fetch runs.tsv and verdict.tsv, exit with the result
```

- Each JVM runs four engines, `off`, `off2`, `on`, `on2`, under the host's lock. The cell stays on one host; no number is compared across hosts. `EngineCellBench` (`wvlet-bench`) runs one JVM; the kit is `bench`'s class path.
- Verdicts are computed (`judge`): an effect needs every JVM in the same direction, more than the A/A gap, and 5%. "path never ran": no counter or plan differs between on and off (`need=<counter>` names one that must be non-zero in an on run instead; `need=none` turns the check off). "no plans to compare": no counter moved and EXPLAIN failed at the cell's heap, so name a counter (`need`). "unclear: rerun with jvms=4": raise `jvms` in the cell and submit again with the same name.
- The rows of every run are compared with DuckDB's; a cell in which a run was not compared is FAILED. `match_ties`, `order_unverified`, and `empty` are listed apart. Exit code 0: nothing slower; 1: slower; 2: FAILED (rows, error, out of memory, missing runs, foreign JVM) or no plans to compare; 3: the driver failed.
- Hosts are in `~/.wvlet-bench/hosts.json` (or `WVLET_BENCH_HOSTS`), outside the repository: `{"gateway": <ssh name of the first host>, "hosts": [{"name", "ssh" (from the first host; empty for itself), "root", "java", "lock", "data": {"tpch-sf100": <folder>}}]}`. The first host is preferred and runs the driver. Parquet folders are `<root>/<suite>-sf<sf>` unless `data` names them.

## Running tests

- Debug logs: append `-- -l debug`, e.g. `./sbt "langJVM/testOnly *Test -- -l debug"`. SQL generator trace: `-L *GenSQL=trace`.
- `./sbt -Dx=y` does not reach the forked test JVM.
- Keep `--no-log-capture` in `build.sbt`. Without it, a log line of an interrupted test thread closes the connection of a forked test JVM to sbt under `CI=true`, and sbt loses the results of all later tests ([sbt/sbt#10225](https://github.com/sbt/sbt/issues/10225)): "Forked test process exited with code 0 before the test run completed".
- Plain `test` in engine, lang, and runner can skip classes as cached; run gates and spec classes with `testOnly`.
- Python SDK: quick tests run on every PR; full wheel tests run on tags, PRs labeled `test-wheels`, and a weekly schedule. Add the label for platform-specific changes.

## Hive

`HiveConnectorTest`, `HiveBasicSpec`, and the Hive tests of `StdLibAgreementTest`, `TPCHAgreementTest`, `EligibilityAgreementTest`, and `EngineMoveTest` need a HiveServer2, named by `WVLET_TEST_HIVE=<host>:<port>`, and skip without it. The daily tests start one in a container. Locally:

```bash
docker run --rm --name wvlet-hive -p 127.0.0.1:10000:10000 -e SERVICE_NAME=hiveserver2 -e TZ=America/New_York \
  -e SERVICE_OPTS=-Dhive.server2.async.exec.threads=2 apache/hive:4.2.1
WVLET_TEST_HIVE=localhost:10000 ./sbt "runnerJVM/testOnly *HiveConnectorTest *HiveBasicSpec"
# The tables of TPCHAgreementTest
.github/scripts/copy-tpch-to-hive.sh wvlet-hive
```

`EligibilityAgreementTest` generates queries, asks `EngineEligibility` which of them may move, and compares the rows of those on both engines, over tables with NULLs, empty text, emoji, and the largest numbers. Run it after any change of that check, with more queries than the default: `WVLET_ELIGIBILITY_SEED=2 WVLET_ELIGIBILITY_QUERIES=40000`, set before sbt starts. A newly allowed form must also be one that the generator makes. The differences are in `target/eligibility/`.

Keep `hive.server2.async.exec.threads=2`, which runs one statement at a time: Hive's check of idle sessions holds one of the threads for good, so with 1 no statement runs. In this image every Tez task runs in the JVM of HiveServer2, where Hive 4.2.1 keeps the thread pool of map joins in a static field: each task that starts replaces it, and each task that ends shuts it down. With statements side by side, a map join can fail with `RejectedExecutionException` in `ObjectCache.retrieveAsync`, which looks like a difference between engines.

The server takes about 20 seconds to answer, also after it opens the port. The image runs on x86 and ARM. A test that needs rows to be right on Hive goes here: `HiveSyntaxTest` and `SqlHiveSpec` check only that SQL parses.

## Tests on another machine

`scripts/remote-test` runs the tests of the working tree, uncommitted files included, on the ssh host named by `WVLET_TEST_HOST`. The host needs Linux, Docker, git, and Python 3. Use it before merging a PR into `develop`, and for suites too heavy for a laptop. No check requires it, so work goes on when the host is down.

```bash
export WVLET_TEST_HOST=<ssh host>
scripts/remote-test 'runnerJVM/testOnly *FlowTest'   # sbt commands
scripts/remote-test --full                           # format, compile, and the tests of CI's five "Scala 3" jobs, in three shards
```

- `--full` compiles once, then runs the shards side by side with the selections of `test.yml`, where `others` includes `server` and `cli`. It doesn't cover Scala.js, Scala Native, or the docs, which only full CI runs. Sources that passed aren't run again without `--force`.
- A run of sbt commands fails when a pattern of a `testOnly` matches no class with a test. sbt itself succeeds then.
- Gate: `python3 -m unittest discover scripts/test` tests `host.py`, `remote-bench`, and `project/release.rb`, and "Develop check" runs it when one of them changes. Keep `scripts/remote/` free of folders: `remote-test` and `at-commit` hash each file in it.
- Each step runs in a container without credentials, with a copy of the sources and of the caches. `fsync` does nothing in it (`libeatmydata`): thousands of small synced writes of the log store's tests took minutes, and up to three times as long beside other runs. The containers can reach the network, the local one included, so don't run code you wouldn't run on the host, such as a PR from a fork.
- `config.json` in the host's folder (`~/wvlet-test`) sets `lock` and `slots`. Test runs hold the lock file shared (`flock -s`), up to `slots` at a time, and a benchmark holds it alone (`flock <lock> <command>`). A test run doesn't overtake a benchmark that waits. Don't wrap `remote-test` in `flock`.
- **Through the job queue.** Set `WVLET_TEST_QUEUE` to the URL of a wvlet server that has the hosts among its [machines](jobs.md#tasks-on-machines), and `WVLET_TEST_MACHINES` to their names there with their ssh hosts, such as `m1=host1 m2=host2`. The run is then a task: it takes the first machine with room, says why it waits, `wvlet server job list` shows it with the labels `branch`, `commit` (`-dirty` with uncommitted changes), and `tests`, and Ctrl-C cancels it. It asks for 6 CPUs and 16 GB, or 21 GB for `--full`. That is what a run uses, so three `--full` runs fit on a machine that offers 20 CPUs and 64 GB; the limits of its containers add up to more. `WVLET_TEST_MACHINE=m1` keeps it on one machine.
  - The script first reads `~/.config/wvlet/remote-test.env` when there is one, so that every checkout on a computer uses the same queue. Write its lines as `: "${WVLET_TEST_QUEUE:=http://localhost:9191}"`, so that a variable set by the caller wins, and read the key from a file: `export WVLET_SERVER_TOKEN="${WVLET_SERVER_TOKEN:-$(cat <key file>)}"`. `WVLET_TEST_SETTINGS=/dev/null` ignores it.
  - A machine that gets [only the tasks that name it](jobs.md#tasks-on-machines) runs a test when it is large enough and has no task at that moment. Otherwise the run waits for the other machines. `remote-bench` uses such a machine only with `-m`.
  - The sources go to every connected machine of the list before the run is submitted. A host that can't be reached after three tries is left out. Unless all machines of the server that take unnamed tasks have the sources, the run is pinned to the least busy one that does.
  - When the server is down or no runner is connected, it takes the lock of `WVLET_TEST_HOST` (default: the first host of the list) as before.
- **From a flow.** [`at-commit`](../scripts/runner/at-commit) runs the same tests on the machine it is started on, for a pushed commit instead of the working tree. It is for tasks and for [`sh"..."` stages](jobs.md#flow-runs), which name a commit and have no checkout:

  ```wvlet
  flow test_commit(commit: string) with { concurrency: 2 } = {
    stage full with { cpus: 6, memory: '21GB', timeout: 45m } = sh"at-commit ${commit} --full"
  }

  -- One command per suite; only those that failed run a second time
  flow test_suites(commit: string) = {
    stage suites = from [['langJVM/test'], ['runnerJVM/testOnly *Flow*']] as t(suite)
    stage shard with { cpus: 6, memory: '16GB', timeout: 45m, retries: 1 } =
      from suites | for each _.suite sh"at-commit ${commit} ${_.suite}"
    stage failures if shard.failed = from shard | where state != 'succeeded'
  }

  -- Finds what fails only now and then
  flow nightly with { schedule: cron('0 3 * * *'), timezone: 'UTC' } = {
    stage full with { cpus: 6, memory: '21GB', timeout: 45m } = sh"at-commit develop --full --force"
  }
  ```

  - Copy the script to a folder in the `PATH` of the runner's account. It takes `host.py` from the commit, so it rarely changes. It fetches the branches into the same `repo.git` that `remote-test` uses, and both skip a `--full` run of sources that passed.
  - It refuses a commit that is on no branch of the repository. GitHub also serves the commits of forks by id, and those must not run on the machines.
  - `at-commit --resolve <name>` only fetches a commit and prints its id, by the same rules.
  - Give a commit id, not a branch, when several stages must test the same sources.
  - Gate: `./sbt "server/testOnly *AtCommitTest"` (Linux only).
- **Take the machine alone only for a timing that is published or decides something**, such as an A/B or a threshold. Builds, data generation, correctness sweeps, smoke tests, and a first look at whether a scale fits share it: `scripts/runner/share-machine <lock file> <command>`, or `wvlet server job submit` without `--exclusive`. Say with `--cpus` and `--memory` what the command uses. Split a script that does both, so that it holds the machine alone only while it measures.
- **Benchmarks through the queue** need the machine alone: `wvlet server job submit --exclusive --name '<what it measures>' --label pr=<n> --time-limit 30m -C <checkout> '<command>'`. A script that locks the machine itself must lock `"$(scripts/runner/bench-lock <lock file>)"`, as `pg-host-bench.sh` and `cdp-bench-chunks` do. Otherwise it waits for the lock that its own task holds. `bench/run.py` measures on two hosts at once and takes their locks for each JVM, beside the queue. Without `-m` it takes the first free machine. Run both sides of an A/B in one task (see "Comparing separate tasks" below). Name a machine (`-m m1`) only for what exists on one, such as its GPU or a database loaded there, and for a published number, which names its host.
- **A benchmark of commits on either machine:** [`scripts/remote-bench`](../scripts/remote-bench) needs no folder made by hand. It builds pushed commits and runs a command with each, in turns:

  ```bash
  scripts/remote-bench A=origin/develop B=HEAD --name 'q9 join order' --time-limit 15m -- \
    'engine-bench tpch --sf 10 --data-dir $TPCH_SF10 --queries q9 --engine-only --heap 24g --out-dir $OUT'
  ```

  - It submits a build task for each connected machine, which shares it, and then the benchmark, which has the machine alone. The builds are older in the line, so no machine is kept free for a compiler. A finished build is used again.
  - The output has the machine's name, the totals of each side, their ratio round by round, and the queries that moved by 5% or more in every round. It understands the reports of `engine-bench`, and compares the time of the whole command for others. The reports come back to `target/remote-bench/<job>`. A flow gets a JSON line per side, round, and query in `$WVLET_OUTPUT`.
  - A query that got slower may only have met a smaller heap: G1 shrinks the heap after a marking cycle, and an unrelated change can move that cycle from after a query to before it. If the plans (`--explain`) and `engine_alloc_mb` are equal and `engine_gc_ms` isn't, repeat the run with `--jvm-opt=-XX:MaxHeapFreeRatio=100` for all sides, which keeps the heap. Report both runs.
  - The tasks have the labels `tool=remote-bench`, `branch` (the current one), and `commit` (that of the last side).
  - `--smoke` tries a command beside other work. Do this first, so that a typo doesn't cost a turn. `A=<commit> B=<commit>` with the same commit shows the noise.
  - `-m <machine>-bench` uses the benchmark cores under the rule below.
  - On a machine, [`bench-commits`](../scripts/runner/bench-commits) does the work. Copy it and `at-commit` to `~/.local/bin` of the runner's account. Its folder is `~/wvlet-bench`: `config.json` (`{"machine": <its name in the queue>, "java": <JDK folder>}`), `builds`, `results`, and `data`, where `data/tpch-sf10` becomes `$TPCH_SF10`. The data must be the same bytes on all machines (`SHA256SUMS` in each folder) and read-only. Builds that nobody used for 14 days and results of 30 days are deleted; only folders with its marker file are.
  - `bench/run.py` stays the tool for toggles within one build.
  - Gate: `./sbt "server/testOnly *BenchCommitsTest"` (Linux only).
- **A change of the scanners or parsers** compares two builds with `engine-bench`:
  - `parse-dump --out-dir <folder>` writes the tokens, plans, spans, and comments of every text under `spec/` and of the standard library. `diff` the files of both builds, made with the same `--spec` and `--stdlib`: only differences made on purpose may show.
  - `parse` times the first pass in a new JVM, the warm parse, and the scan, with the bytes allocated per character. Prefix it with `taskset` on a machine with slower cores: it uses one thread. `CommentAttachmentTest` checks which node gets a comment.
- **Comparing separate tasks.** Two machines of the same model, each alone, are as close as two tasks on one of them. On either, compare only the totals of a suite, and only for differences well above 5%. Single queries of the same build differ by 10% and more between tasks, so for those run both builds in one task and look at what moved in every round. This was measured with `engine-bench` on TPC-H and TPC-DS SF10, not with `cdp-bench` or other hardware. Published numbers keep their setup and name their host.
- **An A/B can run beside tests**, on the machine's [benchmark cores](jobs.md#benchmark-cores): `-m <machine>-bench` instead of `--exclusive`. Only one that alternates both sides (A B A B …) for at least 5 rounds within one task and looks for a difference of 5% or more. A first look at a single number, a published number, and a closer comparison need the machine alone.
  - The reason: beside `remote-test --full`, TPC-H SF10 took 3% longer on average, 5 to 8% while all three shards were busy, and 11% at worst. Alternating rounds meet the same load, so a build differed from itself by at most 2.9% over 5 rounds (109 timings on 2 runs, 2026-12-24).
  - `cdp-bench` wasn't measured beside `--full`, so its timings need the machine alone.
  - Compare such a timing only with others on the same cores: 10 of 20 cores took 24% longer. Throw a run away whose output ends with `DISTURBED`.
  - `--full` fits its step limits on the other cores (`engine-io` took 14.9 of 18 minutes before some of its packages moved to `engine`), and one runs beside a benchmark at a time.
- An ARM host skips what has no ARM binaries. A pass there doesn't replace full CI.

## Test tiers

Where a test runs depends on what only it can find and on what it costs:

- **Full CI** ("CI passed", on each PR into main and on `develop`): the default, and the only tier for a test that compares the engine's rows with an independent oracle, a ratchet, or a golden plan (one exception: the sample of `SqliteFlowLogicTest`, whose queries and rows `SqliteLogicTest` checks on PRs, so only a bug of the conversion or of flow typing waits for the daily run). The engine is tested on the JVM; on JS and Native its tests are compiled and linked but not run (`testOnly -wvlet.lang.engine.*`), and the runner's, CLI's, and playground's tests run it.
- **Daily** (`daily-tests.yml`): the engine's shared tests on JS and Native, and the JVM tests tagged `Integration` (uni-test's tag, `test("name", Integration)`): suites that take Wvlet or SQL text through the compiler to the engine, and check only that queries run or return rows, that test a test suite, or that repeat a PR test's input by another route. `./sbt "projectJVM/testOnly * -- --tags integration"` runs them. Local `test` and `testOnly` run them too; only the PR jobs pass `--exclude-tags integration`. A suite's constructor runs even when its tests are excluded. The daily run also gives the SQL generated for Hive from `spec/sql/tpc-h`, `spec/sql/tpc-ds`, and table values to Hive's own parser (`HiveSyntaxTest`, which checks the syntax only and is pending elsewhere). Run it locally after a change of the SQL for Hive: `.github/scripts/fetch-hive-parser.sh target/hive-parser`, then `HIVE_PARSER_LIB=target/hive-parser JVM_OPTS="-Xmx4g --add-opens=java.base/java.net=ALL-UNNAMED" ./sbt "langJVM/testOnly *HiveSyntaxTest"`.
- **Daily** (`quint.yml`): every check of the [Quint specs](../formal/quint/README.md) and new random traces on the Lean models. A PR that changes the specs runs the small checks.
- **Nightly or weekly** (`generated-queries.yml`, `fuzz.yml`, `logic-tests.yml`, `native.yml`): full corpora, fresh seeds, and all native platforms.
- **Weekly on a Spark**: the cdp-bench tests that need `WVLET_CDP_BENCH_FULL=1`, which take too long for any CI job. They check correctness only, not speed. `WVLET_TEST_HOST=<ssh host> wvlet-bench/scripts/cdp-bench-weekly` runs each of them in its own [`remote-test`](#tests-on-another-machine), so none holds the host's lock for longer than 30 minutes. A test that fails, is skipped, or gives no result, for example because the host is down, opens the issue "Weekly cdp-bench tests failed" or comments on the open one. The machine that starts it needs a signed-in `gh`, and must be on; the test host needs no credentials. `--latest` is for a scheduled run in a clone of its own: it checks out `origin/develop` first, and also reports a run that couldn't start. A run ends after 24 hours at the latest. `--only <text> --dry-run` runs some of the tests without posting anything.
- **Quarantined**: a test that fails on main by timing, not by a change, gets uni-test's `Flaky` tag (`test("name", Flaky)`), which reports its failure as skipped. The PR that tags it names a tracking item, and the PR that fixes the test removes the tag.

A PR into `develop` runs none of these tiers, only [the short check](#develop-and-main), which repeats the tests it changes. Where this page says what PRs run in `test.yml`, it means full CI.

A failure of a lower tier is found after `main` moved. A failed scheduled daily run opens an issue ("Daily tests failed on main"), or comments on the open one; close it once the tests are fixed. `fuzz.yml` and `quint.yml` do the same. Nothing reports the other nightly and weekly runs in GitHub Actions. So run the `Integration` tests before merging a change of what they test (`logictest/`, `TpcdsGen`, `WvletGenerator`), and `engineJS/test` and `engineNative/test` for a change of the engine's `.js`, `.native`, or `.jvm-native` sources, or of numeric and text formatting. Or dispatch it: `gh workflow run daily-tests.yml --ref <branch>`. A test is tagged `Integration` with the reason in the PR, and never because it fails.

## develop and main

PRs go to `develop`, except docs-only ones, and `main` is always a commit that passed full CI.

- A PR into `develop` or a series' `topic/<name>` branch runs one job, "Develop check" (`develop.yml`): the format, the JVM projects compiled with their tests, [the JVM test classes that the PR adds or changes](#changed-tests), the tests of `scripts/`, and the format of the docs' "not released yet" marks, each only when its files change. Workflows with path filters of their own (`native.yml`, `formal.yml`, `quint.yml`, `cli-node.yml`, the SDKs) run too. It doesn't compile Scala.js or Scala Native, or run a Scala test that the PR doesn't change, so run those your change can affect first.
- A push to `develop` runs full CI (`test.yml`), one run at a time. PRs merged during a run are tested together by the next one. A run that hangs holds back every later one, so each of its jobs has a time limit.
- `promote-main.yml` moves `main` four times a day (05:17, 11:17, 17:17, and 23:17 UTC, often later since GitHub delays scheduled runs) to the newest `develop` commit whose push run of `test.yml` passed. The 17:17 run comes before the nightly runs on `main`. It runs from `main`, so a change of it takes effect once promoted.
  - It opens a PR from the branch `promote-main`, which points at that commit, then pushes the same commit to `main`, and GitHub marks the PR as merged. The push isn't forced: git refuses it when `main` has a commit that `develop` lacks, and the ruleset when "CI passed" isn't on the commit. It is a fast-forward, so `main` needs no second run.
  - Never merge that PR with the button or auto-merge. GitHub's squash and rebase write new commits, which `develop` lacks.
  - `GITHUB_TOKEN` owns the PR, so its workflows wait for an approval that nobody needs to give. Opened by the app, it would run full CI again. The app only pushes `main`, since a push with `GITHUB_TOKEN` starts none of `main`'s workflows.
  - It does nothing when no newer commit passed, or while `merge-main.yml` or the CI run after it is still going. An open promotion PR is reused, and one that is a draft, has changes requested, or lacks a required review is left alone. To stop promotions, run `gh workflow disable promote-main.yml`.
  - A failed scheduled run opens the issue "Promote develop failed on main", or comments on the open one. GitHub may refuse a commit that changes workflow files, since the app has no Workflows permission. Then push by hand as below, or grant the app that permission and add `permission-workflows: write` to the token step.
- To move `main` now, run `gh workflow run promote-main.yml` (`-f dry_run=true` only prints the commit), or, if the workflow can't, push by hand. Neither needs the maintainer's approval: the PRs were approved when they were merged into `develop`, and full CI passed on the commit.

```bash
git fetch origin
sha=$(gh run list -R wvlet/wvlet -w CI -b develop -e push -s success -L 1 --json headSha -q '.[0].headSha')
git push origin "${sha:?no passing develop run}:refs/heads/main"
```

- Docs-only PRs (only `website/`, about what `main` already does) target `main`, which deploys the site (`website.yml`). Dependabot, Scala Steward, and forks open PRs into `main` too. They run full CI, whose path filters skip what a docs change can't affect.
- After one of them is merged, `main` can't be fast-forwarded until it is merged into `develop` with a merge commit. A squash or a rebase of it doesn't help. `merge-main.yml` does that on each push to `main`: it runs "Develop check" on the merge commit in a `merge-main/<run id>` branch, whose push starts it since GitHub doesn't count a `workflow_dispatch` run as a required check, then pushes that same commit to `develop`. `main` can move again once a `develop` run that includes the merge passes.
- `merge-main.yml` fails when `main` and `develop` conflict, when the check fails, or when the merge changes a workflow file, which its app may not push. Then merge by hand: open the merge commit as a PR into `develop` for its check, then push that same commit to `develop`.
- To move a PR from `main` to `develop`, change its base (`gh pr edit <n> --base develop`), then merge `origin/develop` into its branch and push. Without the push, GitHub keeps the merge with the old base, and the required "Develop check" doesn't start.
- A failure on `develop` holds back every later PR. Fix it within about 30 minutes, or revert the PR that caused it.

### Changed tests

After the compile, "Develop check" runs the JVM test classes in the files that a PR adds or changes (`scripts/flaky/changed.py`), so that a broken or flaky test shows before it holds back `develop`.

- One sbt session runs all of them up to 10 times in turn, and ends after 5 minutes. Any failure fails the check. Running out of time doesn't: the job's summary says how many rounds passed, or which classes didn't start, and full CI runs every test after the merge.
- It leaves out tests tagged `Integration`, the tests of Scala.js, Native, the UI, and the GPU module, and the suites that inherit from a changed abstract class.
- A changed `.wv` spec file or main source starts no test.
- To run it locally on what you committed: `python3 scripts/flaky/changed.py --base "$(git merge-base origin/develop HEAD)"`.

## CI runner budget

The wvlet org's Free plan runs at most 20 GitHub-hosted jobs (5 macOS) at once, shared by every PR and every push to `develop` and main, so CI time is mostly time spent waiting for a runner. Keep the number of jobs per push low:

- The main ruleset requires one status check, "CI passed" (the `ci_passed` job in `test.yml`). It fails when any job it `needs` failed or was cancelled; a job skipped by its path filter passes. `test.yml` calls the doc and VS Code workflows (`workflow_call`), so their jobs are part of it. A new PR check goes into `test.yml` or a workflow it calls, and into `ci_passed`'s `needs`, never into the ruleset.
- `test.yml` and `native.yml` set `concurrency` keyed on the PR number with `cancel-in-progress` for `pull_request` events, so a rebase or new push cancels the older run. `test.yml`'s runs on `develop` share one group without cancelling: one runs, and only the newest waits. `native.yml`'s runs on main and tags use `run_id` as their group, so they are never cancelled. A called workflow has no `concurrency` block: it shares the caller's `github.workflow`, so the same group would cancel the caller.
- The JVM tests run as five "Scala 3" jobs side by side, each with a limit of 30 minutes: `engine-io` runs the engine's `distributed` and `catalog` packages (`ENGINE_IO` in `test.yml`), `engine` the rest of the engine, the GPU module, and `engine-bench`'s tests (`bench/testOnly wvlet.lang.engine.bench.*`, which `others` leaves out by package), `server` the package `wvlet.lang.server`, `cli` the packages of the CLI and of `wvlet-runner` (`CLI` in `test.yml`), and `others` every other JVM test. A new engine package lands in `engine`; move it to `ENGINE_IO` when `engine` grows past the others.
- `native.yml` builds `wvcLib` on mac, linux-arm64, and Windows only in its nightly run and on manual dispatch. Pushes to main build linux-x64; PRs build linux-x64 only when they touch `wvc/`, `wvc-lib/`, `sdks/python/`, `sdks/rust/`, `native.yml`, `project/`, `*.sbt`, the Nix flake, or `SCALA_VERSION`. The two "Scala Native" jobs in `test.yml` (part of "CI passed") compile every Native project but `wvcLib`, and test all of them but the engine: `wvcLib` has no Scala tests, but its test task would link the whole library, and `daily-tests.yml` links and runs the engine's. To check a branch on every platform, run `gh workflow run native.yml --ref <branch>`. `v*` tags also run the full matrix, which packages and smoke-tests `libwvlet` for the release (10 jobs, 2 on macOS); see [releasing](releasing.md#libwvlet-packages). Full runs build Linux on Ubuntu 22.04 without Nix.
- The "Scala Native" tests run as two jobs side by side, since each project's test program takes one to three minutes to link and only one links at a time: `cli` tests `wvlet-lang`, `wvlet-cli-core`, and `wvc`, and `others` every other project but the engine (`projectNativeCli` and `projectNativeOthers` in `build.sbt`). A new Native project lands in `others`.
- Each "Scala Native" job's 16 GB hold sbt and every native test program at once, as finished programs stay alive while later ones link and run. So each part has a limit, and raising one needs a look at the sum:
  - `GC_MAXIMUM_HEAP_SIZE=2g` for each test program. 1g is too little for the tests of `wvlet-oltp`. A test that outgrows the cap fails with "Scala Native heap space": reduce its data or raise the cap. Fragmentation gives the same error with most of the heap free, since the GC doesn't move objects: a kept object in each block of 32 KB leaves no room for a large array. `SCALANATIVE_GC_LOG_LEVEL=debug` prints the used memory and the partly used ("Recycled") blocks. The daily job runs the engine's `exec` tests in a process of their own for this reason.
  - `-Xmx3g` for sbt, which is enough only with one link at a time (`NativeTags.Link` in `build.sbt`). "GB free of" warnings in the log mean that the links have outgrown it; an `OutOfMemoryError: Java heap space` follows.
  - Linking everything in an earlier sbt command doesn't help: the test task links again.
  - A hang without logs ("The hosted runner lost communication" or "exceeded the maximum execution time") is likely the machine's memory: the job's `timeout-minutes` ends it but does not recover the logs.
- The "Syntax highlighters" job in `test.yml` builds and tests both `highlightjs-wvlet` and `prismjs-wvlet`. A small check that needs no workflow of its own goes into `test.yml` with a filter in its `changes` job: a called workflow takes a runner on every push just to evaluate its path filter.
- Only runs on `main` save sbt caches: `sbt-cache.yml` the shared one, and `native.yml` those of the platforms that only its full runs build (`cache-read-only`). Another branch or tag restores `main`'s, and no other ref could read a cache of its own. The repository's limit is 10 GB.
- A matrix lists only the entries that run (see `native.yml`'s "Plan platforms" step). A job with every step skipped still takes a runner.
- Only full-matrix `native.yml` runs upload libwvlet packages (`libwvlet-*`, `verified-*`, kept 7 days). The Python workflows take the newest `verified-*` from main; see [Python wheels](releasing.md#python-wheels).

## Code scanning

GitHub's CodeQL scans `main` and PRs into it (the default setup, in the repository's settings). It doesn't scan `develop` or PRs into it, and CodeQL can't read Scala.

- `code-scan.yml` scans PRs into `develop` and `topic/<name>` with the same queries, when they change workflows, JavaScript, TypeScript, HTML, Python, or C. It fails on any finding, so `develop` stays without one. It isn't a required check: auto-merge doesn't wait for it, so wait for it yourself before merging.
- By hand: `scripts/code-scan`, about half a minute.
- Fix the cause of a finding. For a false alarm, add its rule and file to `false_alarms` in the script, with the reason, and dismiss the alert with the same reason once it shows on `main`.
- A workflow that runs code of another branch than its own, such as `develop`'s in a scheduled run of `main`, sets `cache-mode: read`. Otherwise that code can save a cache that `main`'s jobs restore. CodeQL and actionlint 1.7.12 don't know the key: CodeQL still reports the job, and actionlint calls the key unexpected.

## Flaky tests

`flaky-tests.yml` finds tests that fail on `develop` or `main` without a cause in the change, runs them again, and proposes a fix of one as a draft PR into `develop`. It never merges, and never quarantines or skips a test. The scripts are in `scripts/flaky/`.

- **Switch:** the repository variable `FLAKY_TESTS`. Unset: the schedule does nothing. `report`: finds and reproduces. `repair`: also starts the agent and opens PRs. `gh workflow run flaky-tests.yml -f mode=report` runs it once, and `-f key=<key>` runs one test of an earlier report again.
- **Budget**, in the workflow's `env`: daily, the last 7 days of runs, 2 tests with 15 minutes of runs each, one agent run (60 turns, 30 minutes), and at most 2 open repair PRs. That is at most 2 runners at once.

| Step | What must hold to go on |
| --- | --- |
| Find (`detect.py`) | The run tested a push to, or a schedule of, `develop` or `main`. Cancelled runs count for nothing. The test failed in single runs, and passed in the next one ("suspect"), or passed and failed on one commit ("same-commit"). |
| Reproduce (`reproduce.py`) | The test both passes and fails on one commit of `develop`. Every second call runs with busy cores. If it always fails, it is a regression; if it never fails, the evidence isn't enough. |
| Repair (`repair.md`) | The agent names a cause, and `repair.py check` accepts the patch: existing Scala files of `wvlet-*` only, no assertion or test changed or removed, no `Flaky`, skip, retry, sleep, or swallowed exception, nothing near floors or known differences, and at most 5 files and 200 lines. It reads text only, so the reviewer still looks for a weakened test. |
| Check the fix | The test passes as many times in a row as chance would allow in 1 of 20 cases at its old rate of failures. |
| Propose | A draft PR with the failures, the counts, the commands, and the cause. Full CI starts on the branch, without the "Scala Native" jobs. A maintainer checks the cause, marks the PR ready, and merges it. |

- The other verdicts are never tried: "regression" (failed in 2 or more runs in a row), "build", "infrastructure", "unexplained" (a job failed without a failed test, such as a mistake in a workflow's script), and "insufficient" (no later run yet).
- No test is tried while an open PR changes its file, or when a repair, a repair PR, or a reproduction that found no flake is newer than its last failure. One that was shown to be flaky stays first in line for a repair.
- **What each job may do.** Logs are data: a name from one goes into a command only after `ci_logs.safe_*`. The jobs that run code of the repository have no secret, a read-only token, and no right to save a cache. The agent's job has the agent's credential, and the agent has no shell and no network. The job that writes runs only git, `gh`, and the check of the patch, whose digest comes from the agent's job. Keep these apart when you change the workflow.
- The evidence (the report, each run's log, the patch, the diagnosis) is in the run's artifacts for 90 days, also when no PR is opened.
- The tests of "L-Store on S3" can't be reproduced by it, as they need an S3 server.
- To see what it says about a run: `python3 scripts/flaky/detect.py --run <id>`. A run of a PR is only shown, never tried. To reproduce by hand: `python3 scripts/flaky/reproduce.py target/flaky/candidate-<key>.json`.
- Gate: `python3 -m unittest discover scripts/flaky/test`, which "Develop check" runs when `scripts/` or `flaky-tests.yml` changes.

# Embedding the engine

This page owns the public API for running Wvlet queries in an application's process, and the result contract every language binding returns. The plan and order of the bindings are in [`plans/2026-11-26-embedded-engine.md`](../plans/2026-11-26-embedded-engine.md). The facade lives in `wvlet-runner`, over the CLI's session, rather than on `WvletEngine`, so that a binding runs the statements the CLI runs and returns the same rows and errors: bindings marshal arguments and results and add no query logic.

## API

- `wvlet.lang.embedded.WvletEmbed` (`wvlet-runner`, shared code, so it builds for JVM, Scala.js, and Scala Native) is the one entry point. It wraps a `WvletEngineSession` and a `PlanExecutor` on that session, the same path a `wvlet` connector without a host takes in the CLI.
- Its compiler uses the session's compile-time catalog as the default catalog, so saved tables are typed at compile time on every platform. `PlanExecutor`'s `initialEngineSessions` makes the executor run on that same session.
- The last query of a call returns every row (`PlanExecutor.FinalQueryOutput`); earlier queries of the call keep only 100 rows, since no call returns them.
- `query` throws `WvletLangException` for a compile error, a failed statement, and a failed `test`; errors nested in `PlanResult` and `QueryResultList` are found by walking the results in statement order.
- Data is managed with Wvlet statements (`from '<file>'`, `model`, `save to`, `create table`, `import database`, `use`); the API is `open`, `query`, and `close`, in every binding, and the Scala API adds `openQuery` for results larger than the heap. Add statements, not API calls, for new data operations. `query` takes an optional `QueryLanguage` (Wvlet by default), for clients that send SQL ([plan](../plans/2026-12-11-embedded-jdbc-driver.md)).
- `QueryLanguage.Auto` picks the language by parsing: text one parser accepts is in that language. Text both accept is Wvlet, unless the Wvlet parser splits it into more statements, since lowercase `select a from t where …` parses as `select a` and `from t …` in Wvlet, and `select s"${x}"` parses as SQL with another meaning. When both reject a text, the error comes from Wvlet if its first keyword starts only Wvlet statements (`WvletEmbed.looksLikeWvlet`). `WvletEmbedLanguageTest` checks every spec file is detected as its own language, or means the same in both.
- SQL text keeps no definitions. Kept models are listed as `VIEW`s in the engine's `information_schema` (`EngineCatalog.setViews`), with `information_schema.columns` for tables and views; the in-memory catalog's name, `memory`, qualifies table names like the session's own catalog name (`WvletEngineSession.tableKey`).
- An engine is one session, like a REPL. It keeps each definition (`model`, `type`, `table`, `extend`, `val`, `def`, `flow`, with its `package`) of a successful call as a unit of its own, keyed by kind and name (an `extend` also by its type class), and releases the call's unit, so earlier queries and `save to` don't run or compile again. An `import` applies to its own call only. A call releases the units it redefines before compiling, so name lookup finds one definition of each name. The variants of a `def` for several engines (`in trino`) and its overloads share a unit, where a later call replaces those for the same engines. The other definitions are typed again, as they may use the new ones. A failed call restores them and keeps none of its definitions. Only the call's own compile errors fail it (`reportErrorsInContextUnit`), so a broken earlier definition fails only the queries that use it.
- `registerFunction` adds a user-defined function to the session, as a declaration unit kept beside the definitions and an entry of the engine's catalog ([UDFs](udf.md)).
- `open(baseDir, profile)` adds a profile's connectors; see [Profiles](#profiles).
- Every binding has the options below under these names, in its language's own style. A new option is added here first. The Rust crate has a function per language instead of `language`, `query` and `query_sql`, and none for `auto`.
- Calls on one engine are serialized. User docs: [`website/docs/bindings/jvm.md`](../website/docs/bindings/jvm.md).

## Options

`WvletEmbedConfig` (open) and `WvletQueryOptions` (query) own the meaning. Their `fromJson` reads the JSON object that the C API and the Node.js SDK pass, so a binding only encodes its values. An unknown name is an error, since a misspelled `database` would keep tables in memory and lose them.

| Option | Of | Meaning |
| --- | --- | --- |
| `baseDir` | open | The folder that relative paths resolve against. Default: the current folder |
| `database` | open | An L-Store database, as a folder or an object-store URI: `create database '<path>' as <alias> if not exists`, then `use database <alias>`. The alias is the folder's name, or `db` (`db1`, …) when an alias can't have that name. Default: tables live in memory |
| `profile` | open | The name of a profile in `~/.wvlet/profiles.json` ([Profiles](#profiles)) |
| `history` | open | Whether calls are recorded in the user's [query history](#query-history). Default: `true` |
| `client` | open | The name of the binding or program in the history. A binding sets its own, such as `python` |
| `params` | query | The values of the text's `?`, in order |
| `language` | query | `wvlet` (default), `sql`, or `auto` |

- `QueryParameters` replaces each `?` by a typed literal before the text compiles, and the JDBC driver uses it too. The scanner of the text's language finds the parameters, and its literals mean the same in SQL and Wvlet. A `?` in `${...}` is refused, because an interpolated `sql"..."` pastes the value of the expression. Never bind by searching the text for `?`.
- A binding passes a date, time, timestamp, decimal, or a double that its JSON would write as an integer as `{"type":"date","value":"2026-01-31"}` (`TypedParameter`). Values in JSON otherwise get the type of the JSON value.
- A null parameter means what `null` means in the text: `= ?` finds nulls in Wvlet, and nothing in SQL.
- A definition keeps the values it was given. Errors point at the text with its `?` and don't quote the values in its source line (`BoundQuery.locatingErrors`).
- Gates: `./sbt "runnerJVM/testOnly *QueryParametersTest *WvletEmbedDatabaseTest"`.

## Query history

User docs: [`query-history.md`](../website/docs/bindings/query-history.md). Plan: [2026-12-30](../plans/2026-12-30-embed-query-history.md). The server's [jobs](jobs.md) are a separate history.

- Every call of `query`, `openQuery`, and `queryArrow` adds one `QueryRecord` when it ends, a streamed one when its cursor ends. Table `queries` of the L-Store database `WvletHome.pathOf("history")` holds them; there is no setting for the place. `QueryHistoryStore.columns` is a stored format that every language documents: only add columns.
- **It never fails or delays a query.** A call only adds its record to a bounded queue. `HistoryFlushCompat` writes it: a daemon thread on the JVM and Native, a second after the first record; on Scala.js the only thread, once per 100 records or 10 seconds. Closing an engine writes the rest, waiting 2 seconds at most. A failed write drops its records, and the next one opens the store again after a minute.
- **No values and no secrets.** `BoundQuery` carries the text with its `?` and the texts of the values, so a caller that binds parameters itself, such as the JDBC driver, passes the `BoundQuery` and not its text. `valueTexts` has every form in which a message may quote a value; the engine keeps those of definitions, which later errors may quote. `UrlRedaction` and `StatementSecrets` hide secrets in the text, the error, and the database. The folder is `rwx------`.
- **Bounds:** 16 KB of text, 90 days, and 100 MB, above which the older half goes. `cleanUpIfDue` runs at most once a day over all processes (table property `wvlet.history.cleaned_at`).
- Queries that the API runs itself, such as opening `database`, or JDBC metadata, use `queryUnrecorded`.
- **Tests must not write to a developer's history.** sbt's `wvlet.sbt.testing` turns it off; other test runners set `WVLET_HISTORY=off`.
- Gates: `./sbt "runnerJVM/testOnly *QueryHistoryTest"`, and `test_history` of `wvc-lib/src/test/c/test_engine.c`.

## Profiles

- `WvletEmbed.open(baseDir, profile)` adds the profile's connectors beside the in-process engine, which stays the default engine (`EmbedBackend.withEngine`) unless the profile's default engine is in-process. Where statements run is an `EmbedBackend`, picked by `EmbedBackendCompat` per platform.
- JVM: the statements run on `QueryExecutor`, the executor of the CLI and the server, so OLTP tables (keyed scans with `KeyFilters`, keyed writes, `transaction { … }`) and federation behave as there. The compiler registers the connectors as `WvletScriptRunner` does (`ConnectorCatalogs.register`), and the plan cache (`StatementPlans`, [OLTP](oltp.md#language-path)) serves Wvlet calls; the embed's own definition handling is unchanged, and registering a function empties the cache. Its final query spools on the wvlet engine (`QueryExecutor.executeFinalQuery`) but doesn't stream, since the tables a query stages are dropped when it returns, so `stream = true` spools. No recompiler is set: a recompiled unit would stay in the compiler and its definitions would shadow later ones.
- Scala.js and Native: the profile's SQL engines run on `PlanExecutor`, with no plan cache. Connectors stay JVM-only, registered only through `ConnectorFactoryProvider`.

## Shared cases

[`spec/bindings/cases.json`](../spec/bindings/cases.json) has the queries that every binding runs in order on one connection with a new database, with the columns, rows, or error of each. Each runner then reads the query history and expects every case in it. A behavior that all languages share goes there, not in a test per language. NaN and infinities are written as in the C API's results, and a typed parameter as in its options, and a runner turns it into its language's own type.

| Language | Runner | Command |
| --- | --- | --- |
| Scala, Java | `BindingCasesTest` | `./sbt "runnerJVM/testOnly *BindingCasesTest"` |
| Node.js | `sdks/typescript/tests/binding-cases.test.ts` | `pnpm --filter @wvlet/wvlet run build`, then `test:ci` |
| Python | `sdks/python/tests/test_binding_cases.py` | `make -C wvc-lib python` |
| Rust | `sdks/rust/tests/binding_cases.rs` | `make -C wvc-lib rust-sdk` |

An error that the engine finds while running a query gets its line and column from `SourceLocator.placeOf` in `WvletEmbed`. An error found while rows of a streamed result are read has none.

## Result contract

- `WvletEmbedResult` holds columns (name, Wvlet type name from `DataType.wvExpr`) and rows by position. Values are the runner's external values (`ValueOps.toExternal`): decimals, dates, and timestamps as strings.
- `TableRows.positionalRows` carries rows by position when column names repeat, since its name-keyed maps keep only one value per name. The session fills it only then.
- `openQuery` returns a `WvletEmbedCursor` over the same values. The last query's output is spooled (`WvletEngine.executeSpooled`, `SpooledResult`): up to `WvletEmbed.resultMemoryBytes` (64 MB) of engine batches stay in memory and the rest go to a spill file in `SpillBlocks` format, in a `SpillSpace` the result owns, since the query's own space closes with the query. Rows become external values only as the cursor reads them. Closing the cursor or the engine deletes the file; `FileSpillSpace`'s shutdown hook deletes those left at exit. On Scala.js (`SpillCompat.isSupported` false) every batch stays in memory.
- Only the final query is spooled, and only in a statement with no `test` or `debug`, whose results the runner reads in memory. `PlanExecutor.takeSpooled` hands over every spooled result of a call, so a call that fails after its last query still closes it. `query` is `openQuery` with an unbounded memory budget, read into a `WvletEmbedResult`. With `maxRows`, the final query runs as `executeHead` and nothing is spooled.
- `openQuery(stream = true)` keeps the final query open instead (`WvletEngine.openStream`, `EngineQueryStream`, `StreamedRows`) ([plan](../plans/2026-12-11-embedded-result-streaming.md)). The handle keeps the query's task group, token, and memory context, and each pull re-enters them with `runQuery`'s error mapping; a failure is kept and raised by later reads. `runQuery` is not used, so other queries run as before. Each pull is a call of `WvletEmbed` (its lock and cancel), and JDBC runs it as a call of its statement (`WvletEmbedCursor.setPullGuard`) so `Statement.cancel` reaches it. A cancel between pulls marks the stream, which the next read or call closes. Any other call first spools the open streams (`EngineQueryStream.spoolRest`), outside its cancel; a spool failure is raised by the old cursor's next read. Statements with `test`/`debug` or `maxRows` don't stream.
- A row is a `WvletEmbedRow`: an `IndexedSeq[Any]` of the values above, with typed getters by column name. A getter goes by the column's declared type, since connectors may return numbers as text, and fails for another type, a value out of its range, or NULL when it returns a primitive, instead of changing the value. Getters of classes that Scala.js lacks (`LocalDateTime`) are in `WvletEmbedRowCompat` of the JVM.
- Java can't use default arguments: a new option needs a `withXXX` method, and a `java.util` overload when it takes a collection. `WvletEmbedJavaUsage` compiles the Java program of the docs.
- `WvletEmbedResult.toJson` is the document the C and SDK bindings return; change its shape only with a version bump of every binding. It writes NaN and infinities as strings, since JSON has none; Python and Rust read them back in columns of doubles and of arrays of doubles; in structs and maps they stay strings, since a `record` type has no field names.

## C API

- `libwvlet` (`wvc-lib`) exports the run API declared in `wvc-lib/src/main/resources/scala-native/wvlet.h`. `wvlet_lib.c` defines the public symbols, starts the runtime, and forwards to `WvcEngineLib`'s `@exported` functions. User docs: [`website/docs/bindings/c.md`](../website/docs/bindings/c.md).
- Engines are positive `int64` handles into a registry in `WvcEngineLib`, so the GC keeps an engine reachable until the host closes it. An unknown or closed handle is an error response, never a crash.
- Every string response of the run API (`wvlet_engine_*`) is a JSON object with `success`: `{"success":true,"result":<toJson>}` or `{"success":false,"error":<CompileError>}`, the error shape `wvlet_compile_query_json` returns. Add new results as fields beside `success`, not as C structs.
- `wvlet_engine_query_arrow` ([plan](../plans/2026-12-22-python-arrow-results.md)) runs `WvletEmbed.queryArrow`, which writes the spooled result with `ResultArrow`, the encoder of the server's [native query protocol](server.md#native-query-protocol): change types there, not per binding. The callback gets self-contained IPC streams of about 16 MB, copied out of the Scala heap because the GC may run during the call. Python's `query_arrow` and `wvlet.query` build a `pyarrow.Table` from them.
- `wvlet_engine_open_json` returns the handle or the reason that opening failed, which `wvlet_engine_open` can't tell. `wvlet_engine_query_json_with` and `wvlet_engine_query_arrow_with` take the [options](#options) as JSON. Add an option as a JSON field; a new function is a new symbol, which a host looks up to support older libraries. `wvlet_engine_cancel` is `WvletEmbed.cancel`.
- Returned strings are `malloc`-ed UTF-8 (`WvcLib.toCString`) and released with `wvlet_free_string`.
- Any host thread may call the API: Scala Native attaches foreign threads to `@exported` calls. Calls on one engine are serialized by `WvletEmbed`.

## Python

- `sdks/python` calls `libwvlet` through ctypes. `params.py` encodes `params` as the JSON of [Options](#options).
- Python runs signal handlers on the main thread only, and never during a C call. So a query of the main thread runs on a thread of its own while the main thread waits, and Ctrl-C calls `wvlet_engine_cancel` until the query ends (a cancel before it starts does nothing).
- `python-test.yml` uses the newest library of `main`, so look up a new symbol with `hasattr`, and let its tests skip there. `native.yml` runs all of them with `WVLET_REQUIRE_UDF` set.
- Gate: `make -C wvc-lib python` after `./sbt wvcLib/nativeLink`.

## Rust

- `sdks/rust` loads `libwvlet` when the first connection opens (`library.rs`). There is no build script that links or downloads it: a build works offline and on docs.rs, and a program says what is missing instead of failing to start. The library is never unloaded, since its runtime keeps threads.
- The crate needs every symbol it uses, so an older library is an error. `query` passes its [options](#options) as JSON and reads `WvletEmbedResult.toJson` with serde.
- `publish = false` stays until the crate is released.
- Gate: `make -C wvc-lib rust-sdk` after `./sbt wvcLib/nativeLink`; `native.yml` runs it.

## Node.js

- `@wvlet/wvlet/engine` (`sdks/typescript/src/engine.ts`) runs `WvletEmbed` through `EngineRunner` (`scalajs-engine`), linked apart from the compiler: nothing the main entry imports may import the engine, so that programs that only compile and browser bundles don't load it. `dist/worker.js` is the worker and the engine in one minified file; the linked `lib-engine/` isn't published.
- Each engine has a worker thread, because a query blocks its thread on Scala.js and the `QueryCancel` flag belongs to a thread. The main side sends one request at a time, so waiting queries can be removed. A cancel sets the query's own flag before the shared one: `QueryCancel.arm` clears the shared flag, and `EngineRunner` checks the own one after that.
- [Options](#options) cross as the JSON of `fromJson`, so a new one needs only its TypeScript type. `parameterJson` types the values that JSON would round or lose.
- Values cross as JavaScript values (`JSValues`), not as `toJson`, whose large integers `JSON.parse` would round. A `long` is a number when it is a safe integer and a bigint beyond that, at any depth.
- `query` returns a `Query`, which is a promise of the whole result and an async iterable. `for await` asks for the iterator before the first microtask, so the query then runs as `openQuery(stream = true)`, and each read is a request that the worker answers with up to 4096 rows. Every query starts in a microtask, in the order of the calls. `EngineRunner` spools open streams before it arms the cancel flag, so that cancelling a query inside a loop leaves the loop's rows alone.
- The worker writes its logs to stderr, since stdout belongs to the application.

## JDBC driver

- `wvlet-jdbc` (`wvlet.lang.jdbc`, JVM only) is a hand-written driver over `WvletEmbed` for `jdbc:wvlet:<folder>[?init=<file>&profile=<name>&language=auto|sql|wvlet&stream_results=true|false&history=true|false]` ([plan](../plans/2026-12-11-embedded-jdbc-driver.md)). It implements only what tools and Spark call; other methods throw `SQLFeatureNotSupportedException`. It holds no query logic: SQL and Wvlet go to `WvletEmbed.openQuery` (with `Statement.setMaxRows` as `maxRows`), and metadata is SQL over `WvletEmbed.query` and `information_schema`. `jdbc:wvlet://host[:port][?token=&profile=&ssl=&language=]` runs the same connection over the server's [native query protocol](server.md#native-query-protocol) instead: `QueryBackend` has an embedded and a remote implementation, the remote one wrapping `WvletStatementClient` results as `WvletEmbedCursor`s, so result sets, statements, and metadata stay one code path. `maxRows` is applied by the result set as the rows are read; `init`, `stream_results`, `history`, and user-defined functions are refused there. A `ResultSet` reads its `WvletEmbedCursor`; closing it, its statement, re-running the statement, or closing the connection deletes the result's file, and a read after that fails with SQLState `24000`.
- `profile` opens the engine with `WvletEmbed.open(baseDir, profile)`, so results spool even with `stream_results=true`. `wvlet-jdbc` depends on `wvlet-oltp`, so OLTP profiles work with the Maven artifact and with the single jar of `jdbc/allInOneJar`. `wvlet-runner` doesn't, because `wvlet-oltp` is an optional connector: an application that embeds the engine adds it.
- One connection is one engine, and its statements take turns on it. `WvletEmbed.cancel` interrupts only the thread running its current call (the engine turns the interrupt into `QUERY_CANCELLED`) and clears the interrupt flag after the call, so a late cancel never reaches the caller's next work. `WvletConnection` records which statement holds the engine, so `Statement.cancel` stops only its own query; `setQueryTimeout` is a timed cancel that fails with `SQLTimeoutException`. Cancelled queries map to SQLSTATE `57014`.
- It reports no catalogs and no schemas, so tools name relations by bare names, which resolve models as well as tables (`memory.main.<model>` does not).
- `?` parameters become literals before the text compiles, as [`params`](#options) do.
- `WvletDriver` is a Java class so that it registers itself with `DriverManager` from a static initializer, as JDBC requires; a Scala object's initializer doesn't run when the class loads.
- `jdbc/allInOneJar` builds `wvlet-jdbc-<version>-all.jar` (`project/AllInOneJar.scala`: first class wins, `META-INF/services` merged, signatures dropped), attached to each release; the module is also published with the other JVM modules.

## Editor sessions

- `WvletScriptRunner` is the session of the CLI and the server. After each statement it releases what the statement compiled (`Compiler.releaseUnit`), unless a later one may refer to it (`CompilationUnit.leavesNames`: definitions, `select as`). A server session can last for months, so nothing in it may grow with the statements that ran. Gate: `./sbt "runnerJVM/testOnly *LongSessionTest"`.
- `EditorSession` (`wvlet.lang.runner.editor`) runs an editor's text for the VS Code extension (`vscode-wvlet/scalajs`). It keeps the engine session between runs, but compiles fresh units and releases them after each one, so edited definitions take effect; a unit left in the compiler would hide them.
- The edited text replaces its saved copy, and a broken file elsewhere fails only the queries that use it.
- It picks a statement strictly: a cursor on no statement runs nothing, unlike `QuerySelector.selectQuery`, which falls back to the whole file. `QuerySelector.runnableStatements` decides both the editor's Run links and the selection.
- `BasePlanExecutor.onResult` reports results as they are produced, so those before a failure are shown. Cells are display strings, since JSON numbers lose the digits of large integers.
- An error links to the file and line that caused it, also inside another file's model or def. Inlining loses a node's file, so a failing bind records its nodes on the error (`TracedError`), and `SourceLocator` looks them up by span, kind, and name in the parsed definitions that the statement reaches. A node that two files have, or that was parsed from SQL text (`isInSqlText`), has no place, and the statement is linked instead. Errors of the compiler use `SourceLocator.locationOf`, so they need a node, not only a span. Spans and nodes don't carry the file: spans are packed 64-bit values, and code that rebuilds nodes would drop a per-node field silently and link to a wrong place. A rewrite that makes a node from SQL text with `copy` or a constructor keeps the mark (`withSqlTextMarkOf`).
- `CompilerOptions.hasOtherEngines` is false here, so that messages don't suggest running on DuckDB. A new message that suggests another engine checks it (`Planner.otherEngineHint`).
- The engine runs in a worker thread of a process of its own (`vscode-wvlet/src/runner.ts`), which cancels a query through the `QueryCancel` flag. While the extension runs, it ends a working process only when the user forces a stop or restarts the session, which drops in-memory tables. `EditorResponse` and `vscode-wvlet/src/protocol.ts` mirror each other.

## Gates

- `./sbt "runnerJVM/testOnly *EditorSessionTest"` and `runnerJS/testOnly *EditorSessionTest`, and `node vscode-wvlet/scripts/runner-smoke.mjs vscode-wvlet/out/runner.js` after building the extension.

- `./sbt "jdbc/test"`: the driver through `java.sql` calls (`WvletJdbcTest`), including Spark's schema probe and filtered reads, cancel, and query timeouts. `WvletEmbedCancelTest` covers the engine's cancel and close during a query. The remote mode is tested against a live server in `RemoteJdbcTest` (wvlet-server, which depends on `jdbc % Test`). Spill tests set a 1-byte budget and their own folder (`WvletEmbed.setResultSpill`), compare rows with the in-memory path (`WvletEmbedCursorTest`), and check the folder is empty after each close path and after a failed call.
- `./sbt "runnerJVM/testOnly wvlet.lang.embedded.*"`: the API cases, an engine with an `oltp` connector and its plan cache (`WvletEmbedProfileTest`), the Java usage (`.jvm/src/test/java`, mirrored in the bindings page), and DuckDB conformance over spec/tpch queries on `spec/tpch/data`.
- A change to shared runner code compiles on `runnerJS/compile` and `runnerNative/compile`.
- Node.js: `./sbt "sdkJs/fastLinkJS; sdkEngineJs/fastLinkJS"`, then `pnpm run build:ts`, `test:ci`, and `test:package` in `sdks/typescript`. `test:package` type-checks and runs a program from the packed package, and checks that the compiler and browser bundles don't contain the engine.
- C API: `make test` in `wvc-lib` (its `c-engine`, `c++-engine`, and `rust-engine` targets run queries on `spec/tpch/data`, non-ASCII text, and a call from a second thread), and `gh workflow run native.yml` on all platforms.

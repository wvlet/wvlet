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
- An engine is one session, like a REPL. It keeps each definition (`model`, `type`, `table`, `extend`, `val`, `def`, `flow`, with its `package`) of a successful call as a unit of its own, keyed by kind and name, and releases the call's unit, so earlier queries and `save to` don't run or compile again. An `import` applies to its own call only. A call releases the units it redefines before compiling, so name lookup, which picks the oldest unit, is unchanged. A failed call restores them and keeps none of its definitions. Only the call's own compile errors fail it (`reportErrorsInContextUnit`), so a broken earlier definition fails only the queries that use it.
- Calls on one engine are serialized. User docs: [`website/docs/bindings/jvm.md`](../website/docs/bindings/jvm.md).

## Result contract

- `WvletEmbedResult` holds columns (name, Wvlet type name from `DataType.wvExpr`) and rows by position. Values are the runner's external values (`ValueOps.toExternal`): decimals, dates, and timestamps as strings.
- `TableRows.positionalRows` carries rows by position when column names repeat, since its name-keyed maps keep only one value per name. The session fills it only then.
- `openQuery` returns a `WvletEmbedCursor` over the same values. The last query's output is spooled (`WvletEngine.executeSpooled`, `SpooledResult`): up to `WvletEmbed.resultMemoryBytes` (64 MB) of engine batches stay in memory and the rest go to a spill file in `SpillBlocks` format, in a `SpillSpace` the result owns, since the query's own space closes with the query. Rows become external values only as the cursor reads them. Closing the cursor or the engine deletes the file; `FileSpillSpace`'s shutdown hook deletes those left at exit. On Scala.js (`SpillCompat.isSupported` false) every batch stays in memory.
- Only the final query is spooled, and only in a statement with no `test` or `debug`, whose results the runner reads in memory. `PlanExecutor.takeSpooled` hands over every spooled result of a call, so a call that fails after its last query still closes it. `query` is `openQuery` with an unbounded memory budget, read into a `WvletEmbedResult`. With `maxRows`, the final query runs as `executeHead` and nothing is spooled.
- `WvletEmbedResult.toJson` is the document the C and SDK bindings return; change its shape only with a version bump of every binding.

## C API

- `libwvlet` (`wvc-lib`) exports the run API declared in `wvc-lib/src/main/resources/scala-native/wvlet.h`. `wvlet_lib.c` defines the public symbols, starts the runtime, and forwards to `WvcEngineLib`'s `@exported` functions. User docs: [`website/docs/bindings/c.md`](../website/docs/bindings/c.md).
- Engines are positive `int64` handles into a registry in `WvcEngineLib`, so the GC keeps an engine reachable until the host closes it. An unknown or closed handle is an error response, never a crash.
- Every string response of the run API (`wvlet_engine_*`) is a JSON object with `success`: `{"success":true,"result":<toJson>}` or `{"success":false,"error":<CompileError>}`, the error shape `wvlet_compile_query_json` returns. Add new results as fields beside `success`, not as C structs.
- Returned strings are `malloc`-ed UTF-8 (`WvcLib.toCString`) and released with `wvlet_free_string`.
- Any host thread may call the API: Scala Native attaches foreign threads to `@exported` calls. Calls on one engine are serialized by `WvletEmbed`.

## JDBC driver

- `wvlet-jdbc` (`wvlet.lang.jdbc`, JVM only) is a hand-written driver over `WvletEmbed` for `jdbc:wvlet:<folder>[?init=<file>&language=auto|sql|wvlet]` ([plan](../plans/2026-12-11-embedded-jdbc-driver.md)). It implements only what tools and Spark call; other methods throw `SQLFeatureNotSupportedException`. It holds no query logic: SQL and Wvlet go to `WvletEmbed.openQuery` (with `Statement.setMaxRows` as `maxRows`), and metadata is SQL over `WvletEmbed.query` and `information_schema`. A `ResultSet` reads its `WvletEmbedCursor`; closing it, its statement, re-running the statement, or closing the connection deletes the result's file, and a read after that fails with SQLState `24000`.
- One connection is one engine, and its statements take turns on it. `WvletEmbed.cancel` interrupts only the thread running its current call (the engine turns the interrupt into `QUERY_CANCELLED`) and clears the interrupt flag after the call, so a late cancel never reaches the caller's next work. `WvletConnection` records which statement holds the engine, so `Statement.cancel` stops only its own query; `setQueryTimeout` is a timed cancel that fails with `SQLTimeoutException`. Cancelled queries map to SQLSTATE `57014`.
- It reports no catalogs and no schemas, so tools name relations by bare names, which resolve models as well as tables (`memory.main.<model>` does not).
- `?` parameters become literals before the text compiles (`SqlParameters`), skipping quotes and comments.
- `WvletDriver` is a Java class so that it registers itself with `DriverManager` from a static initializer, as JDBC requires; a Scala object's initializer doesn't run when the class loads.
- `jdbc/allInOneJar` builds `wvlet-jdbc-<version>-all.jar` (`project/AllInOneJar.scala`: first class wins, `META-INF/services` merged, signatures dropped), attached to each release; the module is also published with the other JVM modules.

## Editor sessions

- `EditorSession` (`wvlet.lang.runner.editor`) runs an editor's text for the VS Code extension (`vscode-wvlet/scalajs`). It keeps the engine session between runs, but compiles fresh units and releases them after each one, so edited definitions take effect; a unit left in the compiler would hide them.
- The edited text replaces its saved copy, and a broken file elsewhere fails only the queries that use it.
- It picks a statement strictly: a cursor on no statement runs nothing, unlike `QuerySelector.selectQuery`, which falls back to the whole file. `QuerySelector.runnableStatements` decides both the editor's Run links and the selection.
- `BasePlanExecutor.onResult` reports results as they are produced, so those before a failure are shown. Cells are display strings, since JSON numbers lose the digits of large integers.
- An error links to the file and line that caused it, also inside another file's model or def. Inlining loses a node's file, so a failing bind records its nodes on the error (`TracedError`), and `SourceLocator` looks them up by span, kind, and name in the parsed definitions that the statement reaches. A node that two files have, or that was parsed from SQL text (`isInSqlText`), has no place, and the statement is linked instead. Errors of the compiler use `SourceLocator.locationOf`, so they need a node, not only a span. Spans and nodes don't carry the file: spans are packed 64-bit values, and code that rebuilds nodes would drop a per-node field silently and link to a wrong place. A rewrite that makes a node from SQL text with `copy` or a constructor keeps the mark (`withSqlTextMarkOf`).
- `CompilerOptions.hasOtherEngines` is false here, so that messages don't suggest running on DuckDB. A new message that suggests another engine checks it (`Planner.otherEngineHint`).
- The engine runs in a worker thread of a process of its own (`vscode-wvlet/src/runner.ts`), which cancels a query through the `QueryCancel` flag. Only the user's Force Stop ends the process, which drops in-memory tables. `EditorResponse` and `vscode-wvlet/src/protocol.ts` mirror each other.

## Gates

- `./sbt "runnerJVM/testOnly *EditorSessionTest"` and `runnerJS/testOnly *EditorSessionTest`, and `node vscode-wvlet/scripts/runner-smoke.mjs vscode-wvlet/out/runner.js` after building the extension.

- `./sbt "jdbc/test"`: the driver through `java.sql` calls (`WvletJdbcTest`), including Spark's schema probe and filtered reads, cancel, and query timeouts. `WvletEmbedCancelTest` covers the engine's cancel and close during a query. Spill tests set a 1-byte budget and their own folder (`WvletEmbed.setResultSpill`), compare rows with the in-memory path (`WvletEmbedCursorTest`), and check the folder is empty after each close path and after a failed call.
- `./sbt "runnerJVM/testOnly wvlet.lang.embedded.*"`: the API cases, the Java usage (`.jvm/src/test/java`, mirrored in the bindings page), and DuckDB conformance over spec/tpch queries on `spec/tpch/data`.
- A change to shared runner code compiles on `runnerJS/compile` and `runnerNative/compile`.
- C API: `make test` in `wvc-lib` (its `c-engine`, `c++-engine`, and `rust-engine` targets run queries on `spec/tpch/data`, non-ASCII text, and a call from a second thread), and `gh workflow run native.yml` on all platforms.

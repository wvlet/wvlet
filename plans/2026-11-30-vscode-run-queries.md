# Run queries in the VS Code extension

## Goals

- Run a query from a `.wv` file in VS Code and see its rows beside the code, with nothing else installed: no CLI, JDK, DuckDB, or server.
- Make the extension the shortest path from "I have a Parquet or CSV file" to a Wvlet result.

## Background

- The extension only edits today. Its language server bundles the Scala.js compiler, and `vscode-wvlet/esbuild.js` stubs out koffi because the server never executes queries.
- Executing used to need DuckDB, a native library that a single cross-platform vsix can't carry. The in-process engine is pure Scala, so that obstacle is gone.
- The engine, the runner, and its session (`PlanScriptRunner`) already build for Scala.js. The npm `wvlet` REPL runs on them, and the playground runs the engine in a browser.
- `PlanScriptRunner` is close, but unsafe for an editor as it is:
  - A run's definitions stay in the compiler, so an edited `val` can keep its old value on the next run.
  - A broken file elsewhere in the workspace fails every run.
  - With the cursor on no statement, it runs the whole file, saves included.
- The full npm CLI bundle (compiler, engine, and runner) is 20 MB minified and 2.7 MB gzipped, so download size is not an obstacle.
- Queries run synchronously on Node, so they would freeze whatever process runs them. `QueryCancel` stops one through a shared-memory flag once the runner arms it, but only where the engine checks: a big sort or join can run on for a while.
- The engine reads S3 with the AWS default credential chain, any http(s) URL, and absolute paths, and `save to` writes files. A query has the user's own access, as `wvlet run` does.
- The language server's bundle links only the compiler. `plans/2026-11-26-embedded-engine.md` plans a separate engine entry point for the TypeScript SDK so that compiler-only users don't download the engine.

## Design

Lane: Standard — new user-facing behavior that touches three always-gate areas: packaging (a second bundle in the vsix), a security boundary (a folder's queries can read and write local files and reach the network), and credentials (the ambient AWS ones).

User flow

- Who: someone editing `.wv` files, who today copies the query to a terminal.
- Start: a **Run** link above each query, ▶ in the editor title, or `Cmd/Ctrl+Enter` for the statement at the cursor. **Run All** in the editor title menu runs the file.
- The editor's text runs, unsaved edits included, in place of the file's saved copy. Other workspace files are read from disk. Only the first workspace folder is used, as in the language server; without one, relative paths start at the file's own folder. Untitled files run too.
- With the cursor on no statement, nothing runs and the view says so.
- Result: a **Wvlet Results** view in the bottom panel shows the rows, the column types, the row count, and the time. Tests show as passed or failed. A long result says it was cut.
- Failure: the view shows the error; its location is a link to the line. A broken file elsewhere fails a run only if the query uses it.
- Back out: **Cancel** asks the query to stop and keeps the session. If it doesn't stop, the view offers **Force Stop**, which ends the process and says that in-memory tables are lost. It never force-stops on its own ([ADR](../adr/2026-11-26-npm-repl-ctrl-c-watcher.md)).
- Recover: **Wvlet: Restart Query Session** drops in-memory tables. Files the query wrote are not undone.

Decisions

- The engine runs in its own process, started at the first run, never in the language server: a long or crashing query must not take completion and diagnostics down. Inside it, a worker thread runs the query so the process can still receive Cancel.
- One session per window, so a table saved by one run is visible to the next, as in the REPL. Each run's definitions are released afterwards, so an edited model or `val` takes effect.
- The runner is a new shared entry point beside `PlanScriptRunner`, with strict cursor selection and a JSON result: rows, tests, debug blocks, and printed output (`explain`, `show`). **Run** links come from a new parse-only list of statements that the selection shares.
- Only the in-process engine, with its default settings. Profiles, DuckDB, Trino, and remote servers are out of scope: they bring stored credentials, and DuckDB brings native libraries. S3 access through the ambient AWS credentials works as in the CLI; the docs say so.
- A separate bundle for the runner, so the language server starts as fast as today. It is fully optimized, because engine speed is the point.
- Nothing runs on its own. In an untrusted workspace (VS Code's Restricted Mode), running is disabled and the language features keep working.
- The view shows at most 1,000 rows by default, with one setting, `wvlet.maxRows`.
- The results view is plain HTML with VS Code theme colors and a strict content security policy. Values are set as text, never as HTML.
- Packaging is gated like the language server: the smoke test runs a query from the unpacked vsix. The workflow's path filter widens to the Scala modules the bundle is built from, and `design/releasing.md` is updated.
- Tests cover rerunning after an edit, a broken neighbor file, a cursor on no statement, cancel, and a query over a file from the packaged extension.

Not in this change

- Saving or copying a result as CSV, charts, query plans, showing the generated SQL, notebooks, vscode.dev (web) support, and profiles.

## Alternatives and Why Not?

- **Call the installed `wvlet` CLI.** Needs an install, a version that matches the extension, and a process start per query with no session.
- **Run inside the language server.** Least code, but a query blocks completion and diagnostics until it ends.
- **Start `wvlet server` and reuse its web UI.** Needs the JVM CLI.
- **Write results to a text document or the terminal.** Less code, but no types, no scrolling header, and no error links.
- **Build the TypeScript SDK's `WvletEngine` first.** It returns only the last rows, without test results or a cursor selection, so the extension would need its own entry point anyway.

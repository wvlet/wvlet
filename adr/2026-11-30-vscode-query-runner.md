# ADR: The VS Code extension runs queries in its own engine process

Date: 2026-11-30 · PR #2751

## Context

- The extension only edited queries. Running them needed DuckDB, a native library that one cross-platform vsix can't carry. The in-process engine is pure Scala and links to Scala.js.
- A query blocks the thread it runs on, and can exhaust memory. An editor compiles the same file again and again, with other queries in it half-written.
- `PlanScriptRunner`, the REPL's runner, keeps a run's definitions, fails on any broken file of the folder, and runs the whole file when the cursor is on no statement.

## Decision

- **A process of its own, with the engine in a worker thread.** The language server stays responsive and survives a crash, and the process can receive Cancel while a query runs. Its bundle is separate from the language server's.
- **Cancel is cooperative and names the run it cancels.** Only the user's Force Stop ends the process, as in [the Ctrl-C watcher](2026-11-26-npm-repl-ctrl-c-watcher.md), since that loses the in-memory tables. A cancel can arrive after its run ended, and must not stop the next one.
- **`EditorSession` compiles fresh units per run and releases them**, and keeps only the engine session. A cursor on no statement runs nothing, because falling back to the whole file would run its saves.
- **A type error in another query doesn't stop the one at the cursor.** When the text fails to compile, it is compiled again with the other queries blanked, except those with `select as`: without them, the query would read another table of the same name and report success.
- **Only the in-process engine, with the user's own access.** Queries reach files, URLs, and S3 through the ambient AWS credentials as `wvlet run` does, only when the user runs them, and never in Restricted Mode. Profiles would bring stored credentials.

## Consequences

- The vsix carries two Scala.js bundles (3.9 MB), and CI smoke-tests both on every change to the modules they are built from.
- A syntax error still stops every query of its file, since the statements around it can't be told apart safely.
- Calling the installed `wvlet` command instead would need an install of a matching version, and a process start per query with no session.

# Script UDFs (phase 3 of user-defined functions)

## Goals

- Phase 3 of [the UDF plan](2026-12-12-user-defined-functions.md): a CLI user writes a function as an executable script next to a `.wv` file and calls it in a query on the Wvlet engine.
- Keep it an explicit choice: no script runs until the user names its directory. The server keeps all UDFs off (`udf.enabled` stays off there, as `AGENTS.md` and `design/udf.md` state); the request scopes this phase to the CLI.
- Close phase 2's gap: with DuckDB/Trino/Snowflake active, a statement calling a UDF fails at compile time instead of running on the engine.

## Background

- Phase 2 (#3088) gave the engine a `UserFunction` SPI, the compiler nodes `UserFunctionCall` / `UserTableFunctionApply`, opaque-call rules, and a process-wide `UdfPolicy` with only `udf.enabled` (off in the server). See `design/udf.md`.
- A host function's call binds by name in the session's `EngineCatalog`; a script function has no registration, so the call itself must say which script runs.
- `FunctionInliner.checkHostFunction` rejects a UDF call when the compile target isn't Wvlet. The runner compiles a statement for the active connector first, so this fires before `QueryExecutor.placementOf` can put the statement on the engine. `SqlGenerator` rejects UDF calls again on its own.
- Running processes needs threads and pipes: JVM and Scala Native have `ProcessBuilder`; Scala.js does not. The engine already has JVM+Native code behind `XXXCompat` traits (`.jvm-native`).

## Design

Lane: **Standard** (new code-execution capability, a security boundary). The direction is the approved goal plan's phase 3; the decisions below fill in its details.

### User flow

- Next to `q.wv`, the user writes `udf/score.py` (with a shebang, executable) and declares `def score(text: string): double = native 'udf/score.py'`, then `from reviews select text, score(text)`.
- A table function declares a row type: `def tokens(text: string): (token: string, pos: int) = native 'udf/tokens.sh'`, used as `from docs | apply tokens(text)`.
- The first run fails at compile time: "script UDFs are off; allow their directory with `--allow-udf-dir <dir>`". `wvlet run --allow-udf-dir udf q.wv` (a global option, so `repl` and `build` take it too) runs it.
- A script that crashes, times out, prints a wrong type, or prints too much fails the query with `UDF_ERROR` naming the function and the script's last stderr line.
- To back out, drop the flag: calls fail again at compile time.

### Decisions

- **Declaration**: `native '<path>'` (a string literal after `native`) marks a script function; the parser resolves a relative path against the `.wv` file's folder, and a declaration without a file (REPL line, `-c` query) against the working folder (`-w`). Calls compile to the phase 2 nodes, which now carry the script (path and parameter names/types). Types are the same seven as host functions.
- **Placement**: a UDF call no longer fails while compiling for another dialect; `placementOf` sends any statement calling a UDF to the engine (including statements reading only files or `VALUES`, which today stay on the active connector), and `SqlGenerator` still refuses UDF calls for SQL targets, e.g. `wvlet compile -t duckdb`.
- **Wire protocol (JSON Lines)**: the engine writes one JSON object per input row, keyed by parameter name; the script writes exactly one line per input line, in order: a JSON value for a scalar function, a JSON array of row objects for a table function (`[]` for none). One-in-one-out keeps scripts a plain read-line loop and needs no batch markers. This replaces the goal plan's `_input` index.
  - A writer thread feeds stdin while the caller reads stdout, so a batch larger than the pipe buffers can't deadlock.
  - Encoding: numbers as JSON numbers (`long` exact), `NaN`/`Infinity` as strings, `date` as `"YYYY-MM-DD"`, `timestamp` as an ISO-8601 string, NULL as `null`; the same forms are accepted back.
- **Processes**: started lazily, one per engine thread calling a function, at most 8 per statement (callers wait for a free one), reused across batches and killed with their descendants when the statement ends, on cancel, and on timeout. Each runs with `execve` of the script itself (or under `udf.launcher`), never through a shell, in a temp folder deleted afterwards.
- **Policy** (`UdfPolicy`, process-wide):
  - `allowedDirs`: empty by default; a script must resolve (after symlinks) under one of them. Checked when compiling (empty = off) and again before start (real path).
  - `env`: names of variables passed through; otherwise only a fixed `PATH` and `LANG`.
  - Limits: per-batch timeout (60 s), output bytes per batch (64 MiB), processes per statement (8); `launcher`: an argv prefix such as `bwrap ...` or `sandbox-exec ...`.
  - Flags: `--allow-udf-dir`, `--udf-env`, `--udf-launcher`, set once at CLI startup (a set-once setter like `RemoteAccess`'s; `restrictProcess` stays restrict-only).
- **Audit**: each process start logs the function, the script's real path, and its SHA-256.
- **Platforms**: JVM and Native (`ScriptProcessCompat` in the engine's `.jvm-native`); Scala.js fails with NOT_IMPLEMENTED.
- **Deferred** (narrower than the goal plan's phase 3, following the request's "in the CLI"): script UDFs in the server, with its `--allow-udf-dir` and the rule that queries can't write under an allowed directory (on one's own machine the query author already owns the scripts); `udf.*` keys in profiles (profiles hold only connectors today); the `env(key)` function; Arrow IPC.
- **Docs**: `design/udf.md` (script functions, placement, gates; the DuckDB/Trino compile error moves to `SqlGenerator`), `for-ai-agents.md` and the bundled skill (syntax and flags), and a short section in the CLI docs; the full UDF guide stays in phase 6.
- Tests cover scalar and table scripts, protocol errors, timeout, env scrubbing, allowed-dir checks with symlinks, and a DuckDB-active statement placed on the engine.

## Alternatives and Why Not?

- Register script functions in the catalog by name before each query: needs every engine entry point to register and unregister, and breaks two files declaring the same name; carrying the script on the call avoids both.
- `_input`-tagged output rows with a batch end marker: more protocol for scripts to get right, no gain for row-wise scripts.
- One process per batch: simplest, but interpreter start-up per batch dominates (Python ~30 ms).

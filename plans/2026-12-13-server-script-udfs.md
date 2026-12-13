# Script UDFs in `wvlet server` (phase 3, server half)

## Goals

- Finish phase 3 of [the UDF plan](2026-12-12-user-defined-functions.md): an operator lets `wvlet server` queries call script functions (`def f(...): T = native '<path>'`) from a folder the operator owns.
- Keep the goal plan's guarantees for a server, whose queries come from others: off by default, set once at startup, no planting of scripts by queries, processes bound to one query, and an audit line per script start.

## Background

- #3104 shipped script UDFs for the CLI only: `UdfPolicy` (process-wide) with `allowedDirs`, `env`, `launcher`, and limits, set once from `--allow-udf-dir`, `--udf-env`, `--udf-launcher`. The server calls `UdfPolicy.restrictProcess(UdfPolicy.server)` (`enabled = false`), and `restrictProcess` only intersects, so it can't add folders.
- The server shares one `ConnectorProvider`, so all sessions share one in-process engine session and its `ScriptProcessPool`. The runner stops script processes after a UDF statement with `close()`, which kills every process in the pool: in a server, one query's end would kill another running query's scripts.
- A cancel interrupts the query's worker thread; `ScriptProcess.call` polls `QueryToken.check()`, and a failed batch already kills its process.
- Every `save to` / `append to` goes through `QueryExecutor.executeSave` (engine, DuckDB `COPY`, and the Trino/Snowflake local-file path). Saving over an existing executable script could keep its `+x` bit, with a CSV header line the query controls.

## Design

Lane: **Standard** (security boundary). The direction is the approved goal plan's Design section; the decisions below fill in its details.

### User flow

- An operator puts executable scripts in `/opt/wvlet/udf`, owned by another user (root) and not writable by the server's user, and starts `wvlet server --allow-udf-dir /opt/wvlet/udf` (optionally `--udf-env NAME`, `--udf-launcher 'bwrap ...'`). The startup log says which folders scripts run from.
- A client sends `def score(t: string): double = native '/opt/wvlet/udf/score.py'` and a query calling it; the result comes back like any query.
- Without the flag, the same query fails at compile time with `PERMISSION_DENIED` (as today). A script that the server's user can write, or a symlink leaving the folder, fails with `PERMISSION_DENIED` before it starts.
- A query that saves under an allowed folder fails with `PERMISSION_DENIED`.
- Cancelling the query in the UI or API kills its script processes; the server log has one line per script start with the query id, real path, and SHA-256.
- To back out, restart without the flag.

### Decisions

- **Flags**: `wvlet server` takes the CLI's three flags with the same names. They set the policy once in `WvletServer.design`, before any service is built, through a new set-and-lock call (`UdfPolicy.lockProcess`): it sets the policy the first time and only restricts afterwards. `restrictProcess` and `configureProcess` keep their meaning.
- **`udf.enabled` in the server**: stays off without `--allow-udf-dir`; the flag turns it on. The server has no API to register host functions, so this enables scripts only. `AGENTS.md`'s rule becomes "stays off in the server unless `--allow-udf-dir`".
- **Read-only scripts** (new policy field `readOnlyScripts`, on for the server): before a start, the script and every folder from the allowed folder down to it must not be writable by the server's user. This is what stops planting in the server, including writes the runner can't see (`sql"COPY ... TO"` on DuckDB). `stricter` keeps it on if either side has it.
- **No writes under an allowed folder** (CLI and server): `executeSave` refuses a local file target whose path (after symlinks of its nearest existing folder) is under an allowed folder. In the CLI this means a dedicated script folder, not `.`; docs say so.
- **Process lifetime per query**: the pool keys processes by statement as well as script. `QueryExecutor` runs a UDF statement inside a scope token (a `QueryToken` whose engine queries are its children), and at the end stops only that scope's processes. The `maxProcesses` limit stays pool-wide, which in a server means server-wide. Cancel needs no new path: the interrupt fails the batch and the scope's stop kills the rest.
- **Audit**: the server labels each query's scope with its query id; the start line reads `Starting script function f for query <id>: <real path> (sha256 ...)`.
- **Deferred**: `udf.*` profile keys (server flags are enough for an operator), `env(key)`, the in-batch extra-line check, and killing a script's children on Scala Native.
- Tests: a server-path test (`QueryService` with a session) for a scalar script, refusal without the flag, a writable script refused, a save under the folder refused, and cancel killing the process; policy unit tests for `lockProcess` and `stricter`.
- Docs: `design/udf.md` (server, scopes, read-only rule, gate), `design/server.md`, the server reference page, `for-ai-agents.md` and the skill's `cli.md`.

## Alternatives and Why Not?

- One `ScriptProcessPool` per server session: sessions share an engine session through `ConnectorProvider`, and a per-session pool still couldn't tie processes to one query.
- Only the write ban, without the read-only check: raw SQL and connectors can write files the runner never sees; the OS check covers every writer.
- Only the read-only check: leaves the CLI open to a `.wv` file overwriting the user's own script, which the goal plan rules out.
- Separate `--enable-udf` switch next to `--allow-udf-dir`: two flags for one choice; a folder without the switch would do nothing.

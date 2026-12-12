# Make wvlet server a competitive query workbench

## Goals

- A person who opens `wvlet server` should get an editor at least as good as the playground's, against the server's real catalogs, not a small panel under the query list.
- A server with more than one machine's worth of work should run large queries on a cluster, and show where each query ran, without the user wiring engine classes by hand.
- What the UI and docs show should be the user's own data: no made-up flows in screenshots, no dependence on `--tpch` to see anything useful.

## Background

- Editor today (Queries → New query): Monaco with word-based completion only (typing `fro` offers `from` as plain text), no compile errors until a run fails, no schema browser, results in a narrow right pane. Explore is a separate notebook with the same editor.
- The playground has compiler-backed completion and hover (`PlaygroundUI` passes `complete`/`hover` to `MonacoEditor.registerLanguageServices`), a sidebar of tables, columns and stdlib functions, and SQL / logical plan / engine plan / lineage panels. It compiles in the browser against its own TPC-H schema, so it can't see a server's catalogs.
- `FrontendApi` has no compile, complete, or catalog calls: only submit, poll, cancel, list, detail, cluster info.
- Distributed execution is built in the engine (`HttpCluster`, `WorkerLauncher.LocalProcess` / `Ssh`, `ClusterAccelerator` with `ModeOptions` mode selection and racing, durable mode), but only tests and benches start a cluster. `wvlet server` has no option for workers, `getClusterInfo` reports only the local pool, and a query's detail doesn't say whether it ran locally or on the cluster.
- Mode selection keeps queries local unless the cluster has more than 3.2x the local threads and the input is large (about 165 GB of decoded input at 20 vs 80 threads), so a cluster helps only very large scans; racing covers the band near the threshold.
- The server UI itself shows only real state; the invented flows (`churn_scores`, `shop_orders`, …) are in the docs screenshot `website/docs/usage/wvlet-ui-screenshot.png`. An empty server shows zeros everywhere, and the only built-in data is `--tpch`.

## Design

Lane: **Standard** — new screens, new RPCs, and new server options.

This is a series of PRs; this note asks which goes first. Recommended order:

### PR 1: Editor workspace (recommended first)

- User flow: open **Explore** (it stays the job view of the jobs-to-be-done rail, with its seeding from Pulse/Agents and cell provenance) → each query cell becomes a full editor → pick a table from the catalog sidebar or start typing → errors underline as you type, completion offers the session's tables, columns and functions → ⌘↵ runs → results, SQL, and plans sit in tabs under the cell → the run also appears in Queries, as today. The small editor under the Queries list opens its query in Explore instead of keeping a second, weaker editor.
- Server language service: new `FrontendApi` calls `checkQuery`, `completeQuery`, `hoverQuery` that compile the text without running it, with the existing `wvlet.lang.compiler.lsp` completion and hover providers. They run on a separate language-service compiler per session that shares the session's catalog and `use` context. The session's own compiler is not thread-safe, and completion compiles units into it, so a completion during a run must not touch it.
- Catalog browser: `listCatalog` returns schemas → tables → columns (with types) of the session's connector, plus stdlib functions; the sidebar inserts names on click.
- Several editor tabs per browser, each with its own session id, kept in local storage like the notebook is today.
- Result panel: full-width grid with row count, elapsed time, copy as CSV/TSV, and SQL / logical plan / engine plan tabs (the engine plan and SQL come from the existing `QueryRecorder`).

### PR 2: Cluster mode

- Always-gate: this is a security-boundary change. The server listens only on 127.0.0.1 today, but a cluster coordinator must be reachable by workers on other hosts, and workers bind 0.0.0.0 by default with a shared cluster token. PR 2 names the bind addresses, keeps the HTTP API on loopback, and updates `design/server.md` and the `WvletServerHttpTest` gate.
- User flow (recommended, the user controls the exposure): `wvlet server --coordinator-port 9091` opens the cluster port, and on each host `wvlet worker --join <host>:9091` (token from `WVLET_CLUSTER_TOKEN`) joins it. `--workers N` (local child processes) exists for trying it out; it gives no speedup on one host. The live strip shows workers and their busy slots; a query's inspector says *local*, *cluster*, or *race (local won)* with its input bytes and, for a cluster run, its stages with tasks, rows and bytes.
- Server owns one `HttpCluster`; sessions get a `ClusterAccelerator` with mode selection on, through the same process-wide hook the GPU accelerator uses (`Accelerators`).
- `ClusterInfo` gains workers (id, host, slots, busy, heartbeat age); `QueryDetail` gains the execution mode and the cluster stage stats.
- A lost worker shows as a Pulse card; queries keep running per the engine's retry rules.
- What users should expect: with today's calibration the cluster wins only with more than 3.2x the local threads (about 165 GB of decoded input at 20 local vs 80 cluster threads), so most queries stay local, and the inspector says why. v1 runs one cluster query at a time, so others wait as *queued for cluster*. Durable mode needs an exchange object store option.
- Docs: `website/docs/usage/ui.md`, `remote-server.md`, `for-ai-agents.md`, and the bundled skill, since options change.

### PR 3: Real data first

- Add `examples/server-flows/`: a few flows over the TPC-H tables (none exist today). Replace the docs screenshot with one of a real server run on them.
- Empty-server state: Pulse and Editor point to the work folder's files (Parquet/CSV/JSON under `-w`) listed in the catalog browser, so a user sees their data without `--tpch`.

### Tests

- Language-service RPCs and catalog listing get server tests over a real session; the UI's state logic gets unit tests like `ConsoleLayoutTest`; cluster mode gets a `wvlet-server` test with local worker processes.

## Alternatives and Why Not?

- Run the playground's in-browser compiler in the server UI: can't see the server's catalogs or connectors, and doubles the JS bundle.
- Embed the playground as-is: it's built around a sample-data notebook and the browser engine, not a remote session.
- Cluster first: invisible to most users until they have several machines; the editor is what every server user touches.

## Decisions

- User approved the series with PR 1 first (2026-12-12); PR 2 uses `wvlet worker --join` (user's pick); "dummy data" meant the made-up flows in the docs screenshot (PR 3).

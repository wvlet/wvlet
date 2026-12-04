# Federation

A statement may read tables of several connectors of the active profile: the in-process wvlet engine (with its imported L-Store databases), DuckDB, Trino, Snowflake, and source connectors like Slack. Each part runs where its data lives, and the wvlet engine runs only the seam between connectors. The JVM runner owns this (`QueryExecutor`, `wvlet-runner/.jvm/.../federation/`); the npm and Native CLIs keep the single-engine error.

## Where a statement runs

- Every leaf gets a site (`FederationSplit.leafSite`): a table resolved through a profile connector (`TableScan.connectorName`) that connector, other tables, raw SQL, and table functions the active connector, and `values` and files the engine. The in-process engine connector, source connectors, and databases imported on the engine (`Context.isEngineDatabase`, which carry no connector name) are the engine's site.
- `QueryExecutor.placementOf` decides from the leaves' sites, ignoring `values`:
  - One site that is the active connector: run as before federation, including the auto-switch to the engine for statements reading only local files.
  - One other site: run there whole (R2), whichever connector is active.
  - Several sites, or files with a site that can't read local files: the wvlet engine coordinates (R3), also while DuckDB, Trino, or Snowflake is active.
- Source-connector tables are copied into an active DuckDB as before when the statement runs there whole. Under Trino and Snowflake, a statement reading them goes to the engine.
- A statement leaving the active connector is compiled again for the dialect of the site that runs it (`CompilationUnit.dbTypeOverride`, set by `WvletScriptRunner`), so stdlib functions are inlined for the engine (federated) or the target connector (whole). A function with only an `in trino` variant fails to compile in a federated statement.

## The cut

- `FederationSplit.cut` follows `formal/WvletFormal/Federation/Cut.lean`: bottom-up, a node takes its inputs' common site when that site runs it, else it is mixed; each maximal subtree on a SQL connector's site becomes a remote part. Changes to the labeling or the cut update the Lean model first; `FederationPushdownConformanceTest` replays the model's cut cases (see [formal verification](formal-verification.md)).
- A SQL connector runs a filter or an inner/LEFT join only when `portable` says so. Until pushdown lands, nothing is portable, so every remote part is one table scan and the engine runs every operator.
- Each part's SQL is `GenSQL.generateFragmentSQL` output in its connector's dialect. A construct may be pushed to a dialect only with generation tests for that dialect (`FragmentSqlTest`).
- A part is registered on the engine session as a `RemoteFragmentSource` under a statement-scoped name and dropped after the statement, which closes its open remote queries. An alias over a part stays on the engine.

## Limits and cancellation

- Rows read into the engine from a connector count against its `maxRemoteRows` property (default 1,000,000 for Trino and Snowflake, off for others; 0 turns it off). Every part of a statement on that connector shares the budget, and reading past it fails with `RESOURCE_EXHAUSTED` naming the connector and the part's SQL.
- A remote scan registers with the statement's `QueryToken` (`onCancel`): cancelling the statement cancels the JDBC statement or closes the Trino query, so the engine isn't left waiting on a blocked read.
- `explain` prints where a statement runs, and for a federated one each part's connector and SQL.

## Correctness rules

These decide what may be pushed into a part; they bind from the first pushdown change.

| Topic | Rule |
| --- | --- |
| Decimals | Rows arrive as text parsed into the compile-time `decimal(p, s)`. `/` is never pushed. |
| Timestamps | Remote `timestamp with time zone` columns are output-only: comparing, joining, grouping, or ordering on them stays an error, not a text comparison. |
| Collation | String `<`, `>`, and `order by` push only to byte-collation sites (DuckDB, Trino). |
| NULL | `not in` pushes only when NULL can't appear; outer-join filters move only to the preserved side. |
| NaN | Floating-point comparisons stay on the engine. |
| Aggregates | `count(distinct)` pushes only when its whole input is one part. |
| Snapshot | No shared snapshot: each part is one remote query, and two parts on one connector may see two versions of a table. |
| Limits | A pushed `limit` without `order by` may return other rows than one engine would. |
| Identifiers | Part SQL takes table names from catalog metadata, quoted by the target dialect's rules. |

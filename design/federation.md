# Federation

A statement may read tables of several connectors of the active profile: the in-process wvlet engine (with its imported L-Store databases), DuckDB, Trino, Snowflake, and source connectors like Slack. Each part runs where its data lives, and the wvlet engine runs only the seam between connectors. The JVM runner owns this (`QueryExecutor`, `wvlet-runner/.jvm/.../federation/`); the npm and Native CLIs keep the single-engine error.

## Where a statement runs

- Every leaf gets a site (`FederationSplit.leafSite`): a table resolved through a profile connector (`TableScan.connectorName`) that connector, other tables, raw SQL, and table functions the active connector, and `values` and files the engine. The in-process engine connector, source connectors, and databases imported on the engine (`Context.isEngineDatabase`, which carry no connector name) are the engine's site.
- Model scans are inlined (`GenSQL.expand`) before placement and the cut, so each table a model reads has its own site rather than the active connector's.
- `QueryExecutor.placementOf` decides from the leaves' sites, ignoring `values`:
  - One site that is the active connector: run as before federation, including the auto-switch to the engine for statements reading only local files.
  - One other site: run there whole (R2), whichever connector is active.
  - Several sites, or files with a site that can't read local files: the wvlet engine coordinates (R3), also while DuckDB, Trino, or Snowflake is active.
- Source-connector tables are copied into an active DuckDB as before when the statement runs there whole. Under Trino and Snowflake, a statement reading them goes to the engine.
- A statement leaving the active connector is compiled again for the dialect of the site that runs it (`CompilationUnit.dbTypeOverride`, set by `WvletScriptRunner`), so stdlib functions are inlined for the engine (federated) or the target connector (whole). A function with only an `in trino` variant fails to compile in a federated statement.

## Pinned parts

- `in <connector>` pins a part to a profile connector (`FederationSplit.pinnedConnector`): raw SQL (`RawSQL.connector`, parsed after a `from` or `join` input) and models (`ModelDef.connector`, copied onto `ModelScan.connector`). Their leaf site is that connector's, so they become a remote part like a connector-qualified table, or run there whole when they are the statement's only site.
- A pinned part's columns come from the connector's result metadata, not the compile-time type. An alias over it stays on the engine, and a bare model scan is aliased by the model's name.
- A pinned model's body is typed in a context carrying the connector's catalog (`Context.pinnedCatalog`): unqualified tables resolve in that connector, and `Context.dbType` is its dialect even when the statement around it is recompiled for the engine, so `def … in trino` variants are inlined.
- `QueryExecutor.checkPinned` rejects unknown connectors and connectors without SQL, and a pinned model whose expanded body reads an input on another site, naming the input and its row count. Delivering such inputs (inline `VALUES`, then `stagingSchema` copies) is small-side shipping, PR 7/7b of the plan; until then, only inputs on the pinned connector work.
- Only raw SQL and models are pinned: the parser rejects `in` after a stored table (it already has a site) and after an inline `{ … }` query. Flow stages use the same keyword (`stage s in <connector>`), and `stage s on` is a syntax error.
- `wvlet build` builds a pinned model on its connector (`ModelBuildSpec.engine`); an `engine:` config naming another connector is an error.
- Limitation: a pinned model referenced only inside another model's body is inlined with that body and isn't checked or cut separately.

## The cut

- `FederationSplit.cut` follows `formal/WvletFormal/Federation/Cut.lean`: bottom-up, a node takes its inputs' common site when that site runs it, else it is mixed; each maximal subtree on a SQL connector's site becomes a remote part. Changes to the labeling or the cut update the Lean model first; `FederationPushdownConformanceTest` replays the model's cut cases (see [formal verification](formal-verification.md)).
- A SQL connector runs a filter or an inner/LEFT join only when `portable` says so. Until pushdown lands, nothing is portable, so every remote part is one table scan and the engine runs every operator.
- Each part's SQL is `GenSQL.generateFragmentSQL` output in its connector's dialect. A construct may be pushed to a dialect only with generation tests for that dialect (`FragmentSqlTest`).
- A part is registered on the engine session as a `RemoteFragmentSource` under a statement-scoped name and dropped after the statement, which closes its open remote queries. An alias over a part stays on the engine.

## Limits and cancellation

- Rows read into the engine from a connector count against its `maxRemoteRows` property (default 1,000,000 for Trino and Snowflake, off for others; 0 turns it off). Every part of a statement on that connector shares the budget, and reading past it fails with `RESOURCE_EXHAUSTED` naming the connector and the part's SQL.
- A remote scan registers with the statement's `QueryToken` (`onCancel`): cancelling the statement cancels the JDBC statement or closes the Trino query, so the engine isn't left waiting on a blocked read.
- `explain` prints where a statement runs, and for a federated one each part's connector and SQL.

## Conformance

- `FederationConformanceTest` (runner JVM) runs TPC-H q1–q22 and a type matrix (decimal(38,10) sums, timestamps, timestamptz as output, NULL keys in joins and `not in`, empty parts, `limit` over a join) split across two DuckDB connectors and an imported L-Store database, with the engine active and with a DuckDB connector active, and compares each with the same query on one DuckDB connector holding every table. It also checks that queries reading several sites federate and one-site queries run whole.
- A change to placement, the cut, or what a part runs must keep it passing. A new federation toggle adds a subclass of `FederationConformanceSuite` passing a `profileOf` that turns the toggle off, so the suite runs with each one off.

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

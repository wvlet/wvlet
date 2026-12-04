# Federated queries: one query over the wvlet engine, DuckDB, Trino, and Snowflake

## Goals

- One statement can join tables of several connectors of a profile (the in-process wvlet engine and its imported L-Store databases, DuckDB, TD Trino, Snowflake, Slack) and returns the rows a single engine would return over the same data.
- Run each part where its data lives. Wvlet stays a SQL wrapper over Trino and Snowflake when a statement's data sits in one of them, and is the primary engine for local and lakehouse data; the engine runs only the seam between connectors.
- Users write no new syntax for the common case: `from td.www_access join prod.main.users …` works as written. When they know better than the planner, two small forms let them run a part remotely.

## Background

- `from <connector>.<table>` already parses and types, and each resolved table records its connector. What's missing is execution: the runner rejects any statement that names a connector other than the active one, with "Cross-connector queries are not supported yet; run `use <c>` first".
- A local probe showed the guard also rejects a statement whose tables are all on one non-active connector (`from remote.t` on a wvlet session), so even single-connector statements depend on `use` today.
- `import '<path>' as x` attaches an L-Store database on the wvlet engine and is a DuckDB `ATTACH` on DuckDB. On Trino and Snowflake it fails.
- A local probe showed `import … as remote` is accepted when `remote` is a connector, and `remote.main.t` then resolves to the connector, so the database can't be reached.
- Source connectors (Slack) are copied into the active engine as JSON lines. This works on the engine and DuckDB but fails on Trino and Snowflake, although the connectors doc says it "works from any engine".
- That JSON copy rounds decimals through doubles, pulls whole tables before the query starts, and pushes nothing down. A typed, streaming path from JDBC result sets and Trino result pages into engine batches already exists for `save to` local files.
- Built-in functions are expanded for the active connector's dialect at compile time, so a plan compiled for DuckDB can't be split and sent to Trino as is, and the engine can't run Trino-only expansions.
- TD data is large, governed in Trino, and billed by scan, so pulling it into a local JVM is the expensive path.
- The detailed plan (current-state evidence with file:line, the pushdown algorithm, correctness table, and the PR chain) is `plans/2026-12-03-federated-queries.md`.

## Design

Lane: Standard. This is new user-facing behavior that touches always-gate areas: profile scope (reserved connector names, what a statement may reach) and a security boundary (shipping local rows into remote query text).

User flow:

- A user's profile holds `td` (Trino) and the wvlet engine, which is active (the default for `wvlet run` and the REPL).
- The user runs `import 'data/labels' as labels`, then `from td.events e join labels.main.tags t on e.tag_id = t.id group by t.name agg _.count`. No `use` is needed.
- `explain` shows the split: the SQL sent to `td` with its pushed filters, joins, and aggregation, whether rows of `labels` are shipped into it, and what the engine runs.
- The result matches what one engine holding both tables returns.
- If the plan would pull more rows from Trino than the remote-row limit allows, the statement fails before or while fetching, and the message names the connector and the SQL. The user adds a filter or raises the limit in the profile.
- A statement whose tables are all on `td` runs on Trino whole, as with `use td` today.
- After `use td`, the same statements work: `import` attaches L-Store databases to the profile's in-process engine while Trino is active.
- When the user wants Trino to run a part as written, they pin it: `model recent in td = { … }` for a Wvlet query, or `from sql"…" in td` for raw Trino SQL. Both then join like any table.

Decisions:

- **No new reference syntax.** The first name part is a catalog in one namespace per session: profile connectors, imported aliases, and the reserved names `system`, `tpch`, `tpcds`, `gpu`, `cpu`, and the engine's own catalog. `use` only sets defaults for unqualified names; it never limits what a statement can reference.
- **Collisions are rejected, not ranked.** `import … as x` fails when `x` is a connector name, and a profile with a connector using a reserved name fails to load.
- **Each imported alias belongs to the engine that attached it:** an L-Store database to the wvlet engine, a DuckDB attachment to that DuckDB connector.
- **`import` of an L-Store database works whatever connector is active.** Under Trino or Snowflake it attaches to the profile's in-process engine.
- **Name-resolution changes go through the Lean gate.** Registering imports in the compiler's namespace changes `resolveTableRef`, so that change updates the `NameLookup` model first.
- **Single-connector statements go to their connector whole**, whichever connector is active.
- **Mixed statements run with the wvlet engine as coordinator**, also after `use td`. The engine runs on every JVM, needs no write access to TD, and already has hash joins with runtime filters and join ordering. Mixed statements are compiled for the engine's dialect, so expanded built-in functions stay runnable by the engine.
- **Source tables under Trino or Snowflake go to the coordinator too**, which fixes today's error. DuckDB keeps copying them in, as today.
- **Push the largest possible part to each connector:** filters, projections, limits, same-connector joins and aggregations, and partial aggregation below cross-connector joins. In the first version, only expressions that mean the same on both sides are pushed (comparisons, boolean logic, NULL tests, literal IN lists, integer and decimal arithmetic, simple casts). Function calls stay on the engine until a part can be compiled for its own dialect.
- **Ship small engine-side inputs to the remote** as typed `VALUES`, chosen by their actual size at run time. The remote then runs the join and the aggregation above it, and the engine receives aggregated rows.
- **Shipping stops at the data boundary.** Shipped rows end up in TD and Snowflake query history, and temporary copies in their storage. Engine tables, local files, and `values` are shipped by default. Slack rows and rows from another remote connector are shipped only when that connector's profile entry allows it, and `explain` shows every shipment.
- **Dynamic `IN`-list filters, integer and date keys first**, cover joins where shipping doesn't apply. String keys (common in TD) come later, so until then shipping is the main tool for TD joins.
- **Rows come back as text parsed into the declared types**, reusing the existing export path. This replaces JSON-line copies for engine targets. Arrow or Parquet transfer is a measured later step, adopted only if it wins.
- **Correctness rules decide what may be pushed.**
  - Each connector part is one remote query, with no shared snapshot across connectors.
  - Float comparisons stay on the engine (NaN semantics differ).
  - String ordering is pushed only to connectors that compare strings by bytes.
  - `not in` is pushed only when NULL can't appear.
  - In the first version, remote timestamp-with-time-zone columns are output-only: comparing, joining, grouping, or ordering on them fails with an error instead of comparing their text.
- **Remote-row guard on by default** for Trino and Snowflake: 1,000,000 rows, counted as rows, set in the profile.
- **SQL generation per dialect is the foundation.** Each dialect gets generation tests from the first change that sends SQL to it. After that, a construct can be pushed to a dialect only with its own generation tests and a round trip in the conformance suite.
- **Flows switch to the same keyword: `stage <name> in <connector>`.** `stage … on` becomes a parse error that suggests `in`; only `flow.md`, one comment, and one test use it today.
- **The runner decides the split, and its toggles live in the runner**, since the split happens before the engine planner and only on the JVM. Engine `Optimization` toggles are added only for engine changes (dynamic filters).
- **Users can pin a part to a connector with `in <connector>`.** Wvlet already uses `in` for where something lives or which engine applies (`def f in trino`, `type t in <catalog>.<schema>`, `create schema s in '<uri>'`), so one keyword means "run this there" everywhere:
  - `sql"…" in <connector>`: raw SQL sent to that connector unparsed (today `from sql"…"` goes to the active one). It covers dialect features Wvlet can't express or push.
  - `model <name> in <connector> = { … }`: a Wvlet query run on that connector as one part. It is compiled for that dialect, so `in trino` function variants work, and `wvlet build` materializes it there.
  - `in <connector>` may follow any `from` or `join` input that is raw SQL or a `{ … }` subquery: after a join input the parser expects `on` or `using`, so `join sql"…" in td as r on …` is unambiguous. A stored table can't be pinned elsewhere (`from duck.t in td` is an error).
  - A pin says where a part runs; the executor decides how its other inputs get there. It inlines a small input as `VALUES`, or copies a larger one into a temporary table on that connector when the connector allows it (DuckDB today; Trino and Snowflake when their profile entry names a writable staging schema). It never splits the pinned part or pulls the connector's rows into the engine.
  - When neither works, the error is the hint: it names the input, its row count, the inline limit, and what would enable a temporary copy (the connector's staging-schema setting), or suggests filtering the input.
- **A Lean model proves the split.** A new `Federation` model covers the cut, filter movement through joins, partial aggregation, and shipping. Its traces are replayed against the runner's pushdown, and changes to those rules update the model first.
- **Contract page:** `design/federation.md` lands with the first execution change, and later changes extend it.
- **No inline pinned form for now.** `sql"…" in <connector>` and `model … in <connector>` cover the needs so far; `{ … } in <connector>` can come later without changing either.
- **Proof:** a conformance test splits TPC-H tables across two DuckDB connectors and an imported L-Store database, and compares every query with one DuckDB holding all tables, with each toggle on and off. A Trino variant runs where Trino tests run.
- **Scope:** JVM CLIs only. The npm and Native CLIs keep today's single-engine error.

## Alternatives and Why Not?

- **Engine as primary everywhere, pull remote tables and run all joins locally.** Loses to Trino on TD-scale scans, pays scan billing plus transfer, and bypasses Trino's access control and audit.
- **Pure SQL wrapper, error on mixed statements.** That's today's behavior; it can't join TD with L-Store, local files, or Slack, which have no SQL engine of their own.
- **The active SQL engine as coordinator, staging the other tables into it.** Needs write access to staging schemas in TD (often unavailable), adds a write per statement, and only DuckDB can take staged rows today.
- **`import connector td as x` / DuckDB-style `ATTACH`.** Profile connectors are already catalog names, so this adds a second name for each. Connection strings in query text would also bypass the profile, which is the credential and server-session boundary.
- **Connector-qualified raw SQL, `from td.sql"…"`.** Reads like a table name, and gives "run this there" a second spelling next to `in <connector>`.
- **`on <connector>`, as flows had it.** Collides with `join … on <condition>` on join inputs, while `in` already means location and dialect in Wvlet.
- **No user control, planner only.** The planner can't know every dialect feature or cost a user knows, and DuckDB users already reach for `postgres_query` for the same reason.
- **JSON-line copies as the transport.** Round decimals through doubles and copy whole tables before the query starts. A typed streaming path already exists.

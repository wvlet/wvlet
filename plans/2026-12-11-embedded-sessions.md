# Embedded engines as sessions, managed by Wvlet statements

## Goals

- Manage data in an embedded engine with Wvlet statements, as PostgreSQL clients do with SQL, instead of table-specific API calls.
- Keep the binding API to lifecycle only: open an engine, run query text, close it.
- Make an engine behave as one session, like a REPL: a `model` defined in one call is used by later calls, and a redefinition takes effect.

## Background

- The C API (#3016) and the JVM `WvletEmbed` (#2512) have a `registerTable(name, path)` call. Neither is in a release yet (the latest is v2026.12.0). Queries already read files directly (`from 'data/orders.parquet'`, schema from the file), and `model orders = { from '...' }` names one.
- A probe on `WvletEmbed` shows that definitions already carry over between calls: `model n = { from 'nation.parquet' }` in one call, then `from n` in the next returns 25 rows. The compiler keeps every unit (`GlobalContext.getContextOf`), and `WvletEmbed` never releases one (`EditorSession` does).
- What is wrong: a redefinition does not take effect, because name lookup picks the oldest unit (`model m1` redefined from 2 to 3 rows still counts 2). And units pile up, so each call recompiles every earlier call's text, queries included.
- `WvletEngineSession` mixes engine-wide state (saved tables, attached L-Store databases) with `currentDb` from `use`. Transactions are `transaction { }` blocks inside one call, so they never span calls.

## Design

Lane: Standard — changes the public embedding API (JVM and C).

### User flow

- Open an engine: `wvlet_engine_open(config_json)` / `WvletEmbed.open(baseDir)`. An engine is one session: it holds its data (tables written by `save to` / `create table`, databases attached with `import database`, the current database from `use`) and its Wvlet definitions (`model`, `type`, `val`, `def`).
- Run text: `wvlet_engine_query_json(engine, text)` / `engine.query(text)`. Statements run in order; the last query's rows come back.
- Define once, reuse later: `model orders = { from 'data/orders.parquet' }` in one call, then `from orders ...` in the next. A later definition of the same name replaces the earlier one. A call that fails to compile or run keeps none of its definitions.
- For an isolated session, open another engine. Two engines share data by attaching one L-Store database folder.
- Close the engine.

### Decisions

- Remove `registerTable` from the JVM API and `wvlet_engine_register_table` from the C API; both are unreleased (the latest release is v2026.12.0). Docs use `from '<file>'` and `model` instead.
- No separate session API: the user confirmed an engine is its own session.
- The engine keeps each definition of a successful call as its own compilation unit, keyed by name, and releases the call's unit afterwards; queries and `save to` of earlier calls are not kept. A new definition of a name releases the earlier unit, so name lookup itself does not change (no Lean-model gate).
- A broken earlier definition fails only the queries that use it.

### Gates

- `runnerJVM/testOnly wvlet.lang.embedded.*` (definitions carry over, redefinition takes effect, a failed call keeps nothing, two engines don't see each other's models), `make test` in `wvc-lib`, and the full `native.yml` matrix.

## Alternatives and Why Not?

- **Views on the Wvlet engine for naming files:** they need engine work that `model` already covers at compile time.
- **Keep releasing nothing (today's behaviour):** redefinitions are ignored and every call recompiles all earlier text.
- **Engine plus several sessions sharing its tables:** needs `WvletEngineSession` split into engine and session state; nobody needs in-process data sharing across sessions yet.
- **Persist definitions to files in the base folder:** makes a call write to disk and changes the user's project files.

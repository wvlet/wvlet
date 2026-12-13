# Access control core: AccessControl, AccessCheck, and grant syntax

Phase 3 of [the access control plan](2026-12-13-access-control.md) (copied into this PR from the goal).

## Goals

- Enforce per-principal grants on catalogs, schemas, and tables in the compiler, so every backend (wvlet engine, DuckDB, Trino, Snowflake) gets the same check.
- Keep everything unchanged when no policy is configured: the default allows all, and the compiled plans of `spec/basic` stay identical.
- Start before real identity exists: the server's static bearer token maps to one admin principal until the OIDC / authenticator item lands.

## Background

- Names resolve in `RelationRefResolver` (Typer) through `context.catalog` and the connector catalogs registered on the `GlobalContext`. Name lookup has a Lean model, so the check must not change which candidate a name picks, only whether a picked table is visible.
- Each server session already gets its own `WvletScriptRunner` and `Compiler`, so a principal can be bound per compiler without shared state.
- `show tables` / `show schemas` compile to backend SQL (information_schema) on DuckDB/Trino and to `Catalog.listTables` on the wvlet engine, so hiding can't rely on one backend's listing.
- Profiles moved from YAML to JSONC (`profiles.json`) and snakeyaml is gone, so the policy file should be JSONC too.
- `wvlet-lang` builds on JVM, JS, and Native; ServiceLoader discovery is JVM only.

## Design

Lane: **Standard** — a new security boundary (always-gate) and new user-facing syntax.

User flow (operator of a hosted server):

- Writes an `access.json` (JSONC) with orgs, groups and their members, and grants, and passes `--access-policy <path>` to `wvlet server` (no auto-discovery, so a policy is never dropped by accident).
- Starts the server; the static bearer token is the admin principal, so behavior matches today until per-user identity lands. In this phase non-admin principals come only from embedding and tests (`WvletScriptRunnerConfig` takes a principal and a policy); the CLI and server pick users in the identity phase.
- A principal without `usage` on a schema sees it neither in `show schemas` nor in name resolution ("table not found"); with `usage` but no `read`, a query fails with `PERMISSION_DENIED` naming the table and action.
- An admin runs `grant read on schema sales.analytics to group analysts`; the grant is written back to `access.json` and applies to the next statement. `show grants on table …` / `show grants to user …` list them; `revoke` removes them.
- Fails closed: a configured policy file that is missing or unparsable at startup stops the server; a bad edit at reload keeps the last good policy and logs the error. Only dropping the flag returns to allow-all.

Decisions:

- **`usage` covers only its object; other privileges cover what is inside and imply `usage`.** Otherwise `usage` on a catalog would show all its schemas, and the plan's example (`usage on catalog sales to org`, `read on schema sales.analytics to group analysts`) could not show a catalog with only some of its schemas.
- **Unresolved names are checked too:** a name the catalogs don't know is sent to the backend as written, so hiding it in the catalog alone would not stop the read.
- **Admins run the same checks and always pass**, so the phase and the catalog wrapping are exercised in the all-granted run; admins also see unfiltered `show` output.
- **Types in `wvlet-lang`** (`wvlet.lang.access`), so the compiler on every platform can check: `Principal(user, groups, org, isAdmin)`, `SecurableObject` (catalog, schema, table, connection, org), `Privilege` (`usage`, `read`, `append`, `write`, `create`, `ownership`), and `AccessControl` (check, visible, grant, revoke, list grants). Implications (`ownership` ⊇ all, `write` ⊇ `append`) and hierarchy (catalog grant covers schemas and tables) live in one place.
- **`AccessControl.allowAll` is the default**; when it is active the compiler skips the new phase and catalog wrapping entirely, which is what keeps plans identical.
- **File policy:** `FileAccessControl` reads JSONC through uni `FileSystem` (cross-platform), reloads when the file's modification time changes, and rewrites it on `grant` / `revoke` (the file becomes machine-owned once grants are issued: comments are dropped; a write re-reads the file first, so a hand edit isn't lost). A JVM `AccessControlProvider` ServiceLoader registry (like `ConnectorFactoryProvider`) lets other stores (OPA, Polaris, a server-side table) plug in later; the file provider is the built-in one.
- **Hiding by catalog wrapping:** with a non-default policy, the compiler wraps the default and connector catalogs in an `AccessFilteredCatalog` that drops schemas and tables without `usage` from `findTable`, `listSchemas`, and `listTables`. Name lookup then sees them exactly as absent, so errors say "not found". No file in the Lean list changes (hidden ≡ absent is an input to lookup, not a new rule); `NameLookupConformanceTest` runs, and a test covers a hidden `conn.t` falling through like an absent one.
- **`AccessCheck` phase** after `Typer`: walks each resolved statement and collects (object, privilege): table scans → `read`; `save` / `append` / `insert` / `delete` / `update` / DDL → `write`, `append`, `create`, or `ownership`; `use` → `usage`; `RawSQL` relations, `sql"…"` expressions written in user units (stdlib and preset templates are exempt: 888 stdlib functions are `sql"…"`), and backend table functions → `usage` on the connection; model references → the model's resolved body, checked with the caller's grants (invoker rights), including `model … in <connector>`; local file paths → admin only. It fails with `PERMISSION_DENIED` on the first denial and records the checked set on the compilation unit. Unqualified names are qualified with the context's default catalog and schema before the check.
- **`show tables` / `show schemas` / `show catalogs` for a non-admin under a policy** compile to a `Values` relation of the visible names from the filtered catalog, so hiding works on every backend; under allow-all they compile as today.
- **Scan assertion:** where the runner hands each relation to a connector or the engine (after model expansion and the federation split), every `TableScan` must be in the statement's checked set; a miss is an internal error (fail closed).
- **Grant syntax** in both parsers: `grant <privs> on (catalog|database|schema|table|connection) <name> to (user|group) <name> | org`, `grant run_job to …` parses but is reserved for phase 4, `revoke … from …`, and `show grants on <object>` / `show grants to <principal>` (the existing Trino `show grants on` keeps passing through when no policy is active). Requires `ownership` on the object (or admin).
- **Server:** `WvletServerConfig.accessPolicy`; each session's compiler gets the admin principal while the static token is the only authenticator, and an anonymous loopback server without a token also runs as admin (today's behavior).
- **Overlap with parallel sessions:** L-Store tables are checked as `<catalog>.main.<table>` until L-Store schemas land; this work stays out of the L-Store catalog and DDL files and of the project manifest loading (`wvlet.json`); `create schema` is checked as `create` on the catalog without new syntax.
- **Two PRs:** (1) plan copy, types, file policy, catalog wrapping, `AccessCheck`, scan assertion, server wiring; (2) `grant` / `revoke` / `show grants`, the `design/access-control.md` page, website docs, `for-ai-agents.md`, and the bundled skill.
- Tests: `AccessCheckTest` per statement kind (allowed, denied, hidden), a federation test with two catalogs, a model that reads a denied table, and a `spec/basic` run as an admin under a file policy that compares plans with the allow-all run.

## Alternatives and Why Not?

- `access.yml` as the goal says (decided: JSONC): snakeyaml was removed with profiles' move to JSONC; one config syntax is simpler.
- Checking inside `RelationRefResolver` while resolving: mixes policy into the Lean-modeled lookup and misses writes, DDL, and raw SQL; a separate phase sees the whole statement.
- A separate `access.grants.json` for statement-issued grants, keeping the hand-written file read-only: two sources to audit for one policy.
- Filtering `show tables` result rows after execution: needs per-backend column knowledge; compiling to `Values` from the filtered catalog is backend-neutral.
- Mirroring grants into the backend: out of scope by the goal.

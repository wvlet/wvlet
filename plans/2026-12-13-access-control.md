# Access control for hosted Wvlet

## Goals

- Let a hosted Wvlet server serve many people: each request carries a user identity, and each query may read or change only the catalogs, schemas, and tables that user was granted.
- Grant to users, groups, and orgs. An org is the tenant: catalogs belong to one org, and grants don't cross orgs.
- Enforce grants in Wvlet for every backend, including Snowflake and Trino, without copying them into those systems. External DBMSs are reached through connections that each hold one service credential.
- Out of scope: column-level grants, row filters, column masks, definer-rights models, deny rules, and mirroring grants into Snowflake or Trino.

## Today

- [`design/server.md`](../design/server.md): the server listens on loopback, one shared bearer token (`WvletServerConfig.authToken`, `WvletServer.withBearerAuth`) guards RPC, and "any token holder sees every session's queries".
- Process-wide policies only: `RemoteAccess` (`--allow-remote`) and `UdfPolicy` (off in the server).
- The parser already reads `show grants` / `show role grants` (`ShowType.grants`, `ShowType.roleGrants`) for Trino pass-through; `StatusCode` has `UNAUTHENTICATED` and `PERMISSION_DENIED`.

## Model

- **Principals:** `user`, `group`, `org`. A user's effective grants are the union of grants to the user, to each of their groups, and to their org. No deny rules, so there is no precedence order.
- **Objects:** catalog → schema → table/model, matching `Catalog.TableName(catalog, schema, name)`. A grant on a catalog or schema covers everything under it, including objects created later.
- **Projects** are a separate object: a folder or Git repo of `.wv` files (models and flows) deployed to the server as one unit, the folder that modules already resolve from. Flows are granted through their project.
- **Connections** are a separate object: a backend (Snowflake, Trino, DuckDB) with its service credential. One or more catalogs are served through a connection. Unity Catalog does the same (`USE CONNECTION`).
- **Privileges:**

| Privilege | On | Allows |
|---|---|---|
| `usage` | catalog, schema | see the object and resolve names under it |
| `read` | catalog, schema, table | read rows |
| `append` | catalog, schema, table | add rows (`append`, `insert`) |
| `write` | catalog, schema, table | `append`, `insert`, `update`, `delete`, and `save` over an existing table; implies `append` |
| `create` | org, catalog, schema | create projects (on the org), or schemas and tables under a catalog or schema |
| `ownership` | any | alter, drop, grant, and revoke; implies all others |
| `run_job` | org | start jobs (queries and flow runs), which use the server's compute |
| `trigger` | project, flow | start runs of the project's flows (`run flow`, `wvlet flow run`, the UI) |
| `deploy` | project | push a new version of the project, changing any of its flows, models, schedules, and hooks; implies `trigger` |
| `usage` | connection | send SQL to the connection directly: `sql"…"` blocks, connector pass-through, and backend table functions |

- Names describe the action rather than a SQL keyword: a flow-style query reads a table without `select`, and Snowflake's `MODIFY` means changing settings. The SQL parser may accept `select` as `read` and `insert` as `append`.
- An org admin owns the org's catalogs. A server admin manages orgs and connections.
- `usage` on a connection reaches everything its credential reaches, bypassing table grants on the catalogs it serves, since Wvlet can't check SQL it doesn't parse. Grant it like admin access. The in-process DuckDB connection can read the server's files, so only server admins get it.
- Models expand inline at compile time, so reading a model needs `read` on the tables it reads (invoker rights).

### Jobs and flows

- A **job** is anything that uses compute: an interactive query, a statement from an agent, or one run of a flow. Every job needs `run_job`, separately from data grants, as BigQuery separates `jobUser` from data roles and Snowflake requires `USAGE` on a warehouse. Without it a user can still browse what `usage` shows. Quotas and limits per org or group attach here later.
- **Flows are granted through their project.** Grants on a project cover every flow in it, including flows added later, as a schema grant covers its tables. Creating a project needs `create` on the org; `deploy` changes its contents (usually from CI on a Git push); `trigger` starts its flows; `ownership` grants and sets the run-as identity. Per-flow `trigger` grants are an exception for one flow shared outside its team. Digdag and dbt Cloud also grant per project; per-DAG permissions in Airflow tend to be regrouped by role.
- **Run-as identity, one per project.** Every run, manual or scheduled, runs as the project's run-as principal: its owner, or a service account the owner owns. Flows don't choose their own, so one principal's grants are reviewed per project. No person is present on a scheduled run, so it can't run as the caller. A user with `trigger` therefore causes reads they may lack themselves; that is safe because flow parameters bind values only, never table or stage names (see [flow syntax](../website/docs/syntax/flow.md)), so a caller can't redirect a run to other tables.
- **`deploy` carries the run-as principal's reach.** A deployer can write a flow that reads anything the run-as principal can, so grant `deploy` only to people (or CI) trusted with those grants, and keep the run-as principal's grants narrow. A change of run-as principal needs `ownership`, not `deploy`.
- **Checked on every run, not at creation.** Each stage, sensor (`wait until`), and `save` / `append` is checked against the run-as principal's grants when it runs, and the run itself needs that principal's `run_job`. Revoking the run-as principal's access stops the project's flows on their next run with `PERMISSION_DENIED`, recorded in the run store. Disabling a user disables the projects that run as them; an org admin can move ownership.
- Notification hooks (`on_failure`, `on_success`, `on_finish`) that post through a connection need `usage` on it for the run-as principal.
- Run history and logs are visible to the project's owner, holders of `deploy` or `trigger`, and org admins.
- Tag-based grants (every flow tagged `team=finance`) are left out: harder to audit, since who has access depends on evaluating tags.

### Projects

Today a project is implicit: the folder `-w` names (`WorkEnv.path`, default the current folder), whose `.wv` files resolve as modules (skipping `spec/` and `target/`), with outputs under `target/` and connections in `~/.wvlet/profiles.json`. It has no name, root marker, or version, so a server can't identify, grant, or roll it back.

- **Manifest.** A `wvlet.json` (JSONC, like `profiles.json`) marks the project root: `name`, `target` (default catalog and schema for models and flow saves, like dbt's target schema), and `runAs` (used only on a server). The root is the nearest `wvlet.json` above the current folder; `-w` overrides. Without one, the folder is an unnamed project as today, so local use doesn't change. JSON rather than a Wvlet `project` statement, so editors, CI, and the server read it without the compiler.

```jsonc
{
  "name": "finance_etl",
  "target": { "catalog": "prod", "schema": "finance" },
  "runAs": "svc-finance"
}
```

- **Deploy.** `wvlet deploy` uploads the project's `.wv` files and manifest (not `target/` or `spec/`) as a new revision, recording the Git commit and the deployer. It needs `deploy` on the project, or `create` on the org for a new one. Flows and schedules come from the active revision, each run records the revision it ran, and a rollback activates an older one. Push from CI rather than having the server pull from Git, so the server holds no Git credentials; pulling can come later.
- **`runAs` needs `ownership`.** A deploy whose manifest changes `runAs` is rejected unless the deployer holds `ownership`; otherwise `deploy` could pick a stronger identity.
- **Names.** A project name is unique within an org.
- **Not data.** A project owns no data: models and flows write into catalogs and schemas, which need grants for the run-as principal. `package` stays a namespace inside a project, with no grants.
- **Later:** imports across projects (project dependencies in the manifest; vendor shared files meanwhile, as the docs recommend), and per-environment settings in the manifest (profiles and `-p` cover them).

### Syntax

```wvlet
grant read on schema sales.analytics to group analysts
grant write on table sales.analytics.daily to user alice@example.com
grant usage on catalog sales to org
grant run_job to org
grant deploy on project finance_etl to user ci-finance
grant trigger on project finance_etl to group finance
grant append on table sales.raw.events to user ingest-bot
revoke read on table sales.raw.events from group analysts
show grants on table sales.analytics.daily
show grants to user alice@example.com
```

## Enforcement

- **One check, in the compiler.** After name resolution (`Catalog.findTable` has bound each reference to a `TableDef`), an `AccessCheck` phase walks the resolved plan and collects every (object, action) the statement touches: table and model references, file scans, table functions, `save` / `append` / `delete` / DDL, `use`, `show` / `describe`, and raw SQL. It asks `AccessControl.check(principal, object, action)` for each and fails with `PERMISSION_DENIED`. Federation, dialect choice, and the engine all run after it, so every backend gets the same check.
- **Scan assertion.** After optimization and the federation split, every scan in the final plan must be in the checked set. Rewrites only drop scans, so a miss is a compiler bug; fail closed with an internal error.
- **Hiding.** Objects without `usage` are absent: `show schemas` / `show tables`, `describe`, the UI's catalog browser, and name-resolution errors filter them, and errors say "not found" rather than `PERMISSION_DENIED`, so names don't leak.
- **Escape hatches, denied unless granted:** raw SQL and backend table functions (`usage` on the target connection); local file paths on the server (server admins only); remote paths (`--allow-remote` becomes a per-org allow list, later per-principal storage-location grants); UDFs stay off.
- **Caches.** Catalog, schema (e.g. `parquet_dataset_schema_cache`), and compiled-plan caches are shared across sessions: run the check on every statement after a cache hit, and never key a cache only by query text.
- **Query monitor.** Users list and cancel their own queries; org admins see their org's; server admins see all.

### External DBMSs (Snowflake, Trino)

- Each catalog is served through one connection with a service credential. The connection's own privileges are the ceiling of what any Wvlet user can reach; document least-privilege setup (one Snowflake role per Wvlet catalog).
- Grants are not mirrored into Snowflake; Wvlet's check is the only per-user check, so raw SQL needs `usage` on the connection (it can reach tables through `IDENTIFIER()`, `EXECUTE IMMEDIATE`, procedures, and `information_schema`).
- System schemas (`information_schema`, `snowflake.account_usage`, Trino's `system`) need explicit grants like any schema.
- Audit only: set Snowflake `QUERY_TAG` (and Trino `X-Trino-Client-Tags` / source) to the Wvlet user and query id, so backend query history traces to a person.

## Authentication

### Wvlet server

- An `Authenticator` turns a request into a `Principal(user, groups, org, claims)` stored as a uni `RequestAttribute`. Implementations:
  - `StaticTokenAuthenticator`: today's `--auth-token`, mapped to a single admin principal, so local use doesn't change.
  - `OidcAuthenticator`: verifies an IdP's JWT (issuer, audience, expiry), maps claims to user (`email` or `sub`), groups (`groups` claim, configurable), and org (configurable claim or a fixed org per issuer).
  - `ApiKeyAuthenticator`: hashed per-user keys for service accounts and agents.
- The session (`ScriptRunnerSessions`) is bound to its principal; a request for another principal's session is rejected.
- Listening beyond loopback stays off unless an authenticator other than the static token is configured, and TLS is terminated in front of the server.

### uni (cross-platform, separate PRs in wvlet/uni)

uni already has the pieces to build on: pure-Scala RSA PKCS#1 v1.5 verification (`Rsa.verifySha256`), `Sha256`, `Base64`, `HttpFilter` / `RxHttpFilter` chains, `RequestAttribute`, and JWT signing for Google service accounts (`GoogleOAuth.jwtAssertion`). Missing:

1. **`wvlet.uni.auth.Jwt`:** parse compact JWS, verify RS256 (on `Rsa.verifySha256`), ES256 (ECDSA P-256; needed by some IdPs), and HS256; validate `iss`, `aud`, `exp`, `nbf`, `iat` with a clock-skew allowance; reject `alg: none` and algorithm mismatches with the key. JVM, JS, and Native, pure Scala.
2. **`Jwks` and `OidcDiscovery`:** fetch `/.well-known/openid-configuration` and `jwks_uri`, cache keys by `kid`, refetch on an unknown `kid` at most once per interval, honor `Cache-Control`.
3. **`AuthFilter`:** an `RxHttpFilter` that reads `Authorization: Bearer`, calls a pluggable verifier, and sets an identity `RequestAttribute`, answering 401 with `WWW-Authenticate`. Paths to skip (static UI assets) are configurable.
4. **Client flows:** OAuth 2.0 authorization code + PKCE for browser UIs (Scala.js), the device authorization grant for CLIs, a token store with refresh, and an `HttpClientConfig` request filter that adds the bearer token.

Wvlet keeps the parts specific to it: claim-to-principal mapping, grants, and the check.

## Storing grants

- An `AccessControl` interface (check, list visible objects, grant, revoke, list grants), registered like `ConnectorFactoryProvider`.
- First implementation: an `access.yml` next to `profile.yml` (orgs, groups, grants), reloaded on change; `grant` / `revoke` statements write to it.
- Later: a server-side store (an L-Store table outside data versioning, so time travel or branches never restore revoked access), and adapters for OPA or an Iceberg REST catalog's (Polaris) grants.
- Audit log: one record per decision (principal, object, action, result, query id).

## Phases

1. **uni auth:** `Jwt`, `Jwks` / `OidcDiscovery`, `AuthFilter` (uni PRs, then a uni bump).
2. **Server identity:** `Authenticator` implementations, principals bound to sessions, per-user query visibility, raw SQL / table functions / local paths denied for non-admins.
3. **Grants:** `AccessControl` with `access.yml`, the `AccessCheck` phase, the scan assertion, metadata filtering, `grant` / `revoke` / `show grants`. Update `design/server.md`, website docs, `for-ai-agents.md`, and the bundled skill.
4. **Jobs, projects, and flows:** `wvlet.json` and root discovery, `wvlet deploy` with project revisions, `run_job`, projects with `deploy` / `trigger` / `ownership`, one run-as identity per project, per-run checks, run-history visibility. Update `website/docs/syntax/flow.md`.
5. **External DBMSs:** per-catalog service connections, system-schema grants, `QUERY_TAG` audit, least-privilege docs.
6. **Clients and UI:** CLI device-flow login (`wvlet login`), browser login in the server UI, admin views of orgs, groups, and grants, the audit log.

## Tests

- `AccessCheckTest`: each statement kind collects the expected (object, action) set; denied cases fail with `PERMISSION_DENIED`, hidden ones with "not found".
- A federation test with DuckDB plus a second catalog: a user with `read` on one catalog cannot reach the other through joins, models, CTEs, subqueries, or `use`.
- A conformance test that runs `spec/basic` with an all-granted principal and expects identical results (the check must not change plans).
- uni: JWT verification against RFC 7515 / 7518 vectors and tokens from a fake IdP (an in-process server with a JWKS), including key rotation and expiry.

## Open questions

- Do a project's `package` declarations need grants of their own, or is the project enough?
- `run_job` per org only, or also on compute pools once the server has more than one?
- Org claim: a dedicated claim, or one issuer per org?
- Do org admins create connections (bring their own Snowflake credentials), or only server admins?
- Should `read` on a catalog imply `usage` on it, as Unity Catalog does not?

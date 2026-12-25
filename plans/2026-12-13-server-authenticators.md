# Wvlet server identity: authenticators and per-user sessions

## Goals

- Let a hosted server tell its users apart: every RPC request carries a verified `Principal`, so the access policy (`--access-policy`, merged in #3135 / #3146) restricts real users instead of everyone running as `Principal.admin`.
- Keep local use unchanged: `--auth-token` / `WVLET_SERVER_TOKEN`, or no token on loopback, still means one admin.
- Let users see and cancel only their own queries; org admins see their org's, server admins see all.
- Phase 2 of the permission-control goal; projects, `run_job`, and per-run checks of flows stay in phase 4.

## Background

- `WvletServer.withBearerAuth` compares one static token on POST requests; GET requests (the web UI's static assets) pass. The HTTP server binds `127.0.0.1` (uni's default); there is no option to listen elsewhere.
- Every session runs as `Principal.admin` (`queryDesign`), so `design/access-control.md` and the remote-server docs say grants don't restrict server users yet.
- `ScriptRunnerSessions` keys runners by the client-chosen session id (and profile); `QueryService.list` / `cancel` / `detail` / `fetchNext` serve any query id to anyone.
- uni 2026.12.4 (#3226) adds `wvlet.uni.auth`: `AuthFilter` (bearer token → identity `RequestAttribute`, 401 with `WWW-Authenticate`), `Jwt` / `JwtVerifier`, `Oidc.verifier(issuer)` with JWKS caching and key rotation, and RPC methods taking a `RequestAttributes` parameter that the dispatcher fills from the request (the caller can't set it).
- The compiler's `AccessCheck` already requires `usage` on a connection for raw SQL and table functions, and an admin for local file paths, so non-admin restrictions on queries come from the policy once the principal is real.

## Design

Lane: Standard — a security boundary (always-gate). Direction comes from the goal's "Authentication" section, which the user approved with the chain's merge authorization ("merge when green").

- **User flow (operator).** Today: `wvlet server --auth-token …` and nothing changes. To host it: `wvlet server --host 0.0.0.0 --oidc-issuer https://idp.example.com --oidc-audience wvlet --access-policy access.json` (TLS terminated by a proxy in front). Users send their IdP's ID/access token as `Authorization: Bearer`; their queries run as `alice@example.com` with groups and org from the token. Service accounts and agents use API keys from `--api-keys keys.json`. A bad or expired token gets 401; an unreachable IdP gets 503.
- **`Authenticator`**: maps a bearer token to `wvlet.lang.access.Principal` (the core item's type; no second one). Three kinds, tried in this order, any combination:
  - Static token: the existing option, constant-time compare, `Principal.admin`.
  - API keys: a JSON file of `{ "sha256": "<hex>", "user": …, "groups": […], "org": …, "admin": false }`; only SHA-256 hashes are stored, read at startup (fail closed if invalid). Docs show how to mint a key and its hash.
  - OIDC: `Oidc.verifier(issuer)` with audience; claims map to user (`--oidc-user-claim`, default `email`, then `sub`), groups (`--oidc-groups-claim`, default `groups`), and org (`--oidc-org-claim`, or a fixed `--oidc-org`). Tokens that are not JWTs skip it.
- **Wiring**: uni's `AuthFilter` replaces `withBearerAuth`; a wrapper sends only POST requests through it (the filter knows paths, not methods), so the UI's assets load and the existing token tests keep passing. The dispatcher passes the request's attributes to RPC methods; `FrontendApi`'s query calls gain a trailing `RequestAttributes` parameter with an empty default, so clients don't change. Without any authenticator (loopback, no token), requests run as admin, as today.
- **Admins**: server admin = `Principal.isAdmin` (static token, API key `admin: true`) or the policy's `admins`. Org admins are new in the policy file: `"orgAdmins": { "acme": ["carol@example.com"] }`, read through `AccessControl.isOrgAdmin`.
- **Sessions bound to principals**: one session key (principal + session id + profile) is shared by `ScriptRunnerSessions` and the queue's one-query-per-session rule, so the same session id from two users gives two runners that neither share state nor wait on each other. Each runner compiles as its principal. Idle eviction spares only the admin's default session; users' default sessions are evicted like others.
- **Profiles**: a request naming a profile other than the server's default switches to that profile's connectors and credentials, so only admins may do it.
- **Query visibility**: each query records its principal. `list` (rows, facets, and counts) covers own queries (org admins: the org's; server admins: all); `getQueryInfo`, `getQueryDetail`, and `cancelQuery` on someone else's query answer "not found", so ids don't leak. Retries are deduplicated by (principal, request id), so one user can't collide with another's request id. Query summaries and event logs gain the user.
- **APIs for admins only (for now)**: `FileApi` (server files), `FlowApi`, `ProjectApi`, and `TaskApi` (worker protocol) reject non-admins with `PERMISSION_DENIED`. Remote workers and `wvlet deploy` use the static token or an `admin: true` API key. Phase 4 opens flows and projects through project grants (and records the authenticated deployer); until then a signed-in non-admin's UI shows errors on the flow and file views, and the query editor and monitor work.
- **Clients**: users paste a token (IdP token or API key) into the UI's token prompt or a CLI profile's `token`, as with `--auth-token` today. IdP tokens expire, so `wvlet login` and browser sign-in with uni's OAuth flows follow in phase 6.
- **Listening beyond loopback**: new `--host`; bound wide, uni accepts any `Host` header (DNS rebinding no longer matters once every request needs a token). A non-loopback host requires OIDC or API keys, and any OIDC or API-key authenticator requires `--access-policy`; otherwise the server refuses to start (fail closed: a non-admin principal under allow-all would see everything).
- Tests: authenticator unit tests (static, hashed keys, JWTs from an in-process fake IdP with JWKS, expiry and wrong audience), `WvletServerAuthTest` cases for session isolation, query visibility, request-id collisions, profile choice, and admin-only APIs, and `WvletServerHttpTest` cases for the startup checks and `--host`. Docs: `design/server.md` (its loopback, admin-session, and deployer lines), `design/access-control.md`, `usage/remote-server.md`, CLI reference, `for-ai-agents.md`, and the bundled skill.

## Alternatives and Why Not?

- Reject a request for another principal's session id instead of namespacing: leaks that the id exists and lets one user block another's chosen id.
- A thread-local "current principal" in the dispatcher instead of `RequestAttributes`: breaks once a method hops threads; uni's parameter is the supported path.
- Org admins as an OIDC group claim: ties a policy decision to IdP setup; the policy file already lists server admins.
- Allow OIDC without an access policy: every signed-in user would read everything, including raw SQL on connections.

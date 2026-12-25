# Wvlet login and access-control admin UI

## Goals

- Phase 6 of [permission control for hosted servers](2026-12-13-access-control.md): people sign in instead of pasting tokens, and admins can see and change who can reach what without editing `access.yml` by hand.
- `wvlet login` signs a CLI user in to a server with their identity provider (device flow) and keeps the tokens fresh, so `wvlet run -t wvlet`, `wvlet deploy`, and `wvlet project` work without `WVLET_SERVER_TOKEN`.
- The server UI signs users in through the provider in the browser (authorization code + PKCE), and shows who is signed in.
- Admins get an Access view: orgs, groups, grants, and projects, plus an audit log of access decisions.

## Background

- Server identity (#3229) verifies OIDC JWTs, API keys, and the static token on every RPC call; users today paste an IdP token or API key into the UI's token prompt or a profile's `token`. Provider tokens expire within an hour, with no refresh.
- uni 2026.12.5 (already on main) ships the client side: `OAuthClient.discover` + `deviceLogin` (RFC 8628), `authorizationRequest` / `completeAuthorization` with PKCE, `BrowserLogin` for Scala.js, and `TokenStore` (file-backed, refresh with leeway, `bearerFilter`).
- `grant` / `revoke` / `show grants` (#3146) already run as statements, checked by `AccessCheck` (needs `ownership`) and written to `access.yml` by `FileAccessControl`. The policy also holds `admins`, `groups`, and `orgAdmins`, which no statement shows.
- No audit log exists yet; query events are already logged as JSON lines per UTC day under `<target>/logs`.
- The server UI (`wvlet-ui`) has a left rail of job views (Pulse, Flows, Agents, Explore) and drill-downs; it must not look like the Trino coordinator UI and must not add a chat box.

## Design

Lane: Standard — touches credentials, OAuth, and a security boundary (always-gate). Merge is authorized for this goal's PR chain by the user ("auto-merge … once CI is green and quick-review findings are addressed", and the goal's Authorization section).

### User flows

- **CLI user.** `wvlet login --server https://wvlet.example.com` (or `-p prod`) prints a URL and a short code, and waits. After the user approves at the IdP it prints `Signed in as alice@example.com (org acme, groups analysts)`. Later commands pick up the saved tokens and refresh them silently. `wvlet whoami` shows the identity the server sees; `wvlet logout` deletes the saved tokens. An expired refresh token fails with "run wvlet login again".
- **Browser user.** Opening the UI of a server with OIDC shows a sign-in screen with one "Sign in with <issuer host>" button, plus "Use a token" for API keys. After the IdP redirects back, the UI opens on Pulse, with the user's name and org in the rail footer and a "Sign out" item. When the token expires the UI redirects to the IdP again (usually silent with an IdP session) and keeps the current page.
- **Admin.** A new rail item, **Access**, shows the policy as the caller may see it (server admins: everything; org admins: their org). They pick a catalog, schema, or table and see who holds which privilege, directly or inherited, grant or revoke from there, and read the audit log of recent decisions. A non-admin sees only "My access": their own grants and groups.

### Decisions

- **Login config is public, secrets aren't.** New `--oidc-client-id` names a public OAuth client (no secret) for the browser, and `--oidc-cli-client-id` one for the device flow (default: the same id; IdPs often need a separate "native" app). The server serves `GET /v1/auth/login-config` (issuer, both client ids, scopes) without authentication, so `wvlet login` and the UI need only the server URL. Without a client id the UI keeps today's token prompt and `wvlet login` says the server has no sign-in.
- **The token sent is the OIDC ID token**, whose `aud` is the client id; the server accepts `--oidc-audience` plus both client ids as audiences. Access tokens are often opaque or aimed at another API, so they aren't sent. A refresh returns a new ID token; clients send it from the refreshed tokens.
- **Public clients only.** IdPs that let a device-flow or SPA client run without a secret (Okta, Entra ID, Auth0, Keycloak) work; Google needs a secret for its device flow, so Google users keep using API keys for now. Docs say so.
- **CLI tokens** live in `~/.wvlet/credentials/<host>_<port>.json` (owner-only), through uni's `TokenStore.withFile`. Token order stays per path, with the saved login added last: `--server` reads `WVLET_SERVER_TOKEN`, then the saved login for that URL; `-p <profile>` and `run -t wvlet` read the profile's `token`, then the saved login for the profile's host. The runner's wvlet-server connector loads and refreshes the store too. CI keeps using API keys.
- **Browser tokens** stay in the tab's `sessionStorage` as today (no `localStorage`, no cookies), so the server stays a stateless bearer-token API with no CSRF surface. The PKCE verifier waits in `sessionStorage` (uni's `BrowserLogin`); the redirect URI is the UI's own origin.
- **New `AccessApi` RPC** (read-only): `whoAmI` (principal, admin / org admin, effective grantees), `getAccessOverview` (admins, orgs with their admins, groups, and grants filtered to the caller's scope; projects with their `runAs` and active revision only, since project grants wait for phase 4's privileges), and `listAuditEvents`.
- **Changes go through statements.** The UI's grant and revoke buttons submit `grant …` / `revoke …` through `submitQuery`, so they get the same `ownership` check, the same `access.yml` write, and the same audit record as a typed statement. No second write path. Names are quoted when the statement is built, with tests for names holding quotes and backticks.
- **Owners grant too.** `grant` needs `ownership`, not admin, so the buttons show on every object the caller owns, not only for admins.
- **Audit log.** `AccessCheck` records each strict decision (lenient walks of definitions ignore denials and are skipped), once per (query, object, privilege): principal, object, privilege, allowed or denied, query id from the runner, time; plus each grant or revoke. Visibility filtering is not logged; it runs for every listing and would drown the log. Events go to JSON lines per UTC day under `<target>/logs/access-*.json`, next to query events, and to an in-memory ring (last 10,000) for the UI. Server admins see all events, org admins their org's.
- **Browser return path.** The UI saves its hash route in `sessionStorage` before sending the page to the IdP and restores it after sign-in, since the IdP returns to the registered URI only.
- **PR chain.**
  1. Server + CLI: `--oidc-client-id`, the login-config endpoint, `AccessApi`, the audit log, `wvlet login` / `logout` / `whoami`, docs (`design/server.md`, `design/access-control.md`, `usage/remote-server.md`, `for-ai-agents.md`, the skill).
  2. UI: browser sign-in, identity in the rail, the Access view and audit log, with screenshots.
- Tests: device and PKCE flows against an in-process fake IdP (uni's test pattern), `AccessApi` scoping for admin, org admin, and user, audit records for allowed, denied, and grant statements, and token resolution order in the CLI.

### Visual directions for the Access view

All three keep the existing rail, type, and tokens of the server UI; none is a table-of-everything admin console.

- **A. Reach map (chosen).** Left: the catalog → schema → table tree. Right: for the selected object, one row per privilege with grantee chips (user, group, org shapes differ), inherited grants shown faded with "from schema sales.analytics". A "View as" picker (users, groups, and orgs named in the policy) dims every object that grantee's policy grants don't reach, so an admin answers "what does group analysts reach?" and "who can read this?" on one screen. It is labelled "from the policy": groups a user gets from IdP claims are not known to the server until they sign in. Audit events for the selected object sit under it.
- **B. People first.** Cards per org, then groups as stacked member avatars, then each principal's effective access as a short sentence list ("reads sales.*, writes sales.raw.events"). Grants are edited from the person. Reads well for small teams; weak for "who can read this table?".
- **C. Ledger.** The audit log is the main surface: a time-ordered stream of decisions and grant changes, with denials highlighted and a sparkline per principal; the policy is a side panel. Strong for incident review, weak for day-to-day granting.

## Alternatives and Why Not?

- **Server-side sessions with cookies for the browser:** adds CSRF handling and server state; bearer tokens in `sessionStorage` match the CLI and the existing prompt.
- **A JSON admin API that edits grants directly:** a second write path beside `grant` / `revoke`, with its own checks to keep in step.
- **Log every visibility check:** thousands of events per catalog listing, with no extra answer for "who touched this table".
- **One PR for everything:** the UI needs the server APIs first, and the split keeps the credential-handling review small.

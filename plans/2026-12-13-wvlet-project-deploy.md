# Wvlet projects: server-side revisions and `wvlet deploy` (PR 2)

## Goals

- Let a team ship a project (a folder of `.wv` files with a `wvlet.json`) to a hosted Wvlet server as one versioned unit, usually from CI on a Git push, so the server knows which code is live, who put it there, and from which commit.
- Make a bad deploy easy to undo: every deploy is a new revision, and rolling back activates an older one.
- Leave call points where the permission-control core will check `create`, `deploy`, and `ownership`, without checking anything in this PR.

## Background

- PR 1 (#3131) added `wvlet.json` (`name`, `target`, `runAs`) and root discovery (`WvletProject.discover`) for `wvlet build` and `wvlet flow`. `name` is optional locally and identifier-safe.
- The permission design ("Projects", "Jobs and flows" in the goal) fixes the contract: deploy uploads the project's `.wv` files and `wvlet.json`, not `target/` or `spec/`; a revision records the Git commit and the deployer; flows and schedules run from the active revision and each run records it; rollback activates an older revision; CI pushes, so the server holds no Git credentials; a manifest whose `runAs` changes needs `ownership`.
- The server today compiles flows from its own `-w` folder (`FlowApiImpl.getFlowGraph`, `resumeRun`), keeps state under `<work>/target` (flow runs, item store, query event logs), and runs no scheduler: `wvlet flow schedule` is a separate CLI daemon.
- The server caps every request body at 64 KiB (`MaxRequestBodyBytes`), which `WvletServerHttpTest` gates, so one RPC can't carry a whole project.
- The server has no user identity yet: one shared bearer token. It listens on 127.0.0.1 and answers only loopback `Host` names (`WvletServerHttpTest`), and the goal keeps remote listening off until an authenticator other than the static token exists. Authenticators and grants are other items of the goal.
- `wvlet-cli-core` is shared by the JVM, Native, and npm `wvlet`, and `WvletServerClient` (uni's sync HTTP client) already talks to a server from all three.

## Design

Lane: Standard — new CLI command, new server API, and new server-side stored state. Merge authorization is inherited from the goal's PR chain.

- **User flow.** In CI, after tests pass: `wvlet deploy --server http://localhost:9090` (token from `WVLET_SERVER_TOKEN`), run on the server host or through a tunnel that keeps `Host: localhost`; deploying over the network waits for the identity item, and this PR does not loosen the `Host` check. It finds the project root like `wvlet build`, requires `name` in `wvlet.json`, uploads the files, and prints `Deployed finance_etl revision 7 (commit 1a2b3c4)`. `wvlet project revisions` lists revisions with commit, deployer, time, and which is active. If revision 7 breaks, `wvlet project rollback 6` makes 6 active again; deploying a fix makes 8.
- **Scope split.** This PR: revisions, deploy, list, rollback, and the authorization hook. PR 3: running flows from the active revision (the server starts and schedules deployed projects' flows, each run records project and revision, resume reruns the recorded revision, the flow graph per project). The server's existing `-w` flows stay as they are until then.
- **What is uploaded.** `wvlet.json` and every source file (`.wv`, and `.sql`, since modules resolve `.sql` files too: `SourceLocator`) under the root, skipping `spec/`, `target/`, and hidden folders (`.git`), with paths relative to the root. Data files are not uploaded; flows read data from catalogs or object stores.
- **Upload protocol.** Three calls so no request exceeds the 64 KiB cap: start (manifest, file list with sizes and SHA-256, commit, deployer, optional message) returns a deploy id; chunks of each file (base64, ≤ 32 KiB raw); finish verifies every file's size and hash, stores the revision, and activates it. An unfinished deploy expires after an hour and never becomes a revision.
- **Revisions.** Numbered 1, 2, 3 … per project, immutable once stored. Each records the commit, the deployer, the time, the message, the manifest, and the file list with hashes. Activation moves a per-project pointer; nothing is deleted, so rollback is the same call as activation.
- **Commit.** `--commit`, else `GITHUB_SHA` / `CI_COMMIT_SHA`, else `git rev-parse HEAD` in the root, else none. The server records it and never reads Git.
- **Deployer.** Until authenticators land, the server records the deployer the client reports (`--deployer`, else `GITHUB_ACTOR` / `USER`), labelled as reported. Once requests carry a principal, the server records the principal instead.
- **Authorization hook.** Every project call goes through one `ProjectAuthorizer.authorize(principal, project, action)` with actions `create` (first deploy of a name), `deploy`, `changeRunAs`, `activate` (rollback), and `read`. `changeRunAs` fires whenever the revision becoming active has a different `runAs` from the active one: on a deploy, on a rollback, and on a first deploy that sets `runAs`, so rollback can't switch identities on `deploy` alone. The server binds an allow-all authorizer; the permission-control core replaces it. A denial fails the call with `PERMISSION_DENIED` before anything is stored.
- **Storage (always-gate: new durable state).** Under `--projects-dir` (default `<work>/.wvlet/projects`: `target/` is disposable and, when `-w` has no `.wv` files, a cache folder in the home directory; hidden, so source scans skip it), one folder per project: `revisions/<n>/` holds the files and `revision.json`, and `active.json` names the active revision. Writes go through uni `FileSystem` and land by an atomic move, so a crash never leaves a half revision or a missing pointer. Concurrent deploys of one project are serialized. This is durable server state, not build output: `design/server.md` says so (back it up; don't clean it). When orgs arrive, the path gains an org segment (`<dir>/<org>/<name>`) and existing projects move under the default org.
- **Validation on the server.** `name` must be present and identifier-safe; file paths must be relative, without `..`, hidden folders, `spec/`, or `target/`; sizes are capped per file and per revision. The server does not compile the revision in this PR; CI runs `wvlet compile` or `wvlet build` before deploying, as the docs will say.
- **CLI.** `wvlet deploy` (shared command, so the npm and Native `wvlet` work in CI images without a JVM) and a `wvlet project` group with `list`, `revisions`, and `rollback <revision>`. The server comes from `--server <url>`, else the profile's wvlet-server connector (`-p`, host/port/`token` as `wvlet run -t wvlet` reads them, `${ENV}` interpolated). With `--server`, the token comes from `WVLET_SERVER_TOKEN`, the variable the server itself reads; never from a flag.
- **API.** A `ProjectApi` RPC service in `wvlet-api` beside `FlowApi`, so the web UI can list projects and revisions later.
- **Docs.** `website/docs/usage/cli-reference.md` (`deploy`, `project`, `--projects-dir`), a "Deploy" note in `syntax/flow.md`, `for-ai-agents.md`, the skill's `references/cli.md` (gated by `SkillSnippetTest` / `SkillFreshnessTest`), and a "Projects" section in `design/server.md` (storage, the upload protocol and its cap, the authorization hook).
- Tests cover deploy round trips over HTTP, hash and path rejections, expiring drafts, revision numbering, rollback, the `changeRunAs` hook firing on deploy, rollback, and create, a denying authorizer storing nothing, and file selection on the client.
- PR 3 is recorded on the work item: runs from the active revision, a scheduler for deployed projects in the server, the run's revision in its record.

## Alternatives and Why Not?

- **Raise the request cap for one big upload.** Widens the gated exposure for every route; chunks keep it.
- **The server pulls from Git.** The server would hold Git credentials; the goal chose push from CI.
- **Content-addressed storage (dedupe files across revisions).** Smaller disks, more code; projects are small, so copy per revision first.
- **Compile on deploy and reject failures.** Needs the server's catalogs and profile to type models; would reject projects whose tables don't exist yet. Can follow once runs come from revisions (PR 3).
- **Runs from revisions in this PR.** Doubles the diff and touches the flow executor; a separate PR reviews cleaner.

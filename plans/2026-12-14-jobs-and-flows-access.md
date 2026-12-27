# Jobs and flows under permission control

Phase 4 of the [access-control goal](../design/access-control.md): `run_job` on the org, project grants (`deploy`, `trigger`, `ownership`), one run-as identity per project, per-run checks, and run-history visibility.

## Background

- The core (#3135, #3146) checks catalogs, schemas, tables, and connections in the compiler; #3229 sets a `Principal` on every RPC request. Projects (#3131, #3142, #3153) deploy revisions and run their flows on the server, asking `ProjectAuthorizer` (allow-all) for `Create`, `Deploy`, `Activate`, `Read`, `ChangeRunAs`, and `Trigger`.
- `FileApi`, `FlowApi`, `ProjectApi`, and `TaskApi` are admin-only until projects carry grants. Runs run as the server's admin; `runAs` is recorded only.

## PR chain

1. **Grants on orgs and projects, and `run_job` (this PR).**
   - Privileges `run_job` (org), `trigger` and `deploy` (project; `deploy` implies `trigger`). Objects `org <name>` and `project <name>`. `grant run_job on org acme to group analysts`, `grant deploy on project finance_etl to user ci-finance`. A privilege granted on an object kind it doesn't apply to fails with `INVALID_ARGUMENT` (statements and the policy file).
   - An org admin owns their org (`run_job`, `create`, and granting on it).
   - Every query submitted to the server needs `run_job` on the caller's org under a policy; a principal without an org needs an admin. Browsing metadata through the UI's catalog calls is unaffected.
   - `ProjectAuthorizer` from the access policy, with the request's principal: `Create` needs `create` on the caller's org; `Deploy` and `Activate` need `deploy`; `Read` needs any grant on the project; `ChangeRunAs` needs `ownership` on the project, and a `runAs` other than the caller needs an admin or the org's admin (service accounts owned by a user come later). The first deploy grants `ownership` on the project to its deployer. Deploy chunks and finish must come from the principal that started the deploy. The deployer is the request's user, not the client-reported name, unless the caller is the static-token admin.
   - `ProjectApi` is open to every signed-in user; `FlowApi`, `FileApi`, and `TaskApi` stay admin-only.
2. **Runs as the project's run-as principal.** Compile and run each run (manual, scheduled, resumed) as `runAs` (or the owner) with the server's access control, so every stage, sensor, `save`/`append`, and hook connection is checked against its grants when it runs; the run needs that principal's `run_job`. A denial fails the run with `PERMISSION_DENIED` in the run store.
3. **Run history for non-admins.** Open `FlowApi` for project runs: `startRun`, `resumeRun`, `cancelRun` need `trigger` from the caller; `listRuns`, `getRun`, and `getFlowGraph` show only projects where the caller holds `ownership`, `deploy`, or `trigger`, or is the org's admin. Flows of the server's `-w` folder stay admin-only.

## Decisions

- `run_job` is granted on a named org (`on org acme`), not as bare `grant run_job to org`: grant statements always name their object, and an admin has no org of their own to default to.
- Project objects have no org segment yet, like the projects folder; names are unique per server until orgs partition the folder.
- Ownership of a new project goes to its first deployer as a grant in the policy, as Snowflake gives ownership to the creator, so `show grants on project p` shows who owns it.
- `run_job` is checked in the compiler (`AccessCheck`) per statement, so browsing (`show`, `describe`, `use`) works without it; local and embedded use run as the admin and are unchanged.

## Alternatives and Why Not?

- **`run_job` implied by `usage` on a catalog.** Separating compute from data grants is the point (BigQuery `jobUser`, Snowflake warehouse `USAGE`).
- **Project ownership recorded in `revision.json`.** A second place to change ownership; grants already have `show grants` and `revoke`.

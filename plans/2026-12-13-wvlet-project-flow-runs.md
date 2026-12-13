# Wvlet projects: run flows from the active revision (PR 3)

## Goals

- Make a deployed project useful on its own: the server starts and schedules its flows from the revision that is active, so `wvlet deploy` (or a rollback) is all it takes to change what runs.
- Make every run traceable to the code it ran: the run records its project and revision, and resuming a failed run reruns that same revision even after a newer deploy.
- Leave the call point where `trigger` grants will be checked, without checking anything yet.

## Background

- PR 2 (#3142) stores revisions under `<projects-dir>/<name>/revisions/<n>/` (immutable) with `active.json`; `wvlet project rollback` moves the pointer. `design/server.md` and the docs say runs don't come from revisions yet.
- Today `FlowApi` only reads and controls runs: `listRuns`, `getRun`, `cancelRun`, `resumeRun`, and `getFlowGraph`, all over the server's `-w` folder. There is no call to start a run; flows run through `wvlet flow run` locally or the `wvlet flow scheduler` CLI daemon. The server runs no scheduler.
- The run store (file, SQLite, or Postgres; `WVLET_FLOW_STORE`) keys concurrency slots (`claimRunSlot`) and cross-flow dependencies (`latestRunOf`) by flow name only. Two projects may both define `daily`.
- `FlowRunLauncher.loadFlows(sourceFolder, workEnv, ...)` already separates the folder it compiles from the `WorkEnv` that holds outputs and run state, so a revision folder can be compiled without writing into it.
- The goal's access design: every run runs as the project's `runAs` principal and needs `trigger` (or `deploy`) on the project; per-run checks come with the permission-control core, not here.

## Design

Lane: Standard — a new RPC call, a server-side scheduler, new columns in the stored run records, and new durable folders under `--projects-dir` (always-gate: stored format and storage paths). Merge authorization is inherited from the goal's PR chain ("merge when green").

- **User flow.** CI runs `wvlet deploy`; revision 7 becomes active. Flows of revision 7 with `schedule:` now fire on the server; a manual run is `wvlet project run daily` (or `"daily(segment = 'a')"`) from the project folder, which prints `Started finance_etl revision 7: daily run 01J…`. `FlowApi` run summaries carry each run's project and revision (showing them in the web UI's runs view is a follow-up). If revision 7 is bad, `wvlet project rollback 6`: the scheduler switches to revision 6's flows at once, and new runs record revision 6. Resuming a failed revision-7 run still reruns revision 7.
- **Starting runs.** A new `FlowApi.startRun(project, flow)` where `flow` is a name or a flow call (`daily(segment = 'a')`, parsed by the same parser as `wvlet flow run`). It compiles the active revision synchronously, so an unknown flow or a compile error fails the call; the run itself goes to the background with a run id chosen up front, which the call returns. Without `project`, it starts a flow of the server's own `-w` folder, as resume does today.
- **CLI.** `wvlet project run <flow> [--project name]` in the shared `wvlet project` group (JVM, npm, Native), same server options as `deploy` and `rollback`. It only starts the run; history is in the web UI. A `wvlet project runs` listing can follow.
- **Scheduling.** The server keeps one `FlowScheduler` per deployed project (flow names repeat across projects), ticked by one server thread that starts and stops with the server; not for its own `-w` folder, where the CLI daemon stays. At startup it compiles each project's active revision in the background and schedules the flows with `schedule:`; a deploy that activates, or a rollback, reloads that project's schedules after the store call returns, so compiling never holds up deploys (unchanged cron entries keep their next fire time, as `FlowScheduler.reload` does). A fire runs with its fire time as `run_time`, like the CLI daemon. A project whose active revision fails to compile is logged and left unscheduled, and `getFlowGraph` for the project shows the errors; the previous revision's schedules are dropped, since they are no longer active. Rejecting such deploys needs the server's catalogs at deploy time; PR 2 left that out, and CI compiles before deploying. No catch-up of fires missed while the server was down (the CLI daemon's `--catchup` stays off by default too).
- **Run identity.** `FlowRunRecord` gains optional `project` and `revision`. Concurrency slots and cross-flow dependencies count only runs of the same project (no project = the server's own folder and local CLI runs, as before), so two projects' `daily` flows don't block or satisfy each other.
- **Stored format (always-gate).** The file store's JSON gains two optional fields; the SQLite and Postgres stores add nullable `project` and `revision` columns at startup, like earlier column additions. Records written before this PR read back with no project and keep working. `keep_runs:` / `--retention` sweeps and `wvlet flow session clean` touch only runs without a project, so a shared Postgres store never loses project runs to a local daemon.
- **Resume and the graph.** `resumeRun` compiles the revision the run recorded, active or not; a run without a project compiles `-w` as today. `getFlowGraph` takes an optional project and shows its active revision's flows; without one, the `-w` folder as today. `listRuns` filters by project, and run summaries carry project and revision.
- **Where runs write (always-gate: storage paths).** Sources come from the revision folder, which is never written. The server's `target/` is disposable (and a cache folder when `-w` has no `.wv` files), so project runs keep durable state under `--projects-dir`: run records in `<projects-dir>/.runs/` (file or SQLite store; with Postgres, the one shared store), and in-process engine tables in `<projects-dir>/<name>/lstore/`, one L-Store per project as `wvlet build` keeps `target/lstore` locally, so two projects' models don't collide. Connectors with explicit storage keep it. `FlowApi` lists the server's own runs and project runs together.
- **Profile.** The server's profile with the manifest's `target` catalog/schema over its default engine's: the project declares where it writes, so `target` wins over the server's `--catalog`/`--schema`, which stay the default for interactive queries.
- **Data files.** Revisions hold only `.wv` and `.sql`, so a project's flows read tables from catalogs or object stores, not files relative to the project (as PR 2's docs say); the compile of a revision doesn't type the server's `-w` data files.
- **Authorization hook.** `startRun`, `resumeRun`, and `cancelRun` of a project's run, and scheduled fires, ask `ProjectAuthorizer` with a new `Trigger` action (allow-all today). Runs still run as the server's principal; `runAs` is recorded but not applied until identities exist.
- **Docs.** `syntax/model-pipelines.md#deploy` and `syntax/flow.md` (deployed flows run and schedule on the server, rollback switches them), `usage/cli-reference.md` (`project run`), `for-ai-agents.md`, the skill's `references/cli.md` and `models.md`, and the "Projects" section of `design/server.md`.
- Tests cover start/resume/graph per project and revision over HTTP, records of old stores reading back, project-scoped slots, dependencies, and sweeps in the stores, schedules reloading on rollback, and the CLI command.

## Known limits (left for follow-ups)

- Retention (`keep_runs:`) isn't swept for server-scheduled runs yet.
- The web UI doesn't show project and revision or start runs yet; the API carries them.
- No per-run permission checks, `runAs`, or `trigger` grants (permission-control core).

## Alternatives and Why Not?

- **One run store per project (under the project folder).** Avoids the new columns, but `listRuns` and the Postgres store would have to merge many stores; one store with a project column is simpler and keeps one history.
- **Qualify flow names (`finance_etl.daily`) in records.** No schema change, but cross-flow dependencies name flows unqualified, so the executor would have to rewrite them, and old tools would show odd names.
- **Run the CLI scheduler daemon against the projects folder.** Two processes to operate, and the daemon can't hear about a rollback; the server already owns the revisions.
- **Compile into the revision folder's own `target/`.** Revisions are immutable and would each start with empty state.

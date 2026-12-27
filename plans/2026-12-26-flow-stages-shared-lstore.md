# Run the stages of one flow in processes that share no disk

## Goals

- The query stages of one flow run execute in different processes, on hosts with different local folders, and pass their tables through one L-Store database on an object store.
- Each stage reads the tables of its upstream stages at the versions those stages committed.
- A flow that can't work this way fails before its first stage, with what to change.

## Background

- All stages of a run execute in the process that owns the run. Its stages on the in-process engine share one session, which runs them one at a time.
- With a queue that targets the cluster, tasks of a stage run on workers. That needs every host to see `--projects-dir` at one path, because a deployed project without storage of its own keeps its tables in a folder there.
- What already holds: any process can commit to a database on S3, GCS, or Azure; a read can name a version; and a cluster task is told a database's region and endpoint, never credentials.
- What is missing: a way to describe one stage to another process, the version a stage committed, and a check that the storage can be shared.
- `wvlet.json` has no storage setting. Storage is set by the profile's connector (`lstore`).

## Design

Lane: Standard, pre-approved by the goal's authorization. Posted as an FYI.

- **A stage task is self-contained.** It holds the text of the project's `.wv` files, `wvlet.json`, and the profile's schema files by relative path, the values given to project variables, the flow, its bound arguments and run time, the run id, the stage, and the version of each upstream table. The other process compiles the text again, so no plan or path of one host reaches another.
- **The connector is described by an allow list**: its name, catalog, schema, the database's URI, how to reach S3 (region, endpoint, path style, anonymous), and the settings that change reads or expiry. Any other property keeps the stage with the owner. Credentials aren't on the list; each process signs requests with its own.
- **The run's owner keeps everything else**: scheduling, retries, timeouts, sensors, activations, and the run record. Only the query that makes a stage's table moves.
- **A stage that can't move runs in the owner**, which reads and writes the same database, and the run's log says why. These are activity and `sh` stages, stages on or reading another connector, and stages whose expanded query (models included) reads a local file, an in-memory table, or a script function.
- **`save to` and `append to` stages stay in the owner in this PR.** An attempt that is lost after its commit would write twice. They move with request ids, the next item, which also pins the tables they save for the stages that depend on them.
- **Storage that can't be shared fails the run before its first stage**, with an error that says to set `lstore`.
- **The result is a version and a row count**, not rows. For a stage that ran in the owner, the version is that of the last write of its table. Readers in either place are pinned to it.
- **A resumed run** looks up the version of each reused table once, when it resumes, so that all readers share it. A change made between the two executions is seen: closing that gap needs a version in the run record, which is a stored format and is on the goal page for the user to decide.
- **No looser than the owner.** Under an access policy, or with restricted remote access, every stage stays in the owner until the pool work decides how a querier is held to the check. The other process runs no script functions.
- **Nothing a user sees changes in this PR.** The executor takes a stage launcher that nothing in the server sets yet. Pools set it in a later PR.
- Tests run one flow with 4 stage processes at once on an S3 API, each with its own work folder, and change an upstream table while its reader waits.

## Alternatives and Why Not?

- **Send the compiled plan.** Logical plans have no stored form, and one would be a new format to keep compatible between versions.
- **Put the project's files in the L-Store database.** It adds a write to every run and needs cleanup; the text of a project is small enough to send.
- **Let each process run `wvlet flow run` on part of a flow.** Several processes would own one run record, which the ownership rules forbid.
- **Read upstream tables at their latest version.** A late attempt of an upstream stage could change the rows between two readers.

# Keep the server's state on an object store

## Goals

- A server whose host is replaced by one with an empty disk goes on with the same projects, schedules, grants, API tokens, jobs, and audit history.
- `grant` and `revoke` work where the settings folder is read-only, as with a Kubernetes secret or an ECS task.
- Two servers never both change the state. The one that started last has it, as with `jobLog`.

## Background

- `jobLog` already keeps jobs in a commit log on an object store. Opening it commits a claim, and an append of an earlier writer fails (`ObjectLog.lean`). There is no lease and no clock.
- Everything else is on the server's disk: the policy in `server/access.json`, tokens in `jobsDir`, projects and their runs in `projectsDir`, and the audit log in `target/logs`.
- `access.json` is the operator's file. Many installations make it from a template, so writing to it at run time is both impossible (read-only) and surprising (the next rollout undoes a `grant`).
- `LogFlowRunStore` already keeps flow runs on an object store, with an owner per run.

## Design

Lane: Standard (security boundary, new stored format), pre-approved on the goal page.

- **For the operator.** `"stateStore": "s3://acme-wvlet-state/prod"` in `server.jsonc`. The server says at the start what it found there. To move to another host, start a server with the same settings folder.
- **Moving an existing server.** Nothing is copied: projects are deployed again and tokens made again. The server warns when it finds local state that it doesn't read. Removing the setting brings the local state back as it was, so tokens that were valid then work again until `api-tokens.json` is deleted. The docs say both.
- **One log for what must be consistent.** `<stateStore>/state/v1/` is an `ObjectCommitLog` with the content `wvlet-server-state/1`: grants, tokens and the users seen at sign-in, project revisions, and which revision is active. Runs of projects are in `<stateStore>/flow-runs/`, in the format of `LogFlowRunStore`. Jobs keep their own log and format, in `<stateStore>/jobs/`, so `jobLog` can't be set beside it.
- **Grants are added to `access.json`, not a copy of it.** The file stays the operator's: admins, groups, and the grants in it hold as long as they are there. What `grant` adds goes to the bucket, and `revoke` takes it away. Revoking a grant of the file fails, also when the bucket has it too, and says where it is. Since a policy has no deny rules, losing the bucket's grants can only take access away. That is why a revoked grant of the file isn't recorded as a removal.
- **A missing or damaged state stops the start.** A log that can't be read, one of another format, and a folder with any files but no state log are errors. An empty folder is a new server. Losing only the newest objects of the log can't be seen, so the docs recommend bucket versioning.
- **A server that was taken over stops answering.** Fencing writes isn't enough: it would go on accepting a token that the new server revoked. It looks for a newer claim every 5 seconds, and before a request when the last look is older than that. Then every request, `/ready` included, answers 503. `/health` stays 200 and the process stays, since a supervisor would start it again and take the state back. Its schedules start nothing, as the job log refuses them. Queries and runs that it had started go on, and nobody can resume such a run elsewhere while its lease is alive.
- **When the bucket can't be reached** for a minute, requests answer 503 until it can.
- **A server that still owns the state but can't go on exits,** so that its supervisor starts it again: when it doesn't know whether a change was stored, or when two servers started at once and the other one has the job log. The next start claims both logs.
- **Claims come last.** All settings are checked before the claim, so that a server with a mistake in its settings doesn't stop a good one.
- **Project sources** are one archive per revision, stored before the revision is recorded. The local folder becomes a cache whose files are checked against the hashes in the log.
- **Audit events** (an exception to "collect records as L-Store tables", since the folder is closed to queries) are written in small batches as JSON lines, `audit/<day>/<time>-<id>.jsonl`. Grants, revokes, and token events are written before the statement returns. The newest 10,000 are read at the start. Old days are deleted by a lifecycle rule of the bucket.
- **Private.** Queries can't read the folder. The server doesn't start if `allowRemote`, a location, or `clusterExchange` overlaps it, or with `duckdbExternalAccess`.
- **Not kept yet, and said in the docs:** what users and orgs read (`wvlet usage`), today and before, so daily limits start again at zero. It waits for a decision on keeping usage in the job store.
- **In a second PR:** tables that projects keep without a storage setting, items of activities, output of commands, and the list of shared databases (#4167).
- Tests start real server processes on a fake S3 service. One is killed and replaced on an empty disk, and one is paused while another takes over.

## Alternatives and Why Not?

- **Copy the files to the bucket from time to time:** loses the last changes, such as a revocation, and two servers would overwrite each other.
- **Put everything in the job log:** changes its stored format, and keeps grants at the mercy of job retention.
- **Copy `access.json` to the bucket once and use the copy:** an operator who removes a grant from the file would see no effect.
- **A lease in the bucket:** needs clocks that agree, and a restart would wait for it to expire.
- **Audit events as an L-Store table:** nothing reads it with queries yet, since the folder is private. The files can be loaded later.

---
sidebar_label: Wvlet Server
description: "Run Wvlet queries on a central server that holds the data and credentials: start one, connect the CLI and SDKs, and look up its settings, queues, access control, and APIs."
---

# Remote Wvlet Server

The `wvlet` CLI can run queries on a central wvlet server instead of a local engine. The server holds the profiles, catalogs, and database credentials; thin clients — including the native `wvlet` binary and the Node.js CLI (`npx @wvlet/cli`) — send the original Wvlet query text and receive structured results, with no local database engine or credentials required.

## Starting a server

```bash
# Start a wvlet server on the default port 9090
wvlet server --port 9090 --profile your-profile
```

The server compiles and executes queries with its own profile (`~/.wvlet/profiles.json` on the server host), so clients never need direct access to the underlying database. It accepts connections only from its own host until you add users and HTTPS: [Set Up a Server](server-setup.md) goes through that step by step.

## Server settings

A server that is more than your own keeps its settings in files, in the folder `~/.wvlet/server/` of the user who runs it:

```jsonc title='~/.wvlet/server/server.jsonc'
{
  "port": 9090,
  "allowedHosts": ["wvlet.example.com"],
  "maxRunningQueries": 8,
  "maxQueryMemory": "2GB",
  "allowRemote": ["s3://my-bucket/sales/"],
  "jobRetention": "30d"
}
```

Then `wvlet server` needs no options, and it logs the folder it read. The [reference](cli-reference.md#server-files) lists all settings.

The other files are beside it: `api-keys.json` for [users](#users-and-sign-in), `access.json` for [access control](#access-control), `queues.jsonc` for [queues](#queues), `machines.jsonc` for [commands on machines](#commands-on-machines), `locations.jsonc` for [storage locations](#storage-locations), `databases.json` for [shared databases](#shared-databases), and `workers.jsonc` for [cluster workers on AWS](../engines/wvlet-engine-cluster-deploy.md#aws-ecs). The names are fixed, so nothing has to say where they are. *Not released yet: newer than 2026.12.3 (`locations.jsonc` and `databases.json`).*

- The server reads the files when it starts, and doesn't start if one has a mistake or can't be read. Only changes of `access.json`, and new entries and roles of `databases.json`, apply without a restart.
- An option on the command line replaces its setting for that start.
- `server.jsonc` holds no secrets. Give the server its token in `WVLET_SERVER_TOKEN`, and its cluster token in `WVLET_CLUSTER_TOKEN` or `WVLET_CLUSTER_TOKEN_FILE`.
- Folders in it, such as `jobsDir`, are absolute paths.
- Files of these names in the work folder or in a project have no effect, so a project that you cloned can't change the server. The same holds for the [server's state](#server-state).

Let only the server's user read the folder. That user must also be able to write `access.json`, since `grant` and `revoke` change it, unless the server [keeps its state in a bucket](#state-store):

```bash
chmod 700 ~/.wvlet/server && chmod 600 ~/.wvlet/server/*
```

### Without users

When the folder exists, the server starts only if it can tell who sends a request: with `api-keys.json`, `oidcIssuer`, or `WVLET_SERVER_TOKEN`. So a server whose keys were lost or not copied stops, instead of making everyone its admin. For a server of your own, on your own machine, say that this is what you want:

```jsonc title='~/.wvlet/server/server.jsonc'
{
  "authentication": "none",
  "maxQueryMemory": "2GB"
}
```

Such a server listens only on its own host. Without the folder, `wvlet server` starts like this by itself. If the whole folder may get lost, for example with a disk that isn't mounted, let the service check it first, such as with `AssertPathIsDirectory=` of systemd, or set `WVLET_HOME`: the server doesn't start when the folder it names is missing.

### Several servers on one machine

Servers of one user share the files. Give each its own base folder with [`WVLET_HOME`](cli-reference.md#environment-variables), and its own port and work folder:

```bash
WVLET_HOME=/srv/wvlet-staging/config wvlet server -w /srv/wvlet-staging/work
```

This server reads `/srv/wvlet-staging/config/server/`, and its profiles from `/srv/wvlet-staging/config/profiles.json`.

### Where the server keeps its state {#server-state}

*Not released yet: newer than 2026.12.3.*

[Deployed projects](../syntax/model-pipelines.md#deploy), with their runs and tables, and the [job history](#job-history) are in `~/.wvlet/server-state/` (or `server-state/` in `WVLET_HOME`), in a folder for each work folder: `<name>-<hash of its path>/projects` and `<name>-<hash of its path>/jobs`. The server logs the two folders when it starts.

- A start runs only what is there: the schedules of the deployed projects, and the flow runs, tasks, and activities that were waiting. The server reads no projects or jobs from the work folder.
- A server started with another work folder has other projects and jobs. To keep them when you move the work folder, or to have them on a disk that you back up, choose the places yourself:

  ```jsonc title='~/.wvlet/server/server.jsonc'
  { "projectsDir": "/srv/wvlet/projects", "jobsDir": "/srv/wvlet/jobs" }
  ```

- Servers of earlier versions kept both in `.wvlet/projects` and `.wvlet/jobs` of the work folder. The server leaves such folders alone and logs that it doesn't read them. If your own server wrote them, name them in these settings. Or stop the server, and replace the two new folders with them.
- Runs of the work folder's own flows are still recorded in its `target/flow-runs`, which `wvlet flow` shares. A start of the server doesn't act on these records.

### Keep the state in a bucket {#state-store}

*Not released yet: newer than 2026.12.3.*

By default, the state is lost with the server's disk. To let a server on another host go on with it, give the server a private folder on S3, Google Cloud Storage, or Azure Blob Storage:

```jsonc title='~/.wvlet/server/server.jsonc'
{ "stateStore": "s3://my-private-bucket/wvlet-state" }
```

To replace the host, stop the server, and start one with the same [settings folder](#server-settings) and `WVLET_SERVER_TOKEN` on the new host. Its disk can be empty.

| Kept in the bucket | Not kept |
| --- | --- |
| Privileges that users gave with `grant`, and names of [shared databases](#shared-databases) that they created | Files of the settings folder, such as `access.json` and `databases.json`: copy them yourself |
| [API tokens](#api-tokens), and which are revoked | Tables that projects save on the Wvlet engine, unless [the profile keeps them in a bucket](#project-tables-in-a-bucket) |
| [Deployed projects](../syntax/model-pipelines.md#deploy) with all revisions, their schedules, and their flow runs | The query event log |
| The [job history](#job-history), with the [usage](#usage-and-limits) that daily limits count, and flow runs that were waiting | |
| The [audit log](#audit-log), work items of [activities](../syntax/flow.md), and logs and outputs of [commands on machines](#commands-on-machines) | |

- **Make the bucket private.** The folder holds statements of all users. Queries can't read it, and the server doesn't start when `allowRemote`, a [storage location](#storage-locations), or `clusterExchange` overlaps it, or with `duckdbExternalAccess`.
- The server uses its default credentials for the bucket, and needs to read, list, create, and delete objects in the folder. Turn on versioning of the bucket, to be able to undo a deletion. Don't expire objects with a lifecycle rule, except under `audit/`: a missing one can make the state unreadable.
- **Run one server per folder.** One that starts takes the state over. Within 5 seconds, the one before answers requests, and `/ready`, with the status 503, but it doesn't stop queries and flow runs that it had started. Stop it first. `/health` still answers 200 there, so that nothing restarts it, which would take the state back. Let a load balancer check `/ready`.
- When the server can't reach the bucket for a minute, it answers 503 until it can. When it can't tell whether a change arrived, it exits, so run it under a supervisor that starts it again.
- The server doesn't start when a part of the state is missing or can't be read. An empty folder is a new server.
- With an [access policy](#access-control), `access.json` is only read, and can be read-only. `grant` and `revoke` change what is in the bucket. A privilege that `access.json` gives can't be revoked with a statement: remove it from the file.
- The job history is in the folder too, so `jobLog` can't be set beside `stateStore`.
- Nothing is copied from a server that kept its state on disk: deploy the projects and create the tokens again. The server logs what it doesn't read. If you remove `stateStore` again, the old state on the disk counts, with tokens that you may have replaced since. Delete `api-tokens.json` in `jobsDir` first if they must not work.

#### Tables of projects {#project-tables-in-a-bucket}

By default, tables that a project saves on the Wvlet engine are on the server's disk, also with `stateStore`. To keep them in a bucket, name a folder for them in the connector of the server's profile:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "server",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "catalog": "wvlet", "schema": "main",
          "properties": { "lstore": "s3://my-bucket/tables/main" } }
      ]
    }
  ]
}
```

Allow the server to read it with a [storage location](#storage-locations), and grant that location to nobody. Users then need a privilege on a table to read it, and can't read its files:

```jsonc title='~/.wvlet/server/locations.jsonc'
{ "locations": { "tables": { "path": "s3://my-bucket/tables/" } } }
```

A project's runs act as the user who deployed it or its `runAs`, without the admin role. With an access policy, let that user save tables. Runs call the catalog `memory`, while queries call it `wvlet`:

```wvlet
grant usage on catalog memory to user 'etl@example.com'
grant usage on schema memory.main to user 'etl@example.com'
grant create on schema memory.main to user 'etl@example.com'
```

All projects of the server share these tables, so give tables of two projects different names or schemas. The folder must be outside of the one of `stateStore`.

## Running queries remotely

Use `-t wvlet` with the server's host. The CLI connects with HTTPS on port 443, or with HTTP on port 9090 to a server on the same machine; `--port` changes the port. Without a host, `-t wvlet` runs the [in-process wvlet engine](../engines/wvlet-engine.md) instead:

```bash
# Run a query on a remote wvlet server
wvlet run -t wvlet --host wvlet.example.com "from lineitem select count(*)"

# Run a query file
wvlet run -t wvlet --host wvlet.example.com -f daily_report.wv

# Run a query on a server on this machine
wvlet run -t wvlet --host localhost "from orders limit 10"
```

To reach a server that has no HTTPS, pass `--no-https`, or set `"useHttps": false` in the profile. Your token and the results then cross the network in clear text, so do this only on a network you trust.

Each CLI invocation holds one server-side session, so multi-statement scripts keep their state — `use` statements and temporary tables work across statements within a run.

The CLI reads results over the [native query protocol](#native-query-protocol). `--format csv` writes every row of the result, and the default box shows the first 10,000 rows.

A profile entry can hold the connection settings so you only pass `-p`:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "remote",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "default": true,
          "host": "wvlet.example.com",
          "properties": {
            // Optional: run under this profile name defined on the SERVER
            "remoteProfile": "production"
          }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile remote "from lineitem select count(*)"
```

### Connector properties

A connector of the type `wvlet` with a `host` takes these `properties`:

| Property | Meaning |
| --- | --- |
| `token` | The bearer token (default: that of [`wvlet login`](./cli-reference.md#wvlet-login)) |
| `remoteProfile` | The profile of the server that queries run on (default: the server's own choice) |

## Query queue and logs

The server runs a bounded number of queries at once and queues the rest; a client's statements run one at a time, in order.

These are settings of [`server.jsonc`](#server-settings). Those that are an [option](cli-reference.md#wvlet-server) too can also be set for one start, as in `wvlet server --max-running-queries 4`.

- `maxRunningQueries` sets how many queries run at once (default: half the CPUs). Others wait as `QUEUED`.
- `maxQueuedQueries` sets how many queries can wait (default: 1000). Past it, a submission fails with `RESOURCE_EXHAUSTED`; retry after running queries finish.
- `maxQueryMemory` (e.g. `2GB`) fails a query on the in-process wvlet engine with `RESOURCE_EXHAUSTED` once its join, aggregation, sort, window, and CTE tables and buffered results exceed it (default: `memoryPoolSize`, 70% of the JVM heap unless set). To let one query use more, give the server more heap or raise the limit.
- `memoryPoolSize` (e.g. `8GB`) is how much memory the in-process engine's queries may hold together (default: 70% of the JVM heap). While they hold more, queued queries wait for running ones to finish instead of starting. Sizes take `KB`, `MB`, `GB`, or `TB` (powers of 1024); memory is estimated from the engine's vectors, so leave headroom below the heap. Other engines (DuckDB, Trino) are not counted.
- `lowMemoryKillerDelay` (e.g. `10s`, default `5s`) protects the server when running queries keep growing past the pool: once they stay over `memoryPoolSize` that long with more than one running, the query holding the most memory fails with `RESOURCE_EXHAUSTED` ("Query was killed to free memory"), so the others can finish. Its client sees the error and can retry later. `off` never kills; a query running alone is never killed: it fails at `maxQueryMemory`.
- `maxQueryRunTime` (e.g. `12h`, default `2d`) stops a query that runs longer, on any engine, and fails it with `OPERATION_TIMED_OUT`. Waiting in the queue doesn't count. For a [long query that goes on after a restart](../engines/wvlet-engine-cluster.md#keep-long-queries-going-when-a-worker-is-lost), the time before the restart and the restart itself count. `off` sets no limit. It also stops a flow that a query runs with `run flow`. In scheduled flows and those started on the Flows page, it limits each statement of a stage, such as its query or one check of a `wait until`, and the stage then fails and retries as set. Such a flow may wait for data for longer: set [`timeout:`](../syntax/flow.md#stage-configuration-keys) to limit a stage or the whole flow.
- `maxQueryInput` and `maxOrgInputPerDay` limit what queries read. See [Usage and limits](#usage-and-limits). *Not released yet: newer than 2026.12.3.*
- Each query gets an id like `20261127_155437_00042_x7k2p`: the UTC creation time, a per-server sequence number, and a server instance id, so ids sort by time and neighboring queries differ in the sequence.
- Finished queries stay readable by id for an hour (at most 1000 are kept).
- Query events (`CREATED`, `STARTED`, `COMPLETED`, with status, times, row counts, errors, and the stages that ran on a cluster) are appended as JSON lines to `query-events-yyyy-MM-dd.jsonl` in the `logs` folder next to the server log; the server prints the folder at startup.

```jsonc title='~/.wvlet/server/server.jsonc'
{ "maxRunningQueries": 4, "maxQueuedQueries": 100, "maxQueryMemory": "2GB" }
```

## Queues

By default all queries wait in one queue, so a batch of slow queries can keep others waiting. A queues file splits the server's slots: each queue has its own limits, and rules choose the queue of each query. Comments and trailing commas are allowed.

```jsonc title='~/.wvlet/server/queues.jsonc'
{
  "queues": {
    // Up to 6 dashboard queries at once, with three times the share of batch
    "dashboards": {"maxRunning": 6, "weight": 3},
    "batch": {
      "maxRunning": 4,
      "maxQueued": 500,
      "queues": {
        // One queue per org, created on demand: no org takes all of batch
        "${org}": {"maxRunning": 2}
      }
    }
  },
  "selectors": [
    {"clientTag": "nightly", "queue": "batch/${org}"},
    {"group": ["analysts", "sales"], "queue": "dashboards"}
  ]
}
```

A queue has these settings, all optional:

| Setting | Meaning |
| --- | --- |
| `maxRunning` | Queries running at once in the queue and the queues inside it, 0 to hold them all (default: no limit of its own) |
| `maxQueued` | Queries waiting in the queue and the queues inside it; submissions past it fail with `RESOURCE_EXHAUSTED` (default: no limit of its own) |
| `weight` | Share of free slots against the queues beside it (default: 1). It takes effect when at least two slots are shared |
| `priority` | Queues with a higher priority go first, even if the others never get a turn (default: 0). Prefer `weight` unless that is what you want |
| `target` | On a server with a [cluster](../engines/wvlet-engine-cluster.md), where the queue's jobs run: `cluster`, `local` (the server), or `auto` (default: that of the queue above, else `auto`). See [Send a queue to the cluster](../engines/wvlet-engine-cluster.md#send-a-queue-to-the-cluster). Or the name of a pool, which [runs the stages of flows](#run-the-stages-of-flows-on-a-pool) |
| `serverFallback` | With a pool as the `target`: `true` runs the stages that can't run on the pool on the server. By default, they fail |
| `queues` | Queues inside this one. Name one `${user}` or `${org}` to create a queue per user or org. A queue beside it, such as `"acme": {"maxRunning": 5}`, sets the limits of that one user or org, with the org's name in lowercase (default: none) |

- `maxRunningQueries` and `maxQueuedQueries` still limit all queues together. A queue's unused share goes to the others.
- The first selector whose conditions all match decides the queue. Conditions are `user`, `group`, `org`, `project` (the deployed project of a flow run), `kind` (`query`, `statement`, or `flow_run`; [tasks on machines](#commands-on-machines) don't use queues), `clientTag`, and `source`, each a value or a list of values. A query that no selector matches goes to `default`, which you can also configure.
- A selector names a queue without queues inside it, such as `batch/${org}`.
- Clients send `clientTag` and `source` with a query to describe it, so use them to sort work, not to protect a queue: anyone can send any value. `wvlet run` sends `--client-tag` and the source `wvlet-cli`, the JDBC driver the source `wvlet-jdbc`, and the web UI's editors `wvlet-ui`. `user`, `group`, and `org` come from the [signed-in user](#users-and-sign-in).
- With a queues file, [flow runs](../syntax/flow.md) that the server starts wait in the queues too, and each takes a slot while it runs. A run over its flow's `concurrency:` limit waits for its turn instead of being skipped, and a scheduled run is skipped when its queue is full. The queue's `maxRunning` also bounds how many stages of its runs query at once; waiting for a turn doesn't count toward a stage's `timeout:`. Give flows a queue of their own, such as `{"kind": "flow_run", "queue": "flows"}`, so that long runs don't take the slots of queries. Without a queues file, flow runs start at once and don't count against `maxRunningQueries`.
- A client may also ask for a `queue` by name (`wvlet run -t wvlet -q batch`). It gets it only if one of the selectors would send that query there; otherwise the query fails with `PERMISSION_DENIED`.
- The server reads the file when it starts, and doesn't start if the file has a mistake, such as an unknown setting.

These are the conditions and the result of a selector:

| Setting | Meaning |
| --- | --- |
| `queue` | The queue that the query goes to. Required |
| `user`, `group`, `org` | Of the [signed-in user](#users-and-sign-in) (default: any) |
| `project` | The deployed project of a flow run (default: any) |
| `kind` | `query` (the web UI), `statement` (`wvlet run`, JDBC, and the HTTP API), or `flow_run` (default: any) |
| `clientTag`, `source` | What the client says about the query (default: any) |

The file can also tell what the engines behind the queues can take:

```json
{
  "engines": {
    // At most 8 queries and flow stages at once on the profile's connector named trino
    "trino": {"maxRunning": 8}
  },
  // Start no more jobs in the server's process from this load average per CPU
  "maxCpuLoad": 1.5
}
```

The file as a whole has these settings:

| Setting | Meaning |
| --- | --- |
| `queues` | The queues by name (default: only `default`) |
| `selectors` | The rules that choose a queue, in order (default: every query goes to `default`) |
| `engines` | For a connector name, `maxRunning`: how many queries and flow stages use it at once (default: no limit) |
| `maxCpuLoad` | The load average per CPU from which the server starts no more jobs in its own process (default: no limit) |

- `engines` limits remote engines by connector name, over all queues. Connectors of the same name in several profiles share the limit. A query counts for the default connector of its profile, a flow stage for the connector it names with `in`, else the default one.
- Queries of remote engines (such as Trino, Snowflake, or another Wvlet server) wait for neither the memory nor the CPUs of this server. Those of the Wvlet engine and DuckDB, which run in its process, wait for both.
- `maxCpuLoad` compares the machine's one-minute load average, divided by its CPUs. In a container the load average may be that of the whole host. Without the setting, CPU load holds no job back. One job runs even above it. It doesn't hold back the Wvlet engine queries of a queue whose `target` is `cluster`.

[`wvlet queue list`](./cli-reference.md#wvlet-queue) and `QueueApi.listQueues` show the queues with their limits and how many queries run and wait in each. A server admin sees every queue, others the ones their queries can go to. The `queue` of a query is in the query list, the query events, and the job history.

### Changing limits at run time

A server admin can change the settings of a queue while the server runs:

```bash
wvlet queue set batch --max-running 8 --server https://wvlet.example.com
wvlet queue set / --max-running 16 --server https://wvlet.example.com   # the whole server
wvlet queue reset batch --server https://wvlet.example.com
```

- Running jobs go on, even over a lowered limit. `--max-running 0` holds the waiting jobs of a queue; its running flows go on, one stage at a time.
- A change of `batch/${org}` applies to the queue of every org, one of `batch/acme` to that org only.
- Changes are kept over restarts, until you edit the queue's settings in the queues file (for the whole server, `maxRunningQueries` or `maxQueuedQueries`). Then the edited settings win.

`wvlet job list`, `wvlet job show`, and `wvlet queue list` tell why a job waits, such as `the cluster has no live worker` or `queue 'batch' is at 4/4 running` or that the engine's memory is full.

## Job history

Every query, native-protocol statement, and flow run the server runs is a job, recorded in a job store in the folder `jobsDir` (default: in the [server's state](#server-state)). Unlike the query list, which keeps finished queries for an hour, the job history survives restarts.

- A job has the query's id, a kind (`query`, `statement`, `flow_run`, or [`task`](#commands-on-machines)), an owner, a [queue](#queues), and a state: `QUEUED`, `RUNNING`, then `FINISHED`, `FAILED`, or `CANCELED`. The first job of a flow run has the run's id, and resuming a run is a new job.
- When the server restarts, the queries and statements it was running or had queued are marked `FAILED` with `SERVER_RESTARTED`. They are not run again: clients submit them again. Only [long queries on a cluster](../engines/wvlet-engine-cluster.md#restart-the-server) can go on. Flow runs that were waiting keep waiting and run after the restart. One that was running is marked `LOST`; resume it to go on from the stages that succeeded. Tasks on machines are not affected.
- [`wvlet job`](./cli-reference.md#wvlet-job) lists, shows, cancels, and retries jobs from the command line.
- `JobApi.getJob` and `JobApi.listJobs` read the history, and `JobApi.getJobStages` what a finished job ran on the [cluster](../engines/wvlet-engine-cluster.md) (stages, retries, and task times), with the same visibility as the query list: your own jobs, your org's as an org admin, and all as a server admin.
- The query list, the history, and the logs show a statement such as `create secret` or `alter user ... set password = '...'` with `***` in place of the secret. So do the errors of a flow run's stages. Retrying such a job is refused, as its full text isn't kept: submit it again. The server finds secrets by the names before them, such as `password`, `token`, or `secret_key`, so it can miss one with another name. *Not released yet: newer than 2026.12.3 (in 2026.12.3, the secret is shown).*
- An argument of a flow run whose name marks a secret, such as `daily(token = '...')`, is shown as `token = ***` too, but the server's storage keeps its value, so that the run can wait, start after a restart, and be resumed. It is in the run records and in the files of `jobsDir`, though not in the tables of `wvlet_server` below. It is safer to pass no secret: a stage that reads or writes another system can use a [connector](./connectors.md) whose credentials are `${ENV_VAR}` in the server's profile, and an [`sh"..."` stage](../syntax/flow.md#shell-commands-with-sh) can read a file on its machine. *Not released yet: newer than 2026.12.3 (in 2026.12.3, the secret is shown).*
- Finished jobs are deleted after `jobRetention` (default: `90d`). The history database frees their space about 7 days later.
- A program that writes every few seconds can fill the history. Give it a user of its own, and list it in `unrecordedUsers`: its queries and statements are then recorded only when they fail or are canceled, in the history and in the query event log, and only once they end. The query list shows them while they wait and run, and can cancel them; `wvlet job` can't. The access audit log still has them.
- The history is also an L-Store database at `<jobs-dir>/wvlet_server`, with tables `jobs` (one row per job), `job_events` (one row per state change), `job_stages` (one row per cluster stage of a finished job), `job_tasks` (what each task asked for, its machine, and its exit code), `job_labels` (the [names and labels](#names-and-labels) of tasks), `query_runs` (the engine, time, CPU time, memory, and bytes of the latest runs of each repeated query, without its text), and `query_usage` (the [usage](#usage-and-limits) of every query, with its user and org), updated every few seconds. A server admin can query it: `import database '<jobs-dir>/wvlet_server' as wvlet_server`, then `from wvlet_server.jobs where state = 'FAILED'`. It holds every user's jobs, so don't grant it to others unless they may see them all. *Not released yet: newer than 2026.12.3 (`query_runs` and `query_usage`).*
- Back up `jobsDir` with the server's other state. If its files are damaged, or written by a release with another store format, the server moves the store to `<jobs-dir>/unreadable-<time>/` and starts an empty one. On any other error, such as a failing disk or a missing permission, the server doesn't start, and names the folder and the cause. The history stays in place, so start the server again once the cause is fixed.

A newer release upgrades the store when it opens it. An older release can't read it afterwards, so keep a copy of `jobsDir` if you may go back.

### Job log on an object store

By default the job history is lost with the server's disk. To keep it on S3, Google Cloud Storage, or Azure Blob Storage, give the server a folder there:

```jsonc title='~/.wvlet/server/server.jsonc'
{ "jobLog": "s3://my-private-bucket/wvlet-jobs" }
```

A server started on another host with the same `jobLog` has the whole job history, and flow runs that were waiting run there.

- The server uses its default credentials for the object store, and needs to read, list, create, and delete objects in the folder.
- The server writes a checkpoint every 1,000 changes, and deletes changes older than 3 days that its two latest checkpoints cover. Without the permission to delete, it still records jobs, but the folder keeps growing. Don't expire objects of the folder with a lifecycle rule: a missing object can make the log unreadable.
- Make the bucket private. The log holds the statements of all users. Queries can't read it, and the server doesn't start when an `allowRemote` prefix overlaps it or with `duckdbExternalAccess`.
- Run one server per log. A server that starts takes the log over: the one before records no more jobs and starts no more waiting flow runs, but doesn't stop the queries it is running. Stop it first. It is not a queue that several servers share.
- The server starts with an empty job history. Jobs already in `jobsDir` stay there and are not copied.
- Each recorded change is a write request to the object store. A flow run, or a change of a queue's limits, waits for that write.
- The log only grows: `jobRetention` removes jobs from the history, not from the objects. A job takes up to three objects, about 4 KB together. The server reads the whole log when it starts, one request per object, and keeps the history in memory.
- The server doesn't start when it can't reach the object store, or when a release with another job format wrote the log. If a write fails and the server can't tell whether it arrived, it stops recording jobs until you restart it.
- `<jobs-dir>/object-log-v1/<log id>/wvlet_server` is the [history database](#job-history) in this case. The server makes it again from the log when it is missing.

To keep the rest of the server's state there too, use [`stateStore`](#state-store) instead. *Not released yet: newer than 2026.12.3.*

## Commands on machines

The server can also queue shell commands, such as test runs and benchmarks, for machines you name. A command says how many CPUs and how much memory it needs, waits until a machine has them, and is a [job](#job-history) of the kind `task`. This is off by default.

List the machines and what their tasks may use together:

```jsonc title='~/.wvlet/server/machines.jsonc'
{
  "machines": {
    "bench-1": { "cpus": 20, "memory": "110GB" },
    "bench-2": { "cpus": 20, "memory": "110GB" }
  },
  "logs": { "perTask": "64MB", "total": "10GB" },
  "leaseSeconds": 60
}
```

`logs` limits the output that the server keeps, and `leaseSeconds` is how long a runner may be silent before its tasks are given up. Both are optional, and the values above are the defaults.

Then let users run commands, and one account per machine take its tasks:

```wvlet
grant run_task on machine `bench-1` to group developers
grant serve on machine `bench-1` to user 'bench-1-runner'
```

Start [`scripts/runner/runner.py`](https://github.com/wvlet/wvlet/blob/main/scripts/runner/runner.py) on each machine. It is one file and needs only Python 3.9 on Linux or macOS:

```bash
export WVLET_SERVER_TOKEN=...   # of the account that has `serve`
python3 runner.py --server https://wvlet.example.com --machine bench-1
```

Now anyone with `run_task` can submit commands. [Settings of the machines file](#machines-file) lists every setting.

```bash
wvlet job submit --server https://wvlet.example.com --cpus 8 --memory 16GB --follow 'make test'
wvlet job machines --server https://wvlet.example.com
```

See [`wvlet job`](./cli-reference.md#wvlet-job) for all options. To run several commands in order, one per row of a query, or on a schedule, write them as [stages of a flow](../syntax/flow.md#shell-commands-with-sh).

- Commands run on the machine as the user who started its runner, so grant `run_task` only to people who may act as that user. They could also read the runner's token, so give its account `serve` on that machine and nothing else.
- The runner connects to the server, never the other way around, and only over `https` or to `localhost`, for example through an ssh tunnel.
- `--lock <file>` makes the runner share the machine with programs outside the queue that use `flock` on the same file. An `--exclusive` task holds the lock alone, others share it, and none starts while another program waits to hold it alone (on Linux).
- `--ssh <host>` runs the commands on another host over ssh, so that the runner and its token stay where they are, out of the commands' reach. The host needs Python 3.9 and nothing else. A command is stopped within about a minute when the connection breaks. `--lock` and `--folder` are paths on that host.
- A command finds `exclusive`, `shared`, or `bench` (on [benchmark cores](#benchmark-cores)) in `WVLET_TASK_LOCK` when the runner holds the `--lock` file for it. It must not lock that file again, or it waits for itself.
- `--folder` is where commands run that name no folder of their own.
- When a command ends, times out, or is canceled, the processes it left in its process group are stopped too. If a command must leave something running, start that outside the queue.
- Ctrl-C lets the runner finish what it runs and take nothing new. A second Ctrl-C stops the commands. A runner started for the same machine takes over from the one before.
- The server starts with `machines.jsonc` only when it authenticates requests (`WVLET_SERVER_TOKEN`, `api-keys.json`, or `oidcIssuer`), on `localhost` too.
- Tasks start in the order they were submitted. While one waits for a machine to have room, no later task starts there, so small tasks don't keep a large one waiting forever.
- A task with `exclusive` runs on its machine alone. While it waits, later tasks that can share may still start there, for 10 minutes from the first one: those that name the machine (`-m`), and those for any machine when each machine has an exclusive task, running or waiting. After that it is next.
- A job shows why it waits: another task has the machine, too few CPUs or too little memory are free, no runner is connected.
- Output is kept with the job history, in the server's `jobsDir`. You can read it if you can see the job and have `run_task` on its machine. Of an output longer than `perTask`, the middle is left out. When all logs exceed `total`, the oldest ones are deleted.
- When the server restarts, commands go on running, and their runner reports to it again.
- A task whose runner stops answering for `leaseSeconds` is `LOST`. It is not run again by itself; retry it.
- Don't put secrets in a command. Commands are kept in the job history, so one that seems to hold a password or a token is refused. Read it from a file on the machine instead. The check can't recognize every secret.

### Pools

A machine needs a runner that is always up. For a *pool*, the server itself starts a process for each command, as many at a time as you allow, and none runs while there is nothing to do. Add it to the machines file, beside `machines` or in place of them:

```json
{
  "pools": {
    "small": {
      "launcher": "local",
      "cpus": 2,
      "memory": "4GB",
      "maxRunning": 4,
      "command": ["sudo", "-n", "-u", "wvlet-task", "python3", "/opt/wvlet/runner.py"],
      "account": "wvlet-task"
    }
  }
}
```

```wvlet
grant run_task on machine small to group developers
```

```bash
wvlet job submit --server https://wvlet.example.com -m small --memory 2GB --follow 'make report'
```

- `cpus` and `memory` are the largest that one command may ask for, and `maxRunning` is how many commands run at a time. The server doesn't enforce the sizes, so choose them so that the host can hold `maxRunning` such commands.
- `launcher` is `local`: the processes run on the server's host. For containers on AWS, see [Pools on AWS ECS](#pools-on-aws-ecs) and [Pools on AWS Lambda](#pools-on-aws-lambda).
- `command` starts [`runner.py`](https://github.com/wvlet/wvlet/blob/main/scripts/runner/runner.py) as another user, `account`. The server's own account is refused, since commands could then read the server's keys and job history. For `sudo -n`, allow the server's user to run this command as `account` without a password.
- A pool needs no token from you, and no `serve` grant. Each process gets a code that works once, and exchanges it for a token that can only report on that one command and stops working when the command ends.
- Commands that run at the same time in one pool share `account`, so one may read the files, and on some hosts the memory, of another's processes, their tokens included. Give people who don't trust each other pools with different accounts.
- `folder` (default `~`, the home of `account`) is where commands run that name no folder. `server` is the server's URL for the processes (default: its port on `localhost`). It is required if the server's `host` is one address other than `localhost`, since nothing listens on `localhost` then.
- Only commands that name the pool (`-m`, or `machine:` of a flow's stage) go there. `--exclusive` isn't possible.
- A process that doesn't start its command within `launchTimeoutSeconds` (default 300) is given up, and another one is started. After three launches the job fails with the reason (`LAUNCH_FAILED`).
- However often a launch is repeated, the server lets one process run the command. If that process is killed, the job is `LOST` and isn't run again by itself.
- Commands go on running when the server restarts, unless your service manager stops all processes of the service with it. For systemd, set `KillMode=process`.

### Pools on AWS ECS

With the launcher `ecs`, each command runs in a container of its own on [AWS ECS](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/Welcome.html), so nothing is paid for while there is nothing to do. The container exists only while its command runs.

1. Build an image with Python 3.9 or later, `bash`, what your commands need, and [`runner.py`](https://github.com/wvlet/wvlet/blob/main/scripts/runner/runner.py) as its entry point:

   ```dockerfile
   FROM python:3.13-slim
   COPY runner.py /opt/wvlet/runner.py
   ENTRYPOINT ["python3", "/opt/wvlet/runner.py"]
   ```

2. Register a task definition with this image, in the network mode `awsvpc`. Set `initProcessEnabled` in its `linuxParameters`, so that processes that commands leave behind are cleaned up. Its CPUs and memory are the size of a container.
3. Add the pool to the machines file, with the same `cpus` and `memory`:

```json
{
  "pools": {
    "cloud": {
      "launcher": "ecs",
      "cpus": 2,
      "memory": "8GB",
      "maxRunning": 20,
      "region": "us-east-1",
      "cluster": "wvlet",
      "taskDefinition": "wvlet-task",
      "container": "runner",
      "subnets": ["subnet-0123456789abcdef0"],
      "securityGroups": ["sg-0123456789abcdef0"],
      "server": "https://wvlet.example.com"
    }
  }
}
```

- `container` is the name of the container with `runner.py` in the task definition, and `taskDefinition` a family, `family:revision`, or an ARN.
- `server` is the server's URL as the containers reach it. It must be `https`, through a [proxy](server-setup.md#5-add-https). If the certificate isn't from a public authority, add yours to the image. The server never connects to a container.
- Containers get no public IP address, so their subnets need another way to the server, to the image, and to what the commands use: VPC endpoints or a NAT gateway. `"publicIp": true` gives them an address.
- `launchType` is `FARGATE` by default. `capacityProvider`, such as `FARGATE_SPOT`, replaces it. When AWS takes a Spot container back, its job is `LOST`.
- `launchTimeoutSeconds` (default 300) includes the time to start the container and to load the image.
- If a container can't start, or dies while its command runs, the job's error has the reason that ECS gives. A command that needs more memory than the container has is usually killed alone, and its job fails with exit code 137.
- **Whoever has `run_task` on the pool can use the task definition's IAM role**, since commands run with it. Give that role only what these people may do.
- Each container gets a code that works once, in its environment, and exchanges it for a token of its own. Everyone in the AWS account who may call `ecs:DescribeTasks` can read the code, and it may show up in CloudTrail. If someone else uses it first, the container is refused. The job is then launched again, or ends as `LOST` if the other one had started it, and its error says that someone else may have read the code. The server can't tell if the other one also reported the end of the job before the container came up, so keep `ecs:DescribeTasks` to people you trust with the pool. The command itself is never sent to ECS.

The server finds its AWS credentials as the AWS CLI does: in environment variables, a profile, or the role of its own container or instance. It needs these rights:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "ecs:RunTask",
      "Resource": "arn:aws:ecs:us-east-1:123456789012:task-definition/wvlet-task:*",
      "Condition": { "ArnEquals": { "ecs:cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/wvlet" } }
    },
    {
      "Effect": "Allow",
      "Action": ["ecs:StopTask", "ecs:DescribeTasks", "ecs:ListTasks"],
      "Resource": "*",
      "Condition": { "ArnEquals": { "ecs:cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/wvlet" } }
    },
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": ["arn:aws:iam::123456789012:role/<task role>", "arn:aws:iam::123456789012:role/<task execution role>"],
      "Condition": { "StringEquals": { "iam:PassedToService": "ecs-tasks.amazonaws.com" } }
    }
  ]
}
```

### Pools on AWS Lambda

With the launcher `lambda`, each command runs in an [AWS Lambda](https://docs.aws.amazon.com/lambda/latest/dg/welcome.html) function.

| | Lambda | ECS |
| --- | --- | --- |
| Use it for | many short commands, which should start at once | long or large commands |
| Time to start | a few seconds | about 20 seconds on Fargate |
| Longest command | a minute less than the function's timeout, which is 30 minutes at most | none |
| Memory | up to 10 GB | that of the task definition |
| Files | `/tmp`, up to 10 GB, kept for later commands | the container's own |
| To set up | a function | a cluster, a task definition, and subnets |

Workers of a cluster can't run on Lambda, since other workers must reach them.

1. Build the image as for [ECS](#pools-on-aws-ecs), with `CMD ["--lambda"]` after its entry point.
2. Create a function from it. Set its timeout, its memory, and the size of `/tmp`. Set its retry attempts for asynchronous invocations to 0.
3. Add the pool to the machines file, with the function's timeout and size:

```json
{
  "pools": {
    "short": {
      "launcher": "lambda",
      "cpus": 1,
      "memory": "4GB",
      "maxRunning": 50,
      "region": "us-east-1",
      "function": "wvlet-task",
      "timeoutSeconds": 900,
      "server": "https://wvlet.example.com"
    }
  }
}
```

```bash
wvlet job submit --server https://wvlet.example.com -m short --memory 2GB --time-limit 10m 'make report'
```

- **Name a time limit.** A command without one may run for an hour, which no function can, so it is refused. The longest one is `timeoutSeconds` less 60 seconds.
- A command that still runs 25 seconds before the end of the function is stopped, and its job fails as timed out. If much of its output isn't sent by then, the end of the log is left out.
- `function` is the function's name, and `qualifier` a version or an alias of it. `folder` (default `/tmp`) is where commands run that name no folder.
- A function outside a VPC reaches the internet by itself. One in a VPC needs a NAT gateway or VPC endpoints to reach the server.
- Lambda may deliver a launch twice. The second one runs nothing.
- AWS doesn't tell the server how a launch went. If the function can't start, the job is launched again after `launchTimeoutSeconds`, and fails after three launches. The reason is in the function's log.
- **Give a pool only to people who trust each other.** Lambda runs later commands in the same environment, one after the other. So a command can read what an earlier one left in `/tmp`, and a process it leaves behind could watch later ones. Commands also have the rights of the function's IAM role.
- **Whoever may invoke the function can run commands with that role**, without the server.
- The event of a launch holds a code that works once, and never the command. If you set up a dead-letter queue or a destination for the function's events, whoever reads that can see the code. If someone else uses it first, the function is refused, and the server can't tell this from a launch that was delivered twice. If the job then fails to start or is lost, its error says that another process used the code too.

The server needs the right `lambda:InvokeFunction` on the function's ARN (with a `qualifier`, on the ARN that ends with `:<qualifier>`), and finds its credentials as for ECS.

### Run the stages of flows on a pool

A flow with many independent stages is limited by the server's CPUs and memory. A queue can send the query stages of its flow runs to a pool instead. Each stage then gets a process of its own, and as many run at a time as the pool's `maxRunning` allows. Name the pool as the queue's `target` in the [queues file](#queues):

```json
{
  "queues": {
    "flows": {"target": "small"}
  },
  "selectors": [
    {"kind": "flow_run", "queue": "flows"}
  ]
}
```

The processes share only the tables, so the server's profile must keep them in an L-Store database on an object store:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "prod",
      "connectors": [
        { "name": "main", "type": "wvlet", "default": true, "properties": { "lstore": "s3://my-bucket/warehouse" } }
      ]
    }
  ]
}
```

Prepare where the pool's processes run, which is its `account` on the server's host, or the image and the role of the task or function on AWS:

- The JVM `wvlet` must be on its `PATH`, not the npm one, in the same version as the server's. A stage fails if the versions differ.
- It needs its own credentials for the bucket, such as `~/.aws/credentials`, or the role on AWS. The server passes on neither its credentials nor its environment. They must allow reading and writing `lstore`, and a folder beside it with the same name and `.stages` at the end, which holds the text of the stages while they run.

Users need no grant on the pool for this: the queue is the permission. The queues file decides whose flows go there, with `user`, `org`, or `group` in a [selector](#queues), and a user can't pick a queue that no selector gives them. The flows of a deployed project run as its [`runAs`, else the user who deployed it](#access-control), so a selector must also give that user a queue with this target, whoever starts the run. Shell commands on the pool, from `wvlet job submit` or an `sh"..."` stage, still need `run_task`. So does the output of a stage's process, but the run itself shows why a stage failed.

How stages run there:

- The server checks each stage against the grants of the flow's user before it starts a process, and the process may do only what the stage needs. The outer limit is what the account's credentials or the role can reach, so give each pool credentials for its own data only.
- If a process is killed, its stage starts again in another one, and its rows are still added once. So Spot containers suit stages.
- The stages that already run go on when the server restarts. Resuming the run waits for them, and starts those that were still waiting.
- `retries`, `timeout`, and canceling work as on the server. Waiting for a process doesn't count toward `timeout`. A stage can run for 7 days at most, and on [Lambda](#pools-on-aws-lambda) for a minute less than the function's timeout. Set the pool's `memory` to what a stage needs, since each gets all of it.
- A stage can't run there if it reads or writes files on the server's host, uses another connector (`in trino`), calls a user-defined function, contains raw SQL (`sql"..."`), or runs `delete` or `update`. It fails with the reason. With `"serverFallback": true` on the queue, it runs on the server.
- [`sh"..."` stages](../syntax/flow.md#shell-commands-with-sh) go where their `machine:` says. Sensors and activations run on the server.
- Queries that aren't part of a flow run where they would without the target.
- The server doesn't start if its machines file has no pool of that name.
- `wvlet queue list` and the web UI name the pool of a queue. *Not released yet: newer than 2026.12.3.*

### Settings of the machines file {#machines-file}

`machines.jsonc` has these settings. It needs a machine or a pool:

| Setting | Meaning |
| --- | --- |
| `machines` | The machines by name (default: none) |
| `pools` | The [pools](#pools) by name (default: none) |
| `logs` | `perTask` is the output kept of one command (default: `64MB`, at least `1MB`), and `total` that of all commands (default: `10GB`) |
| `leaseSeconds` | How long a runner may be silent before its commands are given up, from 6 to 3600 (default: 60) |

A machine has these:

| Setting | Meaning |
| --- | --- |
| `cpus`, `memory` | What its commands may use together, such as `20` and `"110GB"`. Required |
| `benchCores` | Cores for [benchmarks](#benchmark-cores), such as `"5-9,15-19"` (default: none) |
| `onlyNamed` | `true` gives the machine only the commands that name it with `-m`, for one that is slower or lacks the data of the others (default: `false`). *Not released yet: newer than 2026.12.3.* |

A pool has these:

| Setting | Meaning |
| --- | --- |
| `launcher` | `local`, `ecs`, or `lambda`. Required |
| `cpus`, `memory` | The largest that one command may ask for. Required |
| `maxRunning` | How many commands run at a time. Required |
| `launchTimeoutSeconds` | How long a process may take to start its command (default: 300) |
| `folder` | Where commands run that name no folder (default: `~`, and `/tmp` on Lambda) |
| `server` | The server's URL as the processes reach it. Required for `ecs` and `lambda` (default for `local`: the server's port on `localhost`) |
| `command`, `account` | For `local`: what starts the runner, and the user it runs as. Required |
| `region` | For `ecs` and `lambda`: the AWS region. Required |
| `endpoint` | For `ecs` and `lambda`: the URL of the AWS API (default: that of the region) |
| `cluster`, `taskDefinition`, `container`, `subnets` | For `ecs`: where the containers run, and what. Required |
| `securityGroups` | For `ecs`: the security groups of the containers (default: that of the VPC) |
| `launchType` | For `ecs`: `FARGATE` or `EC2` (default: `FARGATE`) |
| `capacityProvider` | For `ecs`: such as `FARGATE_SPOT`, in place of `launchType` (default: none) |
| `publicIp` | For `ecs`: `true` gives containers a public IP address (default: `false`) |
| `function` | For `lambda`: the name of the function. Required |
| `qualifier` | For `lambda`: a version or an alias of the function (default: none) |
| `timeoutSeconds` | For `lambda`: the timeout of the function. Required |

### Names and labels

A command line rarely tells what a task is for. Give it a name and labels, which `wvlet job list` shows and can filter by:

```bash
wvlet job submit --server https://wvlet.example.com --name 'TPC-H A/B' --label pr=myorg/myrepo#123 --label scale=10 'bash compare.sh'
wvlet job list --server https://wvlet.example.com --label pr=myorg/myrepo#123
```

- A name has up to 100 characters. A task has up to 16 labels, with values of up to 200 characters. A key begins with a lower-case letter, followed by lower-case letters, digits, `_`, `.`, or `-`.
- Write a pull request as `pr=<org>/<repo>#<number>`: the **Machines** page of the [web UI](./ui.md) then shows `#123`, which opens it on GitHub. A number alone is only shown.
- They are for people only: they change neither where or when a task runs, nor who may see it.
- Running a task again with `wvlet job retry` keeps them.
- Commands of [`sh"..."` stages](../syntax/flow.md#shell-commands-with-sh) get the name `<flow>.<stage>`, followed by the key of `for each`, and the labels `flow`, `stage`, and `item`.
- They are kept in the job history like the command, so one that seems to hold a password or a token is refused.
- In the [job history](#job-history), the table `job_labels` has a row per label (`job_id`, `key`, `value`). The name is the row with the key `name`.
- A server from before this feature ignores them, and `submit` says so. The command runs all the same.

### Benchmark cores

A benchmark that needs its machine alone keeps everything else waiting. With `benchCores`, a benchmark can instead have some cores of a machine for itself, while other commands use the rest:

```json
{ "machines": { "bench-1": { "cpus": 20, "memory": "110GB", "benchCores": "5-9,15-19" } } }
```

```bash
wvlet job submit --server https://wvlet.example.com -m bench-1-bench --memory 32GB 'bash compare.sh'
```

- `<machine>-bench` needs no grant of its own, and is for one command at a time. The command gets all benchmark cores, whatever `--cpus` says.
- Before it starts, the runner moves the machine's other commands, and the containers they started with `docker run --name`, to the other cores. They get all cores back when it ends.
- The runner needs Linux and `--lock`. While a program outside the queue shares the lock file, the benchmark waits.
- The output ends with `[bench cores] No other program was seen using them`, or with `DISTURBED` and the programs that did.
- The commands still share memory bandwidth, the disk, and heat, so timings are less exact than alone. Use it only to compare two versions, alternating between them (A B A B …) for at least 5 rounds in one command, and trust only a difference of 5% or more. For a single number, or for one you publish, use `--exclusive`.

## Remote files

A server reads no remote file (`https://`, `s3://`) by default, since its queries come from others and would use the server's network and AWS credentials. `--allow-remote <prefix>` (repeatable) allows the paths under a prefix:

```bash
wvlet server --allow-remote s3://bucket/sales/ --allow-remote https://data.example.com/
```

- A prefix ends with `/`, and the scheme, host, port, and path must all match. `http://` is accepted only for localhost.
- A redirect is followed only to a location that is allowed too, so a host that redirects to a CDN needs both prefixes.
- Anything else fails with `PERMISSION_DENIED`, including a connector's `tables` that name a path outside the prefixes, and tables of an [Iceberg REST catalog](../connectors/iceberg-rest.md) whose files are outside them.
- Remote files aren't written, except in storage locations with a `write` grant, in L-Store databases (shared ones, and those that an admin imports or a connector's `lstore` names under an allowed prefix), and in the tables of an Iceberg REST catalog that [allows it](../connectors/iceberg-rest.md#write-from-a-server).
- Query strings and user info of URLs are hidden in the query list, errors, and event logs.
- A DuckDB connector on a server opens no files, local or remote, even under an allowed prefix: `read_csv(...)`, `copy ... to`, `attach`, installing extensions, and changing DuckDB settings fail with `PERMISSION_DENIED`. Its in-memory tables work as usual, but a query that needs more memory than DuckDB has fails instead of using the disk. Read files with the wvlet engine, the server's default.
- `--duckdb-external-access` lifts this for every user of the server, who can then open any file and URL that the server can. Copying tables of a source connector (such as Slack) into DuckDB and writing files from flow stages on DuckDB need it.
- Trino and Snowflake read files with their own access, not the server's, so these options don't apply to what raw SQL and table functions name there. Restrict it in that engine, and grant `usage` on the connection (see [Access control](#access-control)) only to users who may use it. A server shared by users you don't trust needs an access policy.
- With an access policy, these prefixes are for admins only. Other users read the [storage locations](#storage-locations) that they have a grant on. *Not released yet: newer than 2026.12.3 (in 2026.12.3, every user can read them).*

### Storage locations

*Not released yet: newer than 2026.12.3.*

To share the folders of a bucket between users or teams, name each folder in `locations.jsonc`, and grant it like a table. A location is a prefix that ends with `/`, on S3, another object store, or https:

```jsonc title='~/.wvlet/server/locations.jsonc'
{
  "locations": {
    "sales": { "path": "s3://my-bucket/sales/" },
    "hr": { "path": "s3://my-bucket/hr/" }
  }
}
```

```wvlet
grant read on location sales to group analysts
grant read on location hr to user 'dana@example.com'
```

To let a team export files to a folder, grant `write`:

```wvlet
grant write on location sales to group exporters
```

An exporter can then save results there, and queries of others see the file only once it is complete:

```wvlet
from orders
where status = 'finished'
save to 's3://my-bucket/sales/export/orders.parquet'
```

An analyst can run `from 's3://my-bucket/sales/2026/*.parquet'`, and gets `PERMISSION_DENIED` for any other path. Groups are those of your identity provider, or of `access.json`.

A location has these settings:

| Setting | Meaning |
| --- | --- |
| `path` | The prefix of its files, which ends with `/`. Required |
| `role` | The IAM role that the server assumes for [each user](#let-s3-check-each-user) (default: none, the server's own credentials) |
| `externalId` | The external id that the trust policy of `role` asks for (default: none) |
| `profile` | An AWS profile on the server to read the location with, instead of `role` (default: none) |

- `read` reads files, and `write` saves them with [`save to 's3://…'`](../engines/wvlet-engine-tables-reference.md#write-files-on-s3), which can replace a file, too. Neither includes the other. Without an [access policy](#access-control), the server writes no remote files. A `location` in the properties of a Trino or Snowflake table or schema needs `write`. Other users than admins write such properties as plain values, not as expressions. `ownership` includes both, and lets its holder grant them to others.
- A location also allows its files to be read, so it needs no `--allow-remote`.
- No location can be inside another one, so a path is in one location at most. The server doesn't start otherwise.
- A table reads only files of its own location. An Iceberg table whose metadata names files elsewhere fails with `PERMISSION_DENIED`, and so does a file that redirects elsewhere.
- The error for a location without a grant is the same as for a path in no location, so it doesn't tell what exists.
- `import database` needs an admin, whatever the location. Other users can [create a shared database](#create-a-database-as-a-user) in a location.
- Reads and writes use the server's own credentials, unless the location has [a role](#let-s3-check-each-user).
- Names have lower-case letters, digits, `_`, and `-`. Quote one with `-`, as in `location 'eu-sales'`. Restart the server after changing the file. Grants apply without a restart.

#### Let S3 check each user

With a `role`, the server doesn't read a location with its own credentials. It assumes this IAM role for each user, limited to the location's folder and to what the user is granted. S3 then refuses everything else by itself, and AWS CloudTrail shows which user read or wrote a file:

```jsonc title='~/.wvlet/server/locations.jsonc'
{
  "locations": {
    "sales": {
      "path": "s3://my-bucket/sales/",
      "role": "arn:aws:iam::123456789012:role/wvlet-sales"
    }
  }
}
```

- The role needs `s3:GetObject` on the folder and `s3:ListBucket` on the bucket, and `kms:Decrypt` if a KMS key of yours encrypts the files. To save files, it also needs `s3:PutObject` and `s3:AbortMultipartUpload` on the folder, and `kms:GenerateDataKey` with a KMS key. Its trust policy lets the server's own identity call `sts:AssumeRole` and `sts:TagSession`. The server's identity then needs no access to the bucket.
- Add `externalId` if the trust policy asks for one, as for a role of another AWS account.
- The session is named `wvlet-<user>` and has the tags `user` and `org`. Characters that AWS doesn't take are replaced.
- Admins read through the role too.
- A revoked grant takes effect with the user's next query.
- Queries that read such a location run on the server, not on the workers of a cluster. Flow stages on a pool assume the role themselves, so the machines of the pool need the same permission to call `sts:AssumeRole` and `sts:TagSession`.
- Only the Wvlet engine reads such a location. Don't combine it with `--duckdb-external-access`, which lets raw SQL open files as the server.
- Keep L-Store databases, and the files of a connector's `tables`, outside of such a location.

For an S3-compatible store without STS, set `"profile"` to the name of an AWS profile on the server instead of `role`. The keys of that profile are used for every user with a grant, so the store itself can't tell users apart.

### Shared databases

*Not released yet: newer than 2026.12.3.*

On a server with an access policy, a database made with `create database` is there for everyone with a grant, by its name and without an `import`. It works in queries, the web UI, the CLI, JDBC, and flows, and is still there after a restart:

```wvlet
create database 's3://my-bucket/lake/sales' as sales

from 's3://my-bucket/raw/orders.parquet'
save to sales.main.orders
```

```wvlet
grant read on database sales to group analysts
```

An analyst then runs `from sales.orders`. For users without a grant, the database doesn't exist: they don't see it in `show catalogs`, and its tables are not found.

The server keeps the list in `databases.json`, which you can edit too:

```json title='~/.wvlet/server/databases.json'
{
  "databases": {
    "sales": {"path": "s3://my-bucket/lake/sales"},
    "staff": {"path": "/data/staff"}
  }
}
```

A database has these settings:

| Setting | Meaning |
| --- | --- |
| `path` | The folder of the database. Required |
| `role` | The IAM role whose credentials [other engines](#credentials-for-other-engines) get (default: none, they get no credentials) |
| `externalId` | The external id that the trust policy of `role` asks for (default: none) |
| `manyFiles` | `true` gives credentials for [tables with many files](#credentials-for-tables-with-many-files) too (default: `false`) |

- The databases are [L-Store databases](../engines/wvlet-engine-lstore.md). An entry doesn't create one: the folder must hold it. To share a database that exists already, add it here, or run `create database '<path>' as <name> if not exists` as an admin.
- A new entry takes effect without a restart. A removed entry, or a new path, takes effect at the next start. Removing an entry deletes no files.
- `create database` rewrites the file, so comments in it are lost. On a server that [keeps its state in a bucket](#state-store), it leaves the file alone and adds the database to the state.
- If a database can't be opened, the server starts without it and tries again every 30 seconds. Its name stays reserved meanwhile, and the server's log has the reason.
- A name has lower-case letters, digits, and `_`. If a connector, or a schema of the Wvlet engine, has that name, it keeps it and the database isn't visible. The log has a warning. An entry that you add with the name of a DuckDB, Trino, or Snowflake schema wins: `<name>.<table>` then reads the database. `create database` refuses such a name.
- No database can be inside another one's folder, and no `save to` a path can write into the folder of a shared database.
- Grants on a database protect its tables, not its files: users with `read` on the location that holds it can read the files by their paths. Keep databases in a location of their own.
- `import database` still opens a database for all sessions until the server restarts. It isn't added to the list.
- A database can't be in a location with [a role](#let-s3-check-each-user).
- Flow stages that use a shared database run on the server, not on a pool.

#### Create a database as a user

Users who aren't admins can create a database with `create` on their org, and `read` and `write` on the location of its folder:

```wvlet
grant create on org acme to group analysts
grant read on location sales to group analysts
grant write on location sales to group analysts
```

The user owns the new database, and can grant others access to it. The folder must not hold a database yet. The server refuses a name that is taken, also when the user can't see what has it, or when a grant on that name exists.

### Read tables from other engines

*Not released yet: newer than 2026.12.3.*

Spark, Trino, DuckDB, PyIceberg, and other engines can read the [shared databases](#shared-databases) through the server's Iceberg REST catalog. It is at `/iceberg` of the server's address. The warehouse is the name of a database, and the namespaces are its schemas:

```python
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "sales",
    type="rest",
    uri="https://wvlet.example.com/iceberg",
    warehouse="sales",
    token="<API key or token>",
)
catalog.load_table("main.orders").scan().to_pandas()
```

```sql
-- DuckDB
attach 'sales' as sales (
  type iceberg,
  endpoint 'https://wvlet.example.com/iceberg',
  token '<API key or token>',
  access_delegation_mode 'none'
);
select * from sales.main.orders;
```

- Users sign in with the same [keys and tokens](#users-and-sign-in) as for queries, and see only the tables that they have `read` on.
- The catalog is read-only. Write the tables with Wvlet.
- A table has the rows of the latest commit at the time when the client loads it. It has no older versions.
- The client reads the files of the table with storage credentials of its own, unless the server [gives it some](#credentials-for-other-engines).
- A few tables can't be loaded, and the error says why. See [the limits of an Iceberg export](../engines/wvlet-engine-lstore.md#iceberg-export), which are the same. Rewriting such a table helps: `from orders save to orders`.

#### Credentials for other engines

With a `role`, the server gives a client credentials for the table that it loads, so the client needs no access to the bucket:

```json title='~/.wvlet/server/databases.json'
{
  "databases": {
    "sales": {
      "path": "s3://my-bucket/lake/sales",
      "role": "arn:aws:iam::123456789012:role/wvlet-clients"
    }
  }
}
```

- The credentials can read the files of the table's current version, and nothing else. They can't list the bucket or write.
- They last an hour. After a `revoke`, a client can still read the files that it loaded until then.
- Clients get them when they ask for `vended-credentials`, as PyIceberg and DuckDB do by default. Leave out `access_delegation_mode 'none'` in DuckDB.
- The role needs `s3:GetObject` on the folder, and `kms:Decrypt` if a KMS key of yours encrypts the files. Its trust policy lets the server's own identity call `sts:AssumeRole` and `sts:TagSession`. Add `externalId` if the trust policy asks for one. The server itself doesn't read or write with this role.
- AWS limits how much one session can name, which is about 15 files. For a table with more, the client gets no credentials, and the property `wvlet.no-vended-credentials` of the loaded table says so. [`rewrite_files`](../engines/wvlet-engine-lstore.md#rewrite-files) merges small files. For large tables, see [below](#credentials-for-tables-with-many-files). The same property has the reason in other cases, such as a database that isn't on S3.

##### Credentials for tables with many files

A large table has more files than AWS can name in one session, also after `rewrite_files`. Set `manyFiles` for its database:

```json title='~/.wvlet/server/databases.json'
{
  "databases": {
    "sales": {
      "path": "s3://my-bucket/lake/sales",
      "role": "arn:aws:iam::123456789012:role/wvlet-clients",
      "manyFiles": true
    }
  }
}
```

- It is off by default, takes effect without a restart, and changes nothing for tables whose files can be named.
- The files that one write made start with the same id, such as `data/12.0.0/01kdq7r9…-`. For a larger table, the credentials name these ids instead of the files. So a table of thousands of files works if a few writes made it. A write that ran on a [cluster](../engines/wvlet-engine-cluster.md) has one id per task.
- The credentials don't cover the folder of the table. It also has files of branches, of writes that failed, and of older versions, which the user may not be allowed to read.
- Before the server names an id, it lists the bucket to check that the current version has every file of that write. After a `delete` or an `update`, some files of a write are no longer in the table, but stay in the bucket until [they expire](../engines/wvlet-engine-lstore.md#retention-and-expiry). The server then names the files of that write one by one, if they fit.
- If the table still doesn't fit, `wvlet.no-vended-credentials` says so. Write the table again, which makes all of its files with one write: `from orders save to orders`. On a server with a cluster, run `use device local` first.

## Webhooks

A flow on the server can send rows out with [`activate('webhook', ...)`](../syntax/flow.md#delivering-results-with-activate) and with `on_failure:`, `on_success:`, and `on_finish:` hooks. The server posts only to the URLs you list, and to none by default, for admins too:

```jsonc title='~/.wvlet/server/server.jsonc'
{
  "allowWebhooks": [
    "https://hooks.example.com/wvlet/",       // Everything under it
    "https://chat.example.com/hooks/a1b2c3",  // Only this URL
    "http://10.0.0.5:8080/alerts"             // http needs an IP address or localhost
  ]
}
```

- A URL that ends with `/` allows everything under it, so `https://hooks.example.com/` allows a whole host. Any other allows only itself, with its query string.
- Use `https` for a host name. Over plain `http`, a changed DNS entry could lead the rows to another machine.
- Redirects aren't followed: list the URL that takes the rows.
- A stage that posts anywhere else fails with `PERMISSION_DENIED`, and a hook is skipped with a warning in the server's log. Restart the server after changing the list.

Flows that you run with `wvlet run` or `wvlet flow` on your own machine can post anywhere.

## Access control

With an `access.json` in its [settings folder](#server-settings), the server checks every query against the grants in this file: who may see and read which catalogs, schemas, and tables, and who may send raw SQL to a connection.

```jsonc title='~/.wvlet/server/access.json'
{
  // Server admins pass every check
  "admins": ["admin@example.com"],
  // Org admins see and cancel their org's queries
  "orgAdmins": { "acme": ["carol@example.com"] },
  "groups": { "analysts": ["alice@example.com", "bob@example.com"] },
  "grants": [
    { "privilege": "usage", "on": "catalog sales", "to": "org acme" },
    { "privilege": "read", "on": "schema sales.analytics", "to": "group analysts" },
    { "privilege": "write", "on": "table sales.analytics.daily", "to": "user alice@example.com" },
    { "privilege": "usage", "on": "connection duckdb", "to": "user etl-bot" },
    // Running queries uses the server's compute and needs run_job on the user's org
    { "privilege": "run_job", "on": "org acme", "to": "org acme" },
    // Creating projects with wvlet deploy
    { "privilege": "create", "on": "org acme", "to": "user alice@example.com" }
  ]
}
```

| Setting | Meaning |
| --- | --- |
| `admins` | Users who pass every check (default: none) |
| `orgAdmins` | The admins of each org (default: none) |
| `groups` | The members of each group (default: none, only the groups of the sign-in) |
| `grants` | The grants, each with a `privilege`, the object it is `on`, and whom it is `to`, all required (default: none) |

- Privileges: `usage` shows a catalog, schema, or connection; `read` reads rows; `append` adds rows; `write` also updates, deletes, and replaces them, as keyed appends (`append to t on k`) do; `create` makes schemas and tables under a catalog or schema; `ownership` allows everything, including drops. `select` and `insert` are accepted as `read` and `append`, and `database` as `catalog`.
- On the Wvlet engine, `information_schema` needs no grant: its `tables` view lists what `show tables` shows the user, and `columns` the columns of tables that they may read. It does need a grant in the flows of a deployed project, and in a model or stage that runs on another connector (`in <connector>`). BI tools and the JDBC driver find tables with it. *Not released yet: newer than 2026.12.3.*
- Running a query needs `run_job` on the user's org, apart from data grants, since every query uses the server's compute. Without it, a user can still `show`, `describe`, and `use` what `usage` shows. A user without an org runs queries only as an admin. An org admin (`orgAdmins`) owns the org: it has `run_job` and `create` there and grants them.
- [Projects](../syntax/model-pipelines.md#deploy) have their own privileges. `create` on an org lets a user deploy a new project, and the first deployer owns it. `deploy` on a project pushes new revisions and rolls back, so it lets a user run code as the project's `runAs`: grant it only to users you trust with that identity; `trigger` starts, resumes, and cancels its flows' runs (`deploy` implies it); `usage` on a project lists it, its revisions, and its runs without starting or cancelling them. Runs and flow graphs of a project are shown to users with any grant on it, to the admins of the org that deployed it, and to server admins; others get not found. The admins of that org may also start, resume, and cancel its runs, which still execute as the project's `runAs`. Changing a project's `runAs` needs `ownership`, and setting it to another user than yourself needs an admin of your org. An org admin can name only users that the server knows to be in that org and no other: those with an [API key](#users-and-sign-in) of the org, and its `orgAdmins`. Only a server admin can name anyone else, such as a user who signs in through an identity provider. A project's flows run as its `runAs` (else the user who deployed the active revision), checked against that user's grants as each stage runs ([details](../syntax/flow.md#flows-of-deployed-projects)).
- [Machines](#commands-on-machines) have their own privileges, which no other grant includes: `run_task` runs commands on a machine, and `serve` takes its tasks as its runner.
- A privilege granted on an object it doesn't apply to, such as `run_job` on a catalog, fails with `INVALID_ARGUMENT`.
- A grant on a catalog or schema covers what is inside it, including tables created later. `usage` is the exception: it shows only the object it is granted on, so a user can see a catalog and only some of its schemas. Any other privilege on an object also shows that object, but not what contains it: to query a table granted by itself, a user also needs `usage` on its catalog and schema.
- Catalogs and schemas a user can't see are absent: `show` statements skip them, and a query that names them fails with "not found". A visible table without `read` fails with `PERMISSION_DENIED`.
- Raw SQL (`sql"…"`) and table functions need `usage` on the connection, since Wvlet can't check what the SQL reads. Local file paths need an admin, and remote ones a grant on their [storage location](#storage-locations).
- The server reads the file when it starts and fails to start if the file is invalid, or if it has users but the file is missing. Edits are picked up on the next query; an invalid edit is logged and the last valid policy stays in effect.

Grant and revoke with statements instead of editing the file. They change the policy file, not the backend's own grants, and apply to the next query:

```wvlet
grant read, append on schema sales.analytics to group analysts
grant run_job on org acme to group analysts
grant deploy on project finance_etl to user 'ci-finance'
revoke write on table sales.analytics.daily from user 'alice@example.com'
-- The grants on an object, the grants to a grantee, or your own grants
show grants on catalog sales
show grants to group analysts
show grants
```

- Objects are `catalog` (or `database`), `schema`, `table`, `connection`, `org`, `project`, `machine`, and `location`. Unqualified names use the current catalog and schema. Grantees are `user`, `group`, and `org`; quote names such as email addresses. *Not released yet: newer than 2026.12.3 (`location`).*
- `grant`, `revoke`, and `show grants on` need `ownership` on the object, or an admin. `show grants to` a group or org needs membership in it.
- SQL files take `GRANT SELECT ON orders TO alice` too: the object kind defaults to `table` and the grantee to `user`.
- Writing grants rewrites the file, so its comments are dropped.
- Without an access policy, these statements fail with `NOT_IMPLEMENTED`. In SQL, `show grants` and `show grants on [table] t` then pass through to Trino and list Trino's grants.

:::caution
The static token (`WVLET_SERVER_TOKEN`) makes every holder an admin, so grants restrict only users who sign in with an [API key or an identity provider token](#users-and-sign-in).
:::

### Snowflake and Trino connections

The server reaches Snowflake and Trino through the connectors of its profile, each with one service credential. Wvlet checks every user's grants before a query leaves the server; Snowflake and Trino see only the service credential, so its own privileges are the ceiling of what any user can reach.

- Each Snowflake or Trino connector serves its `catalog` and the catalogs its `catalogs` property lists: Snowflake databases or Trino catalogs. Other catalogs the credential reaches are absent to users who aren't admins, even when a grant names them.
- With an access policy, two connectors can't serve the same catalog name, so a grant on a catalog means one connection. The server fails to start otherwise.
- System schemas of Snowflake and Trino need grants like any schema: `information_schema` under a granted catalog is covered by a grant on that catalog, while Snowflake's `snowflake` database (`account_usage`) and Trino's `system` catalog must be listed in `catalogs` and granted.
- `usage` on a connection lets raw SQL reach everything its credential reaches, past the grants on its catalogs: Snowflake SQL can name tables through `IDENTIFIER()`, `EXECUTE IMMEDIATE`, procedures, and `information_schema`. Grant it like admin access. `use <connector>` makes raw SQL reach that connector.

```json title='~/.wvlet/profiles.json'
{
  "profiles": [{
    "name": "default",
    "connectors": [
      { "name": "sales", "type": "snowflake", "host": "myorg-myaccount", "user": "WVLET_SVC",
        "catalog": "SALES", "schema": "PUBLIC",
        "properties": { "warehouse": "WVLET_WH", "role": "WVLET_SALES",
                        "private_key_file": "/etc/wvlet/sales.p8", "catalogs": ["SALES_STAGE"] } },
      { "name": "lake", "type": "trino", "host": "trino.example.com", "catalog": "hive", "schema": "default",
        "properties": { "catalogs": ["iceberg"] } }
    ]
  }]
}
```

Give each credential no more than the catalogs it serves:

- **Snowflake:** a service user with key-pair authentication and one role per Wvlet connector, granted `USAGE` on its warehouse and databases, and only the privileges Wvlet users may hold there (for example `SELECT` on schemas, and `INSERT` only where users write). Don't use `ACCOUNTADMIN`, `SYSADMIN`, or a role that inherits them, and leave `IMPORTED PRIVILEGES` on the `SNOWFLAKE` database out unless `account_usage` is served.
- **Trino:** a user whose Trino access control allows only the served catalogs, with write access only where Wvlet users write.
- Wvlet grants are not copied into Snowflake or Trino roles; revoke a user in the access policy, not in the backend.

Every statement a server query sends to Snowflake or Trino names the Wvlet user and the server's query id, so the backend's query history shows who ran it. The tag is `wvlet:user=<user>,wvlet:query_id=<query id>`, with `%`, `,`, `=`, spaces, and non-ASCII characters percent-encoded:

- **Snowflake:** the statement's `QUERY_TAG`, in the `QUERY_TAG` column of `QUERY_HISTORY`.
- **Trino:** the client tags `wvlet:user=<user>` and `wvlet:query_id=<query id>`, shown with each query's session in the Trino web UI and passed to event listeners and resource group selectors.

A flow run that the server starts outside a query, from the flow API, the web UI, or a project schedule, uses the same tag with the user the run executes as (a project's run-as principal) and the flow run id in place of the query id.

The tag records identity only: Snowflake and Trino still authorize the service credential.

## Monitoring API

The server's `FrontendApi` (uni RPC: `POST /wvlet.lang.api.v1.frontend.FrontendApi/<method>` with the parameters by name in a JSON `{"request": {...}}` body, such as `{"request": {"request": {"limit": 10}}}` for `listQueries` and `{"request": {}}` for `getClusterInfo`) reports what it runs; the [web UI](./ui.md) polls it about once a second:

- `listQueries` lists running, queued, and kept finished queries, newest first. Filter by `statuses`, `sessionId`, `profile`, `createdAfter` / `createdBefore`, and `text` (case-insensitive); page with `limit` (default 100, at most 1000) and the response's `nextPageToken`. Each entry has the status, session, profile, the first 200 characters of the query, times, queued and run milliseconds (up to now while waiting or running), result rows, the first error, and memory.
- `getQueryDetail` returns one query's full text, the SQL it sent to DuckDB or Trino, the in-process engine's physical plan of each statement (with where it ran, on a server with a [cluster](../engines/wvlet-engine-cluster.md)), its errors, and memory. For what ran on the cluster, `clusterQueries` has each stage's status, tasks, retries, output, and the median and maximum of its tasks' time and input. Memory is the bytes held now and the peak of one statement. `memory.tracked` is false for queries on other engines, which the server does not count. Result rows stay in `getQueryInfo`.
- `getClusterInfo` reports running, queued, and kept finished query counts against `maxRunningQueries` / `maxQueuedQueries`, the engine memory pool (held bytes, capacity, per-query limit, open queries, queries the low-memory killer failed), the load of query workers and engine task threads, the JVM heap, and the uptime. With a cluster, `cluster` lists its workers (whether they are live, draining, or gone, slots, running tasks, memory, spilled bytes, and last heartbeat) and counts running and waiting tasks.

Each user lists, reads, and cancels only their own queries; an org admin sees the org's, and a server admin sees all. Another user's query id answers "not found".

## Metrics and health checks

`GET /metrics` reports queries, memory, and the cluster's workers and tasks in the [OpenMetrics](https://prometheus.io/docs/specs/om/open_metrics_spec/) format, for Prometheus and compatible systems. On a server with [authentication](#authentication), a scrape needs a bearer token:

```yaml
scrape_configs:
  - job_name: wvlet
    authorization:
      credentials_file: /etc/prometheus/wvlet-token
    static_configs:
      - targets: ["localhost:9090"]
```

| Metric | Watch it for |
| --- | --- |
| `wvlet_queries_running`, `wvlet_queries_queued` | Load against `wvlet_queries_max_running` |
| `wvlet_queries_ended_total{status="failed"}` | Failing queries |
| `wvlet_memory_pool_reserved_bytes`, `wvlet_heap_used_bytes` | Memory pressure |
| `wvlet_cluster_workers`, `wvlet_cluster_lost_workers_total` | Workers that died or lost their connection |
| `wvlet_cluster_memory_kills_total` | Queries stopped to free memory on workers |
| `wvlet_cluster_workers_draining` | Workers that finish their tasks before they leave |
| `wvlet_cluster_workers_suspended` | Workers that get no tasks because queries kept failing on them |
| `wvlet_cluster_tasks_queued` | Tasks waiting for a free slot |
| `wvlet_cluster_task_retries_total`, `wvlet_cluster_query_retries_total` | Work done twice |

`GET /health` and `GET /ready` answer 200 without a token once the server takes queries. `/ready` answers 429 with `RESOURCE_EXHAUSTED` when the server can't write to its [job store](#job-history) any more, such as after its disk was full: queries still run, but aren't recorded, and new tasks and flow runs fail. Free some space, then restart the server. With a [`jobLog`](#job-log-on-an-object-store), first check that no other server has taken the log over: a restart would take it back. [Cluster workers](../engines/wvlet-engine-cluster.md#monitor-the-cluster) have the same three endpoints.

## Native query protocol

To run queries from a program with plain JSON, use the [HTTP API](http-api.md). Clients that read large results, such as drivers and SDKs, use the native query protocol instead of `getQueryInfo`. Results come as [Apache Arrow](https://arrow.apache.org/) record batches, so any Arrow library decodes them, and the client fetches several batches at once. A small result needs one request.

Every request is a `POST` with the same bearer token as the RPC API:

1. `POST /v1/statement` with a JSON body: `query`, and optionally `language` (`wvlet`, `sql`, or `auto`), `sessionId` (so `use` statements persist across queries), `profile`, `requestId` (a [ULID](https://github.com/ulid/spec); resubmitting it returns the same query), `waitMillis` (default 1000), and `queue`, `clientTag`, and `source` for the server's [queues](#queues). The answer carries the query id in `X-Wvlet-Query-Id` and a secret slug in `X-Wvlet-Slug`, which the later requests need.
2. `POST /v1/statement/<id>/<slug>/batch/<n>?wait=<ms>` for each batch `n`, starting at 0, or at 1 when the submit's answer held batch 0.
3. `POST /v1/statement/<id>/<slug>/close` once the rows are read, or `…/cancel` to stop the query.

| Status | Meaning |
| --- | --- |
| 200 | A batch: an Arrow IPC stream (`application/vnd.apache.arrow.stream`) |
| 202 | The batch isn't ready yet; ask again |
| 204 | Past the last batch (`X-Wvlet-Batch-Count` and `X-Wvlet-Row-Count` give the totals), or a statement without a table result |
| 400, 401, 403, 429, 500 | The query or the request failed: a JSON body `{"code": ..., "message": ...}` |
| 410 | No such query for this user and slug, or its result expired or was closed |

- Once the query finishes, each batch answer also carries `X-Wvlet-Batch-Count` and `X-Wvlet-Row-Count`. When the submit's answer holds every batch, the server keeps no rows, and the client needs no other request.
- If the answer to a submit gets lost, send it again with the same `requestId`. A statement without a table result, such as `save to`, doesn't run twice: it gives the same answer again, and so does one that failed. A query whose rows were all in the lost answer gives 410; run it again with a new id.
- `X-Wvlet-Crc32c` is the CRC32C of the body. A client should reject a batch whose checksum differs.
- Each column's Wvlet type is in the Arrow field metadata `wvlet.type`. Lists, maps, and structs come as JSON text, marked with `wvlet.json`. In that text, NaN and infinities are the strings `NaN`, `Infinity`, and `-Infinity`.
- The server drops a result 10 minutes after its last fetch, and when the query leaves the query history.
- Queries on DuckDB, Trino, and other engines return at most 1,000,000 rows. A result cut there has `X-Wvlet-Truncated: true`.

## Authentication

To require a bearer token for all query (RPC) requests, start the server with a token in its environment:

```bash
WVLET_SERVER_TOKEN=your-secret-token wvlet server --port 9090
```

Clients supply the token through the profile's `token` property. Environment variables are interpolated with `${VAR}`, so the secret does not need to be written into the file:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "remote",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "default": true,
          "host": "wvlet.example.com",
          "properties": {
            "token": "${WVLET_TOKEN}"
          }
        }
      ]
    }
  ]
}
```

The token is sent as an `Authorization: Bearer` header on every request. Requests without a valid token are rejected with an authentication error; the static Web UI assets remain reachable without a token. Always combine token authentication with HTTPS (for example, behind a [TLS-terminating reverse proxy](server-setup.md#5-add-https)) so the token is not sent in clear text.

### Users and sign-in

The static token is one shared secret, and its holders are admins. To tell users apart, give each user or agent an API key, or accept tokens of your identity provider (OpenID Connect), and add an [access policy](#access-control). The server refuses to start with API keys or OIDC but no `access.json`, since every user could otherwise read everything.

```jsonc title='~/.wvlet/server/server.jsonc'
{ "oidcIssuer": "https://idp.example.com", "oidcAudience": "wvlet", "host": "0.0.0.0" }
```

- `api-keys.json` lists keys for service accounts and agents. The file holds only the SHA-256 of each key, so it can't be used to sign in:

  ```bash
  KEY=$(openssl rand -base64 32)                # give this to the user, once
  printf %s "$KEY" | shasum -a 256 | cut -d' ' -f1   # store this in the file
  ```

  ```jsonc title='~/.wvlet/server/api-keys.json'
  {
    "keys": [
      { "sha256": "9f86d0…", "user": "etl-bot", "groups": ["etl"], "org": "acme" },
      // Remote workers need an admin key (or the static token)
      { "sha256": "60303a…", "user": "ci", "admin": true }
    ]
  }
  ```

  `keys` holds one entry per key:

  | Setting | Meaning |
  | --- | --- |
  | `sha256` | The SHA-256 of the key, in hex. Required |
  | `user` | The name of its user. Required |
  | `groups` | The user's groups (default: none) |
  | `org` | The user's org (default: none) |
  | `admin` | `true` makes the user a server admin (default: `false`) |

- `oidcIssuer` accepts ID or access tokens (JWTs) of that provider, exactly as its tokens carry it in `iss`; `oidcAudience` is the `aud` they must carry, usually the client id. The server reads the provider's keys from its discovery document and checks the signature, issuer, audience, and expiry.
- Claims map to the user: `oidcUserClaim` (default `email`, then `sub`; a token whose `email_verified` is false is refused), `oidcGroupsClaim` (default `groups`, a list), and the org from `oidcOrgClaim` or a fixed `oidcOrg`. Admins come from the access policy's `admins`.
- Clients send the API key or token as the bearer token, like the static token: the profile's `token` property, or the web UI's token prompt. To let people sign in instead of pasting provider tokens, see [Signing in](#signing-in).
- `host` is the address to listen on. One beyond loopback (default `127.0.0.1`) needs API keys or OIDC. Put the server behind a TLS-terminating proxy.
- `allowedHosts` tells a server on `127.0.0.1` its public names, such as `wvlet.example.com`, which a proxy on the same host passes on. Requests for other names get `403 Host not allowed`, so that a web page can't reach the server under a name of its own.
- Requests that a browser sends for a page of another site or port get `403`, with and without a token, so a page you visit can't run queries on a server on your machine. The server's own web UI, the CLI, and other clients aren't affected. If a proxy serves the web UI over plain HTTP and changes the `Host` header, give the server its public name in `allowedHosts`.
- Each user gets their own sessions, even when two clients send the same session id. Only server admins may pick another profile, browse server files, use the flows of the server's working folder, or run remote workers; other users get `PERMISSION_DENIED` there. Projects and their flow runs check their [grants](#access-control) on every call.

### Signing in

With a public OAuth client registered at the identity provider, users sign in with `wvlet login` instead of pasting tokens:

```jsonc title='~/.wvlet/server/server.jsonc'
{ "oidcIssuer": "https://idp.example.com", "oidcClientId": "wvlet", "host": "0.0.0.0" }
```

```bash
$ wvlet login --server https://wvlet.example.com
Open https://idp.example.com/activate
and enter the code WDJB-MJHT
Signed in to https://wvlet.example.com as alice@example.com (org acme, groups analysts)
```

- `oidcClientId` names a public client (no secret) that allows the device authorization grant. `oidcCliClientId` names a separate one for `wvlet login` when the provider keeps native apps apart; it defaults to `oidcClientId`. Tokens issued for either client are accepted, so `oidcAudience` is optional with them.
- Okta, Microsoft Entra ID, Auth0, and Keycloak offer such clients. Google's device flow needs a client secret, so Google users keep using API keys.
- The server publishes the issuer and client ids at `GET /v1/auth/login-config` without a token, so clients need only its URL. It holds no secrets.
- `wvlet login` saves the tokens under `~/.wvlet/credentials/` (readable by you only) and refreshes them before they expire. `wvlet run -t wvlet`, `wvlet deploy`, and `wvlet project` send them when neither `WVLET_SERVER_TOKEN` (with `--server`) nor the profile's `token` is set. `-p <profile>` picks the server from a profile's wvlet connector, as for `wvlet deploy`.
- `wvlet whoami` shows the user, groups, org, and admin role the server sees. `wvlet logout` deletes the saved tokens. When the provider refuses a refresh, commands fail with "run wvlet login again".
- Clients send the OIDC ID token, whose audience is the client id. Request the `offline_access` scope at the provider to get refresh tokens.
- The npm build of the CLI can use a saved sign-in but can't run `wvlet login` or refresh it; use the JVM or native CLI.
- The [web UI](./ui.md) signs in with the same client in the browser (authorization code with PKCE). Allow that grant for the client and register the UI's address, e.g. `https://wvlet.example.com/`, as a redirect URI.

### API tokens

*Not released yet: newer than 2026.12.3.*

On a server that tells users apart, each user can make tokens for their own programs. A token acts as its user and has an end. You need no admin for it:

```bash
$ wvlet token create nightly-load --days 30 --server https://wvlet.example.com
Token kWYl710oYYeLfr2a acts as alice@example.com until 2027-01-29T09:30:00Z. Store it now: it can't be shown again
wvt_kWYl710oYYeLfr2a_...
```

Send the token as the bearer token, like an API key: in `WVLET_SERVER_TOKEN`, in the profile's `token`, or with the [HTTP API](http-api.md), which can also [make and revoke tokens](http-api.md#tokens).

- `wvlet token list` shows your tokens with their end and last use. `wvlet token revoke <id>` stops one at its next request.
- A token lasts 90 days unless you say otherwise, and 365 at most. `maxTokenDays` in `server.jsonc` lowers that maximum for new tokens.
- **A token has the rights that you have now,** not those from the day it was made. The server learns your groups and org from the newest sign-in that you used it with.
- **A token stops when you are gone.** If you haven't used your sign-in for 30 days, the server takes it that your identity provider may no longer know you, and refuses your tokens until you do. A token that you made with an API key stops when `api-keys.json` has no key of yours in the same org any more.
- **A token can't make tokens,** so a leaked one can't outlive its end or its revocation.
- **Service accounts:** an org admin makes tokens for programs that belong to no person with `--service <name>`. The program is then the user `service/<org>/<name>`, which you [grant](#access-control) rights like any other user. Such a token doesn't depend on anyone's sign-in.
- Org admins also see and revoke the tokens of their org, and server admins those of everyone. When someone leaves, revoke theirs without waiting for the 30 days.

The server stores only a hash of each token, in `api-tokens.json` in [`jobsDir`](#job-history). If it can't read that file, it doesn't start, since it would forget which tokens were revoked. Deleting the file ends all tokens.

### Usage and limits

*Not released yet: newer than 2026.12.3.*

`wvlet usage` shows what each user's queries read on each day (UTC). You see your own usage, an org admin that of the org, and a server admin everyone's:

```bash
$ wvlet usage --from 2027-01-30 --to 2027-01-31 --server https://wvlet.example.com
day	org	user	queries	input_bytes	cpu_millis
2027-01-30	acme	alice@example.com	214	81604378624	912044
2027-01-31	acme	alice@example.com	9	1073741824+	10311+
2027-01-31	acme	service/acme/etl	3	?	?
```

`+` marks a sum that leaves out queries whose engine didn't report the number, and `?` one that no engine reported. Programs get the same from the [HTTP API](http-api.md#usage).

Two settings of [`server.jsonc`](#server-settings) limit the input. Both take sizes such as `500GB`, and neither is set by default:

- `maxQueryInput` is what one query may read.
- `maxOrgInputPerDay` is what all queries of an org may read on one day, up to 00:00 UTC. A user without an org has this limit alone. At the limit, new queries are refused and running ones fail.

Both fail with `RESOURCE_EXHAUSTED` and name the setting. How exact they are depends on the engine:

| Where a query runs | What is counted |
| --- | --- |
| Wvlet engine | The size in memory of the columns and row groups it reads, not of the compressed file. It is counted before the read, so a query stops before it passes the limit. If the size isn't known before, as for a filter that skips most files, the rows that pass the filter count as they are read. Searches in an [index](../syntax/full-text-search.md) don't count |
| Wvlet engine on a cluster | The same, but only as each task ends, so a query may read more by the tasks that run at that time. A task with a scan whose size isn't known before doesn't count |
| Trino | What Trino reports while the query runs, so it may read somewhat more |
| Hive | What Hive reports as each statement ends. A query over the limit fails then, after it read. The usage shows its input as `?` |
| DuckDB, Snowflake, and other engines | Nothing: **the limits don't stop these queries,** and their input shows as `?` |
| Parts of a [federated query](./federated-queries.md) on another engine | Nothing, only what the Wvlet engine reads itself |
| Flow runs | Nothing: they are neither limited nor in the usage |

- To limit the engines that aren't counted, use [`maxQueryRunTime`](#query-queue-and-logs), [queues](#queues), or the limits of that engine.
- The usage is part of the [job history](#job-history), so a restarted server still knows it, and one on another host too if you [keep the state](#state-store) or the [job log](#job-log-on-an-object-store) in a bucket. It is deleted with the jobs after `jobRetention` (default: `90d`). That counts from the start of a query, so keep it a few days longer than queries run, or an org's limit may forget a part of the day at a restart.
- A server admin can also query it, with a row for each query and its engines, outcome, times, memory, and bytes. A number that wasn't reported is `null`:

  ```wvlet
  import database '<jobs-dir>/wvlet_server' as wvlet_server

  from wvlet_server.query_usage
  where ended_at >= current_date() - '30 days':duration
  group by org, user
  agg input_bytes.sum as input_bytes, _.count as queries
  order by input_bytes desc
  ```

- After a restart, the successful queries of [`unrecordedUsers`](cli-reference.md#wvlet-server) are missing, and so is what a query read that was running when the server stopped, or whose input shows as `?`. An org may then read that much more on the same day.

### Audit log

With an [access policy](#access-control), the server records each access decision of a query that runs: the user, the object, the privilege, whether it was allowed, and the query id, once per object and privilege in a query. Grants and revokes are recorded too, and so are [API tokens](#api-tokens): when one is made or revoked, and when a revoked or expired one is used. Hidden objects a query names count as a denied `usage`; listings that skip hidden objects are not recorded.

- Events are appended as JSON lines to `<target>/logs/access-events-yyyy-MM-dd.jsonl`, one file per UTC day, next to the query events.
- The server keeps the latest 10,000 events in memory for `AccessApi.listAuditEvents` and the web UI's **Access** › **Audit log**. Server admins see all of them, org admins their org's, and other users their own.

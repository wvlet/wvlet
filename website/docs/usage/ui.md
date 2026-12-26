---
sidebar_label: Web UI
---

# Web UI (wvlet server)

`wvlet server` starts the wvlet server, which runs queries for [remote clients](remote-server.md) and serves a web UI on `http://localhost:9090` for writing and running Wvlet queries. Add `--open` to open it in a browser (macOS). To share it with a team, [set up a server](server-setup.md). The server's [monitoring API](remote-server.md#monitoring-api) lists running, queued, and recent queries with their plans and memory, and reports the server's load.

To start it with a sample TPC-H dataset, add `--tpch`. It sets `prepareTPCH` on the profile's connector: the in-process engine generates the tables in memory (see [TPC-H tables](../engines/wvlet-engine-sample-data.md)), and a DuckDB profile runs DuckDB's `dbgen`:

```bash
$ wvlet server --tpch --open
```

![Web UI](./wvlet-ui-screenshot.png)

## Views

A rail on the left names the jobs, each a question you bring to the server, then the raw lists they drill down to. A live strip on top shows query slots, engine memory, busy engine threads, the queue, and heap. Every view refreshes once a second.

- **Pulse** (the landing page): the last hour in one sentence, trends of queries per minute, running queries, engine memory, and failures, and the cards that need a person, most urgent first. A card says what happened with numbers and carries its actions (open, cancel, resume, open in Explore, dismiss). Cards come from rules over the server's state: failed queries (one card per signature) and flow runs, queries and flow runs far slower than usual, queries waiting long for a slot, a full memory pool, and low-memory kills. **Workload by client** groups the last hour's queries by client session.
- **Flows**: every [flow](../syntax/flow.md) of the work folder as a horizontal lane, from the tables it reads to its output stages. Stages take the color of the latest run; dashed edges are `depends on`. Each lane shows the latest run time against the flow's usual band and a strip of recent runs, and each stage its own run time against its usual band. Edges get thicker with the rows they carry (log scale), and an edge into a running stage shows `rows/s in`: the input's rows over the stage's time so far, an average rather than a live rate. Click a lane for its recent runs (resume or cancel the latest), or a stage for its state, attempts, start, duration, rows, error, and recent runs. A stage's time includes retries and `wait until` polling. Rows are counted on DuckDB, Snowflake, and the Wvlet engine, except for stages that save to their own target; an activity stage counts its items on every engine. Runs recorded by older versions have no stage times or rows. Flow files that do not compile are listed at the top.
- **Agents**: one row per client session (an agent, the CLI, an SDK, or an Explore tab) with its share of run time. For the selected client: a timeline of its last hour, one row per plan signature, and a table of its signatures with their usual run times. Signatures mask literals, so a thousand lookups that differ only in an id read as one row.
- **Explore**: a notebook of Wvlet and text cells run on the server. ⌘-enter runs a cell. **Open in Explore** on a Pulse card or a signature adds that query as a cell that keeps where it came from. Cells are saved in the browser.
- **Access**: who can reach what under the server's [access policy](./remote-server.md#access-control). Pick a catalog, schema, or table (or an org, connection, or project) to see one row per privilege with the users, groups, and orgs that hold it; grants inherited from an enclosing catalog or schema are faded and say where they come from. **View as** picks a user, group, or org named in the policy and dims the objects its grants don't reach; it counts only what the policy says, since groups and orgs from your identity provider are known once that user signs in. On objects you own, **Grant…** and the × on a grant run `grant` and `revoke` statements, checked and recorded like typed ones. Users who aren't admins see **My access**: their grants and the objects they may see. **Audit log** lists recent decisions (allowed and denied, one per query, object, and privilege) and grant changes, filtered by user, object, or denials only; the server keeps every event as daily JSON files under its `logs` folder.
- **Queues**: the jobs that wait, run, and just ended in each queue ([Queues](#queues)).
- **Machines**: what runs and waits on the machines and in the CI that the server monitors ([Machines](#machines)).
- **Queries** and **Flow runs**: the full query list (with the inspector, timeline, and editor described below) and the recorded flow runs.

### Usual run times

Run-time bars compare a run with earlier runs of the same plan signature (queries), flow, or stage (its successes among the flow's last 12 runs): the shaded band is the median ± MAD (median absolute deviation) and the tick is the median. Green is within 1 MAD, amber 1 to 3 MADs slower, red more than 3 MADs slower or failed, and a striped bar is still running (a running stage's bar in Flows turns amber or red as soon as it is past its band). Median and MAD ignore a single outlier run, unlike mean and standard deviation. A band needs at least 3 earlier runs, and query history covers the kept queries only (the last hour, up to 1000 finished queries).

## Cluster

On a server that [coordinates a cluster](../engines/wvlet-engine-cluster.md), **Cluster** shows what every worker slot did while one query ran: the newest one, or the one you pick from the list below the chart (`#/cluster/<query id>`).

- **The headline** names what holds the query: tasks waiting for slots that other queries use, a worker slower than the others, or one task far behind its stage. For a slow task it compares the input with the median, so you can tell a skewed key, which more workers won't help, from other causes.
- **Slot rows** have one bar per task, labeled with its stage number. Point at a bar to see its task, worker, and time. Gaps are idle time, hatched bars are other queries' tasks, `↻` marks tasks that ran again, and a red band starts at a lost worker's last heartbeat. A worker that is stopping shows as *leaving* until its tasks are done.
- **Stages of this query** opens the query's **Stages** tab.

The server keeps the last hour of tasks, so older queries have stages but no bars. A task of a query you may not see shows only that the slot was busy.

## Queues

**Queues** shows why a job waits and what runs now, for the server's [job queues](./remote-server.md#queues).

- **Each queue is a gate**: jobs line up on its left, the first in line next to the gate, and move into a free slot on its right. An open gate lets the next job start at once, an amber one means that every slot is taken, in the queue or in one around it, and a red one means that jobs wait. The text under a red gate says what for, such as `queue 'batch/acme' is at 2/2 running` or `the cluster has no live worker`.
- **Just left** lists the last jobs that ended, with the time each waited (striped) and ran (solid).
- **History** (`#/queues/history`) shows what each queue did over the last 10 minutes, hour, 6 hours, or day; **Older** goes further back. A dashed line is a job that waited, a bar one that ran, red one that failed, and gray one that was canceled; names at the right wait or run now. A queue with too many jobs to draw one by one shows columns of how many ran and waited, with its limit as a dashed line: click a column to look closer. The newest 5,000 jobs of a range load first, and **Load more** gets the rest.
- **Click a job** for its text, times, waiting reason, error, and, for a job that ran on a cluster, its stages. Cancel it there, or run a failed, canceled, or lost one again; it goes to the queue that the rules choose now, and the page tells you if that is another one. The URL (`#/queues/<job id>`) links to it.
- **Click a queue** for its limits and the full line of waiting jobs. Server admins can change the limits while the server runs, as `wvlet queue set` does; the change stays after a restart, and **Reset** goes back to the queues file. **Whole server** does the same for all queues together.

You see your own jobs, those of your org as its admin, and all jobs as a server admin. Slots that other people's jobs use show as *taken*, and their waiting jobs only as a number. The history draws only the jobs you may see.

## Machines

**Machines** shows how busy your test machines are, what runs there, what waits and why, and what GitHub Actions does. It is there on a server with a monitor: an [`oltp` connector](../connectors/oltp.md) named `monitor` that has the tables of [`scripts/monitor`](https://github.com/wvlet/wvlet/tree/main/scripts/monitor), whose collector fills them.

- **Each machine is a track over time.** The height is the CPU in use. A frame is a task that held the machine: a solid one held it alone, a dashed one shared it. An empty frame is a machine that is held but idle. Under the track, a dotted line is a task that waits.
- **GitHub Actions** has a row for each change, with a bar for each job. Failed jobs are red, and a thin amber line is the wait for a runner.
- **Click a task, a job, or the title of a change** for its times, why it waits, and its log. A log opens at its first error. Output with terminal colors shows in color, and a progress bar shows its last state. **Get the log** has one fetched that isn't stored yet, and **Get newer lines** follows a test run. Test runs, CI jobs, and tasks of the job queue have logs. The URL (`#/machines/task/<id>`, `#/machines/job/<id>`) links to it.
- **Tasks sent with [`wvlet job submit`](./remote-server.md#commands-on-machines)** are on the same tracks, under the [name](./remote-server.md#names-and-labels) they were given and with their pull request (a link to GitHub), branch, or flow, and with the CPUs and memory they set aside and the reason they wait. Click one for its output while it runs, **Cancel task**, and, once it failed or was canceled, **Run again**. Those that may run on any machine wait in a row of their own. A server with a machines file shows the page even without the monitor.
- **Unknown isn't idle.** A machine that can't be reached, or whose collector is off, says so, and striped times have no recorded load.

Pick the last hour, 6 hours, or day at the top right. Only tasks of the job queue can be canceled or run again here, by those who may do so.

## Queries

- **Query list**: newest first, with filter chips counted per status, session, and profile, and a search over the query text. Each row shows its status, query, id, session, age, a time bar (amber: queued, then running), and a memory bar relative to the largest query in view. Hover a row to cancel it, open it in the editor, or copy its id; check rows to cancel several at once. **Timeline** shows the same queries as bars, one lane per session.
- **Inspector**: click a row to see its timing, memory, errors, query text, engine plan, and generated SQL beside the list. For a query that ran on a cluster, **Stages** draws its stages from the tables they read to the result, with the data moved between them, the median and slowest task time, and the stage with the slowest task marked. The URL (`#/q/<query id>`) links to it.
- **Editor**: **New query** (or `e`) opens a Wvlet editor below the list. Runs show up in the list, and their results appear next to the editor. The editor's runs share a session id per browser tab, so a `use` statement affects only that tab. A query that ends in a `group by` shows its keys and a sample of each column, such as `arbitrary(price)`, as `wvlet run` does; `save to`, `test`, and API clients get [the rows of each group](../syntax/aggregation.md#group-by-without-agg).

With `--auth-token`, `--api-keys`, or `--oidc-issuer`, the UI asks you to sign in. A server with `--oidc-client-id` shows **Sign in with** your identity provider: the provider signs you in and returns to the page you were on, and the UI renews the session before it expires, usually without a prompt. **Use a token** (and servers without a client id) asks for the server token or your API key instead. Either is kept until the browser tab closes; the rail shows who you are, with **Sign out**. Register the UI's address (e.g. `https://wvlet.example.com/`) as a redirect URI of the public client ([Signing in](./remote-server.md#signing-in)). Users other than admins see only their own queries, and the flow and file views need an admin.

## Usage

```bash
$ wvlet server --help
usage: server
  Start the wvlet server and its web UI

[global options]
 -h, --help             Display help message
 --debug                Enable debug log
 -l [LOGLEVEL]          log level
 -L [LOGLEVELPATTERNS]  log level for a class pattern
[options]
 -p, --port:[PORT]    Web UI server port. default:9090
 -w [WORKDIR]         Working directory
 --profile:[PROFILE]  Profile to use
 --catalog:[CATALOG]  Context database catalog to use
 --schema:[SCHEMA]    Context database schema to use
 --open               Open the web UI in a browser (macOS)
 --quit-immediately   Quit the server immediately after starting. Only for boot testing
 --tpch               Load small demo TPC-H tables (scale factor 0.01, or tpchScaleFactor)
 --auth-token:[AUTHTOKEN]  Require this bearer token on RPC requests
 --max-running-queries:[MAXRUNNINGQUERIES]  Queries running at once; others wait in the queue. default: half the CPUs
 --max-queued-queries:[MAXQUEUEDQUERIES]  Queries waiting to run; submissions past it are rejected. default:1000
 --max-query-memory:[MAXQUERYMEMORY]  Memory one wvlet-engine query may hold (e.g. 2GB) before it fails. default: no limit
 --memory-pool-size:[MEMORYPOOLSIZE]  Memory wvlet-engine queries may hold together (e.g. 8GB) before queued queries wait. default: 70% of the heap
 --low-memory-killer-delay:[LOWMEMORYKILLERDELAY]  How long wvlet-engine queries may stay over the memory pool size before the largest one fails (e.g. 10s, or off). default: 5s
 --allow-remote:[ALLOWREMOTE]  Let queries read remote files under this prefix (e.g. s3://bucket/sales/ or https://data.example.com/). Repeatable. default: none
 --duckdb-external-access       Let queries on DuckDB connectors open local and remote files, attach databases, and load extensions, with the server's access. default: off
 --allow-driver-install  Let queries install a missing JDBC driver (duckdb, snowflake) on first use. default: off
 --access-policy:[ACCESSPOLICY]  Check each query against the grants in this access policy file (access.json). default: none, every query may touch everything
```

`wvlet ui` was removed; use `wvlet server --open`.

## Shortcut Keys

In Queries:

- `j` / `k` (or arrow keys): select the next or previous query
- `Enter`: open the selected query in the editor
- `x`: check the selected query
- `c` `c`: cancel the selected query (press twice)
- `/`: search the query text
- `e`: show or hide the editor
- `v`: switch between the list and the timeline
- `Space`: pause or resume live updates
- `Esc`: close the inspector, or clear the checked queries

In the editor:

- `⌘-enter` (`ctrl-enter` on Windows and Linux): run the selected text, or the whole editor when nothing is selected
- `⌘-shift-enter` (`ctrl-shift-enter`): run the statement at the cursor

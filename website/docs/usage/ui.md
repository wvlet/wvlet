---
sidebar_label: Web UI (wvlet server)
---

# Web UI (wvlet server)

`wvlet server` starts the wvlet server, which runs queries for [remote clients](remote-server.md) and serves a web UI on `http://localhost:9090` for writing and running Wvlet queries. Add `--open` to open it in a browser (macOS). The server's [monitoring API](remote-server.md#monitoring-api) lists running, queued, and recent queries with their plans and memory, and reports the server's load.

To start it with a sample TPC-H dataset, add `--tpch`. It sets `prepareTPCH` on the profile's connector: the in-process engine generates the tables in memory (see [TPC-H tables](../engines/wvlet-engine-sample-data.md)), and a DuckDB profile runs DuckDB's `dbgen`:

```bash
$ wvlet server --tpch --open
```

![Web UI](./wvlet-ui-screenshot.png)

## Views

A rail on the left names four jobs, each a question you bring to the server, then the raw lists they drill down to. A live strip on top shows query slots, engine memory, busy engine threads, the queue, and heap. Every view refreshes once a second.

- **Pulse** (the landing page): the last hour in one sentence, trends of queries per minute, running queries, engine memory, and failures, and the cards that need a person, most urgent first. A card says what happened with numbers and carries its actions (open, cancel, resume, open in Explore, dismiss). Cards come from rules over the server's state: failed queries (one card per signature) and flow runs, queries and flow runs far slower than usual, queries waiting long for a slot, a full memory pool, and low-memory kills. **Workload by client** groups the last hour's queries by client session.
- **Flows**: every [flow](../syntax/flow.md) of the work folder as a horizontal lane, from the tables it reads to its output stages. Stages take the color of the latest run; dashed edges are `depends on`. Each lane shows the latest run time against the flow's usual band and a strip of recent runs, and each stage its own run time against its usual band. Edges get thicker with the rows they carry (log scale), and an edge into a running stage shows `rows/s in`: the input's rows over the stage's time so far, an average rather than a live rate. Click a lane for its recent runs (resume or cancel the latest), or a stage for its state, attempts, start, duration, rows, error, and recent runs. A stage's time includes retries and `wait until` polling. Rows are counted on DuckDB, Snowflake, and the Wvlet engine, except for stages that save to their own target; an activity stage counts its items on every engine. Runs recorded by older versions have no stage times or rows. Flow files that do not compile are listed at the top.
- **Agents**: one row per client session (an agent, the CLI, an SDK, or an Explore tab) with its share of run time. For the selected client: a timeline of its last hour, one row per plan signature, and a table of its signatures with their usual run times. Signatures mask literals, so a thousand lookups that differ only in an id read as one row.
- **Explore**: a notebook of Wvlet and text cells run on the server. Cells underline compile errors as you type, and complete and describe the tables and columns of the server's catalog. The catalog on the left lists the session's tables: click a table to preview its first 100 rows in a panel at the bottom of the window, over the cells (**Open as cell** keeps the preview as a cell; Esc closes it), unfold a table for its columns, or click a column or **Insert** to put a name into the cell you typed in last. ⌘-enter runs a cell; its result has **Result**, **SQL**, and **Plan** tabs and **Copy TSV**. **Open in Explore** on a Pulse card or a signature adds that query as a cell that keeps where it came from. Cells are saved in the browser.
- Query text in Pulse, Agents, and Queries is colored like the editor.
- **Queries** and **Flow runs**: the full query list (with the inspector, timeline, and editor described below) and the recorded flow runs.

### Usual run times

Run-time bars compare a run with earlier runs of the same plan signature (queries), flow, or stage (its successes among the flow's last 12 runs): the shaded band is the median ± MAD (median absolute deviation) and the tick is the median. Green is within 1 MAD, amber 1 to 3 MADs slower, red more than 3 MADs slower or failed, and a striped bar is still running (a running stage's bar in Flows turns amber or red as soon as it is past its band). Median and MAD ignore a single outlier run, unlike mean and standard deviation. A band needs at least 3 earlier runs, and query history covers the kept queries only (the last hour, up to 1000 finished queries).

## Queries

- **Query list**: newest first, with filter chips counted per status, session, and profile, and a search over the query text. Each row shows its status, query, id, session, age, a time bar (amber: queued, then running), and a memory bar relative to the largest query in view. Hover a row to cancel it, open it in the editor, or copy its id; check rows to cancel several at once. **Timeline** shows the same queries as bars, one lane per session.
- **Inspector**: click a row to see its timing, memory, errors, query text, engine plan, and generated SQL beside the list. The URL (`#/q/<query id>`) links to it.
- **Editor**: **New query** (or `e`) opens a Wvlet editor below the list. Runs show up in the list, and their results appear next to the editor. The editor's runs share a session id per browser tab, so a `use` statement affects only that tab.

With `--auth-token`, the UI asks for the token once and keeps it until the browser tab closes.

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
 --allow-driver-install  Let queries install a missing JDBC driver (duckdb, snowflake) on first use. default: off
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

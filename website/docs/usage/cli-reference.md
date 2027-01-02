---
id: cli-reference
title: CLI Reference
sidebar_label: CLI Reference
---

# CLI Reference

This page lists every `wvlet` command and option.

`wvlet` is the single command of every distribution (npm, Homebrew, and the release packages). `wv` opens the [interactive shell](repl.md). `wvlet` without a command, or a group such as `wvlet server job` without one of its commands, prints its help. *Not released yet: newer than 2027.1.0 (the help; in 2027.1.0, `wvlet` opens the shell on a terminal).* Commands marked *JVM CLI* need the [Homebrew or release-package `wvlet`](install.md#homebrew-recommended); the npm `wvlet` doesn't have them yet.

## Global Options

These options can be used with any command:

```bash
wvlet [global options] <command> [command options]
```

| Option | Description |
|--------|-------------|
| `-h, --help` | Display help message |
| `--version` | Display version |
| `--debug` | Enable debug logging |
| `-l, --loglevel <level>` | Set log level (error, warn, info, debug, trace) |
| `-L <pattern>=<level>` | Set log level for specific class patterns |

An option or argument that a command doesn't take is an error, and the command doesn't run.

The usage lines below name the options of each command. `[options]` stands for the options in the table of its section, and a name such as `[query options]` for one of these tables, which several commands share.

### Query options

`compile` and `run` take the query as an argument or from a file, with these options:

| Option | Description |
|--------|-------------|
| `-w <folder>` | Working folder (default: current folder) |
| `-f, --file <path>` | Read the query from a file |
| `-t, --target <engine>` | Engine: `wvlet` (the in-process [wvlet engine](../engines/wvlet-engine.md), default for `run` without `--profile`), `duckdb` (default dialect for `compile`), `trino`, `snowflake`, ... An unknown name is an error |
| `-p, --profile <name>` | Use a connection profile from `~/.wvlet/profiles.json`. A name that isn't there is an error |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--strict` | Fail compilation on typing errors and on columns that the input is known not to have |
| `--var <name>=<value>` | Set a [variable](../syntax/model-pipelines.md#variables) of `wvlet.json` for this command. Repeat it for more |

### Script function options

`run`, `repl`, and `build` run [script functions](../syntax/user-defined-functions.md#script-functions) with these options:

| Option | Description |
|--------|-------------|
| `--allow-udf-dir <dir>` | Run script functions whose files are in this folder (after symlinks). Repeatable (default: none) |
| `--udf-env <NAME>` | Pass this environment variable to script functions, which otherwise see only `PATH` and `LANG`. Repeatable |
| `--udf-launcher "<command>"` | Run script functions under this command, such as an OS sandbox (`bwrap ...`, `sandbox-exec ...`), split at spaces |

### Server connection options

`deploy`, `project`, `job`, `queue`, `token`, `usage`, `login`, `logout`, and `whoami` talk to a [wvlet server](./remote-server.md). They use the first of these that is there:

1. The URL of `--server`
2. The wvlet server of the profile that `-p` names
3. The URL in the environment variable `WVLET_SERVER_URL`
4. The server of your last [`wvlet server login`](#wvlet-server-login), until you sign out of it
5. `http://localhost:9090`, where `wvlet server start` listens by default

Without `--server`, a command prints the server that it uses to standard error. *Not released yet: newer than 2027.1.0 (3 to 5; 2027.1.0 needs `--server` or `-p`).*

`WVLET_SERVER_TOKEN` is sent only to a server of `--server` or `WVLET_SERVER_URL`. Otherwise, and when it isn't set, commands send the token of the profile or of your sign-in to that server.

| Option | Description |
|--------|-------------|
| `--server <url>` | The URL of the wvlet server (default: see above) |
| `-p, --profile <name>` | Without `--server`: a profile whose connector is a wvlet server (`"type": "wvlet"` with `host`, `port`, and `token`) |
| `-w <folder>` | Project folder (default `.`: the nearest folder at or above the current folder that holds a `wvlet.json`). `wvlet server deploy` uploads it, and `wvlet server project` reads the project's name there |

### Faster `run`, `build`, and `init` {#native-commands}

The Homebrew `wvlet` and the release packages for a platform include a native binary, which starts at once instead of starting a Java runtime. `wvlet run`, `wvlet build`, and `wvlet init` use it by themselves when your project needs nothing that only the Java runtime has. They run on the Java runtime, as every other command does, when one of these applies:

- The profile connects to Trino, DuckDB, Snowflake, or another system, or reads a remote location such as `s3://`.
- `wvlet run` is given statements that write, such as `save to`.
- A query reads the generated `tpch` or `tpcds` tables, or has a regular expression with lookaround, back references, or other syntax that only Java supports.
- The project uses script functions, the GPU plugin, `--run-store`, or a model with an `engine` or a `timeout`.
- The tables and files of the project are larger than 256 MB. The Java runtime builds independent models in parallel.
- `JAVA_OPTS` or `JVM_OPTS` is set.
- The binary can't start: on Linux it needs glibc 2.35 or later and libcurl.

The results are the same either way. To see which one runs, set `WVLET_NATIVE=debug`; to always use the Java runtime, set `WVLET_NATIVE=off`:

```bash
WVLET_NATIVE=debug wvlet build
```

## Query commands

### `wvlet run`

Run Wvlet queries and display results.

```bash title="Usage"
wvlet run [query options] [options] [script function options] [<query>]
```

Besides these options, it takes the [query options](#query-options) and, for script functions, the [script function options](#script-function-options).

**Options:**

| Option | Description |
|--------|-------------|
| `--format <type>` | Output format: `box` (default, the first 40 rows; on the wvlet engine, results of more than 10,000 rows are not counted to the end) or `csv` (every row of the last result) |
| `--host <name>`, `--port <port>`, `--user <name>`, `--https`, `--no-https` | Connect to a Trino coordinator, or with `-t wvlet` to a remote [wvlet server](remote-server.md). The connection uses HTTPS unless you pass `--no-https` or the profile sets `"useHttps": false`. A wvlet server on the same machine uses HTTP unless you pass `--https`. The port is 443 by default, and without HTTPS 8080 for Trino and 9090 for a wvlet server. `--user` is for Trino. Passwords and tokens come from the profile only. A wvlet server runs the query with its own catalogs, so `--catalog`, `--schema`, and `--var` are errors with it |
| `--inline` | Run every model from its definition instead of [reading the tables of `wvlet build`](../syntax/model-pipelines.md#query-built-models) |
| `--timeout <time>` | Stop the run after `500ms`, `30s`, `5m`, or `1h`, and exit with status 1 and an error that names the timeout (default: no timeout). It covers compiling and every statement of the run. On the npm `wvlet`, a DuckDB statement is not stopped midway |
| `-q, --queue <name>`, `--client-tag <tag>` | With `-t wvlet`: the server [queue](./remote-server.md#queues) to wait in, if the server's rules allow it, and a tag its rules can match |

A failed `test` assertion makes `wvlet run` exit with status 1 after printing all results. A failed statement stops the run with status 1 and prints only the error.

**Examples:**

```bash
# Run inline query
wvlet run "from users select count(*)"

# Run from file
wvlet run -f queries/report.wv

# Print the result as CSV
wvlet run -f query.wv --format csv
```

#### Script functions

`--allow-udf-dir` lets a query call [script functions](../syntax/user-defined-functions.md#script-functions), executable files declared with `def f(...): T = native '<path>'`:

```bash
wvlet run -f reviews.wv --allow-udf-dir udf --udf-env MODEL_DIR
```

Scripts see only `PATH` and `LANG` unless `--udf-env` passes a variable, and run under `--udf-launcher` when given. See [UDF security](../syntax/udf-security.md) for the limits, the audit log, and sandboxing. `wvlet server start` runs none.

### `wvlet compile`

Check the `.wv` files of a folder, or print the SQL of a query. Neither runs a query.

```bash title="Usage"
wvlet compile [query options] [<query>]
```

It takes the [query options](#query-options).

#### Check every query of a folder

*Not released yet: newer than 2027.1.0 (`wvlet compile` without a query).*

Without a query, `wvlet compile` checks every `.wv` file in the working folder and below. It lists the errors of all files, and exits with 1 if there are any:

```bash
wvlet compile              # the current folder
wvlet compile -w queries   # another folder
```

```text
[COLUMN_NOT_FOUND] Column not found: emial (available: id, email, age)
  --> reports/emails.wv:2:8
   |
 2 | select emial, id
   |        ^

Not checked: no file here defines these tables, which may exist in your database
  orders (reports/orders.wv:1)

Checked 3 .wv files: 1 error in 1 file
```

- It finds syntax errors, wrong types, and columns that a table, model, or data file doesn't have.
- It connects to no database, so it doesn't know the columns of a table that only your database has, and lists it as not checked. To check queries on such tables, [import the catalog](catalog-import.md).
- When an error may come from a mistake in another file, a `note` names that file.
- The files are checked as one project for the DuckDB dialect, or for the engine of `-t` or `-p`. What only the SQL of an engine lacks shows up in `wvlet compile -f`.
- It leaves out `.sql` files, folders named `spec` or `target`, hidden folders, `node_modules`, and folders with a `wvlet.json` of their own. To check one of those folders, name it with `-w`.

#### Print the SQL of a query

```bash
# Compile inline query
wvlet compile "from users select * limit 10"

# Compile from file
wvlet compile -f queries/analysis.wv

# Compile for specific target
wvlet compile -f query.wv --target trino
```

#### Syntax errors

A syntax error shows the line of the mistake and marks its place. A bracket that is never closed is marked where it opens. A `hint` says what to write. A file with mistakes in several statements shows up to five of them.

```text
[SYNTAX_ERROR] Missing ')' to close the arguments of count
  --> query.wv:1:20
   |
 1 | from t select count(a
   |                    ^ opened here
   = hint: add ')' after a
```

### `wvlet convert`

*Not released yet: newer than 2027.1.0 (the name; 2027.1.0 has `to_wvlet`).*

Rewrite a SQL query in Wvlet's flow style, and print it. It reads nothing but the SQL, so errors in the `.wv` files of the folder don't matter. See [Coming from SQL](../syntax/coming-from-sql.md).

```bash title="Usage"
wvlet convert [options] [<sql>]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-f, --file <path>` | Read the SQL from a file |
| `-w <folder>` | Folder of a relative `--file` (default: current folder) |
| `-t, --target <engine>` | The engine that the SQL is written for: `duckdb` (default), `trino`, `snowflake`, `hive`, ... |
| `-p, --profile <name>` | Without `-t`, take the engine of this profile in `~/.wvlet/profiles.json` |

```bash
wvlet convert "select status, count(*) as n from orders group by status"
wvlet convert -t trino -f regions.sql
```

### `wvlet repl`

Open the [interactive shell](repl.md). [`wv`](#wv) is the short form, with the same options.

```bash title="Usage"
wvlet repl [options] [script function options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-c <command>` | Run a command and exit. Repeatable |
| `-f, --file <path>` | Run the commands in a file and exit |
| `-w <folder>` | Working folder (default: current folder) |
| `-p, --profile <name>` | Use a connection profile from `~/.wvlet/profiles.json` |
| `-t, --target <engine>` | Without a profile, the engine: `wvlet` (default), `duckdb`, ... |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--timeout <time>` | Stop each query after `500ms`, `30s`, `5m`, or `1h` (default: no timeout) |
| `--inline` | Run every model from its definition instead of [reading the tables of `wvlet build`](../syntax/model-pipelines.md#query-built-models), as `wvlet run` does with this option |

With `-c` or `-f`, a failed statement, `test`, or shell command doesn't stop the commands after it, and the REPL then exits with status 1.

It also takes the [script function options](#script-function-options).

## Project commands

### `wvlet init`

Create a small project that `wvlet build` builds as is: raw data as a CSV file, two models with keys, a data test, and a README with the next commands. It needs no profile and no network. See [Model Pipelines](../syntax/model-pipelines.md#start-a-project).

```bash title="Usage"
wvlet init <folder>
```

```bash
wvlet init shop
```

The folder must be new or empty, apart from a `.git` folder. `wvlet init .` fills the current folder.

### `wvlet build`

Build materialized models in dependency order. The npm `wvlet` and the [native binary](#native-commands) build one model at a time; see [Model Pipelines](../syntax/model-pipelines.md) for what only the JVM CLI does.

```bash title="Usage"
wvlet build [options] [script function options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-w <folder>` | Project folder with .wv files (default `.`: the nearest folder at or above the current folder that holds a [`wvlet.json`](../syntax/model-pipelines.md#projects), else the current folder) |
| `-s, --select <selectors>` | Models to build, comma-separated: `m`, `m+` (with downstream), `+m` (with upstream) |
| `--dry-run` | Build nothing, and show [what a build would change](../syntax/model-pipelines.md#preview): models, columns, and the models and tests that break |
| `--sql` | With `--dry-run`, also print the SQL of each model |
| `--rows` | With `--dry-run`, also run the query of each model that is already built, and show the rows that differ from its table |
| `--full-refresh` | Rebuild [incremental models](../syntax/model-pipelines.md#incremental-models) fully, even when their sources are unchanged |
| `--skip-tests` | Build without running the models' [data tests](../syntax/model-pipelines.md#data-tests) |
| `--var <name>=<value>` | Set a [variable](../syntax/model-pipelines.md#variables) of `wvlet.json` for this command. Repeat it for more |
| `-p, --profile <name>` | Profile to use |
| `-t, --target <engine>` | Engine to use without a profile: `wvlet` (default), `duckdb`, ... |
| `--catalog <name>`, `--schema <name>` | Context catalog and schema; override `target` of `wvlet.json` |
| `--run-store <type>` | *JVM CLI.* Store of run records: `file` (default), `sqlite`, `postgres`, or `lstore` (an object store, at `WVLET_FLOW_STORE_URL`); see [Run stores](../syntax/flow.md#run-stores) |

**Examples:**

```bash
# Build every materialized model
wvlet build

# Build a model and everything downstream of it
wvlet build -s stg_orders+
```

When it ends, it prints the table, rows, and time of each model, and a total. Under each [failed data test](../syntax/model-pipelines.md#data-tests) is a command that shows all its failing rows.

### `wvlet model extract`

Read query files and propose shared models for the scans, joins, and aggregations that several of them repeat, with each query rewritten to read its model. See [Extract models from your queries](../syntax/model-pipelines.md#extracting-models).

```bash title="Usage"
wvlet model extract [options] <file or folder>...
```

It reads `.wv` and `.sql` files.

| Option | Description |
|--------|-------------|
| `-o, --output <folder>` | Write each model to `<model>.wv` and each rewritten query to `<query>.wv`. The folder must be empty or missing. Input files are never changed |
| `--force` | Write into a non-empty folder, overwriting the files the command writes |
| `--verify` | Run each original query and its rewrite and compare their rows; exits with an error when any differ |
| `-p, --profile <name>`, `-t, --target <engine>` | Where `--verify` runs the queries: a DuckDB or Trino profile. DuckDB by default |

### `wvlet flow`

Run and manage the [flows](../syntax/flow.md) defined in the working folder.

```bash title="Usage"
wvlet flow run [flow options] <flow>
wvlet flow list [flow options]
wvlet flow show [flow options] <flow>
wvlet flow session list [flow options]
wvlet flow session show [flow options] <run_id>
wvlet flow session cancel [flow options] <run_id>
wvlet flow session resume [flow options] <run_id>
wvlet flow session clean [flow options] [--stale]
wvlet flow scheduler [flow options] [--once] [--catchup] [--reload-interval <seconds>] [--retention <time>]
wvlet flow backfill [flow options] <flow> --from <date> [--to <date>]
```

| Subcommand | Description |
|--------|-------------|
| `run <flow>` | Run a flow and print the state of each stage. Pass arguments as in `"my_flow(segment = 'a')"` |
| `list`, `show <flow>` | List the flows, or show the plan of one |
| `session list`, `session show <run_id>` | List past and current runs, or show the stages of one |
| `session cancel`, `resume`, `clean` | *JVM CLI.* [Stop, resume, or delete runs](../syntax/flow.md#watch-and-manage-runs). With `--stale`, `clean` also deletes the runs of crashed processes, which still count as running |
| `scheduler` | *JVM CLI.* Run flows on their [cron schedules](../syntax/flow.md#flow-scheduling). `--once` starts the flows of the current minute and exits. `--catchup` starts the flows whose last scheduled time was missed. `--reload-interval <seconds>` is how often it looks for changed `.wv` files (default: 5, and 0 turns it off). `--retention <time>` deletes finished runs older than this, such as `7d`, `12h`, or `30m` |
| `backfill <flow>` | *JVM CLI.* Run a scheduled flow for [each past window](../syntax/flow.md#backfill) from `--from <date>` to `--to <date>` (default: now), both inclusive. A date is `2026-07-01` or `2026-07-01T06:00` |

#### Flow options

| Option | Description |
|--------|-------------|
| `-w <folder>` | Folder with the `.wv` files (default `.`: the nearest folder at or above the current folder that holds a [`wvlet.json`](../syntax/model-pipelines.md#projects), else the current folder) |
| `-p, --profile <name>` | Profile to use |
| `-t, --target <engine>` | Engine to use without a profile: `wvlet` (default), `duckdb`, ... |
| `--catalog <name>`, `--schema <name>` | Context catalog and schema; override `target` of `wvlet.json` |
| `--run-store <type>` | *JVM CLI.* Store of run records: `file` (default), `sqlite`, `postgres`, or `lstore`; see [Run stores](../syntax/flow.md#run-stores) |

See [Run a flow](../syntax/flow.md#wvlet-flow-cli) for examples, and [Flows on the npm wvlet](../syntax/flow.md#npm-and-native) for what the npm `wvlet` does differently.

## Data commands

### `wvlet catalog import`

*JVM CLI.* Import database table schemas as Wvlet type definitions, and engine functions as Wvlet
function definitions, for offline query validation.
See [Importing Database Catalogs](./catalog-import.md).

```bash title="Usage"
wvlet catalog import [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-w <folder>` | Working folder, which `--path` is relative to (default: current folder) |
| `-p, --profile <name>` | Profile to connect with |
| `--catalog <name>` | Catalog to import (default: profile catalog) |
| `--schema <name>` | Import only the specified schema |
| `--path <folder>` | Output folder (default: `catalog`) |
| `--no-functions` | Skip importing engine functions |

**Examples:**

```bash
# Import all schemas of the profile's catalog
wvlet catalog import --profile production

# Import a single schema
wvlet catalog import --profile production --schema sales
```

### `wvlet catalog diff`

*JVM CLI.* Compare the `table` declarations of a project with the connected database, and print a `reshape` block for each table that differs. It exits with a non-zero status when tables differ or a `.wv` file has a syntax error, and with `--apply` when they still do after the changes. See [Detecting schema drift](./catalog-import.md#detecting-schema-drift).

```bash title="Usage"
wvlet catalog diff [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-w <folder>` | Folder with the declarations (default: current folder) |
| `-p, --profile <name>` | Profile to connect with |
| `--catalog <name>` | Catalog to check (default: profile catalog) |
| `--schema <name>` | Schema of the declarations that name none (default: profile schema) |
| `--apply` | [Run the printed `reshape` blocks](./catalog-import.md#applying-the-migrations) against the database. `exclude` drops columns with their data |

### `wvlet store`

Look after a database of [Wvlet's own storage](../engines/wvlet-engine-lstore.md), or read its changes, in every CLI. `<database>` is its folder, or its `s3://`, `gs://`, or `az://` URI.

*Not released yet: newer than 2027.1.0 (the group; in 2027.1.0, `changes` is a top-level command, `catalog compact-catalog` is `compact`, and the others are in `wvlet catalog`).*

#### Store options {#store-options}

For an `s3://` database, `--aws-profile <name>` names an AWS profile: the one in `~/.aws/config` (SSO profiles too), as `with profile:` does in a query. Without it, the AWS environment and default profile are used. `wvlet workspace` takes it too.

| Option | Description |
|--------|-------------|
| `--aws-profile <name>` | The AWS profile of an `s3://` database |

```bash
wvlet store check s3://my-bucket/warehouse/prod --aws-profile analytics
```

### `wvlet store compact`

Compact the log of a database at its latest version: move the entries of the data files written since the last compaction into a root, and print the root's version, the tables it rewrote, and the rows of `system.roots`. It changes no query result and no data file, and it is the same as `call compact_catalog()` in a query. See [L-Store](../engines/wvlet-engine-lstore.md#compaction).

```bash title="Usage"
wvlet store compact [store options] <database>
```

```bash
wvlet store compact data/prod
```

### `wvlet store rewrite-files`

Merge the small data files (under 32 MB) of a table, or of every table when none is given, into larger ones, sorted by the table's `rewrite.sort_by` property when it has one, and print each table's files and bytes before and after. It commits a new version, and it is the same as `call rewrite_files()` in a query. See [L-Store](../engines/wvlet-engine-lstore.md#rewrite-files).

```bash title="Usage"
wvlet store rewrite-files [store options] <database> [<table>]
```

```bash
wvlet store rewrite-files data/prod events
```

### `wvlet store export-iceberg`

Write a read-only Iceberg view of a table, at `--at <version>` (default: the latest), under `iceberg/<table>/` in the database, pointing at the table's data files, and print where it is. DuckDB (`iceberg_scan`), Trino, Spark, and Snowflake can then read the table. It is the same as `call export_iceberg()` in a query. See [L-Store](../engines/wvlet-engine-lstore.md#iceberg-export).

```bash title="Usage"
wvlet store export-iceberg [store options] [--at <version>] <database> <table>
```

```bash
wvlet store export-iceberg data/prod orders
wvlet store export-iceberg data/prod orders --at 120
```

### `wvlet store changes`

Print a table's row changes after version `--from`, up to `--to` (default: the latest), as JSON lines: one line per changed row, with the table's columns and `_change`, `_version`, `_tx_ordinal`, `_tx_id`, `_author`, and `_time`. It runs `from changes(<table>, from: <v>)` on the database, so the rows are the ones that query returns. A table outside schema `main` is `sales.orders`. `--aws-profile` names the AWS profile of an `s3://` database. See [L-Store](../engines/wvlet-engine-lstore.md#row-changes).

```bash title="Usage"
wvlet store changes [store options] <database> <table> --from <version> [--to <version>] \
  [--format <format>] [--sink <uri>]
wvlet store changes [store options] <database> <table> --subscription <name> [--follow] \
  [--format <format>] [--sink <uri>]
```

```bash
wvlet store changes data/prod orders --from 120
wvlet store changes data/prod orders --from 120 --to 130 > changes.jsonl
```

A line looks like this:

```json
{"id":3,"v":"c","_change":"insert","_version":121,"_tx_ordinal":0,"_tx_id":"01m9w16hf5w9j6fw8g73pzvj61","_author":"wvlet","_time":"2026-12-15 05:00:58.755+00"}
```

With `--subscription <name>` instead of `--from`, it reads after the [subscription](../engines/wvlet-engine-lstore.md#subscriptions)'s version up to the latest one, then advances the subscription to that version. It advances only after it has written the lines, so a consumer that stops in between gets the same changes again on its next run (at least once). `--follow` keeps running: it checks the end of the log every second, without listing the database's files, and writes and advances again whenever a new version changes the table. The subscription must follow this table alone (`create subscription etl on orders`), since advancing it would skip the changes of its other tables.

```bash
wvlet store changes data/prod orders --subscription etl --follow | my-sink
```

`--format debezium` writes [Debezium](https://debezium.io/)-style envelopes instead, which Kafka Connect sinks and other CDC consumers read: one line per change, with `op` `c` (insert), `d` (delete), or `u` (an update, when `changes` pairs a deleted and an inserted row by key), the row's columns in `before` and `after` (null on the side that has none), `source` naming the database, table, version, transaction, and author, and `ts_ms`, the commit time in milliseconds. `--format jsonl`, the flat lines above, is the default.

`--sink <uri>` sends the changes somewhere other than standard output, one transaction at a time, and with `--subscription` advances it only after the sink accepted everything up to the version it read, so delivery is at least once:

- `--sink https://example.com/hook` POSTs each transaction's lines as `application/x-ndjson`. The client retries connection failures and 5xx answers; another non-2xx answer fails the command and leaves the subscription where it was. It works on the JVM and native CLIs.

- `--sink kafka://<host:port>[,<host:port>...]/<topic>` sends one record per line to a Kafka topic, keyed by the table name so that one partition keeps the table's changes in commit order. It writes Debezium envelopes unless `--format jsonl` is given. The producer is idempotent and waits for every replica's acknowledgement (`acks=all`) before the subscription moves. Query parameters set producer properties (`?client.id=etl&security.protocol=SSL`), and `config=<file>` reads more from a properties file, so credentials stay off the command line. Records are uncompressed or gzip-compressed. It needs the JVM CLI.

```bash
wvlet store changes data/prod orders --subscription etl --follow --sink https://example.com/hook
wvlet store changes data/prod orders --subscription etl --follow --sink kafka://broker1:9092,broker2:9092/cdc.orders
```

```json
{"before":{"id":1,"v":"a"},"after":{"id":1,"v":"z"},"op":"u","source":{"db":"data/prod","table":"orders","version":121,"tx_ordinal":0,"tx_id":"01m9w16hf5w9j6fw8g73pzvj61","author":"wvlet","ts_ms":1797310858755},"ts_ms":1797310858755}
```

### `wvlet store check`

Check a database: the log's checksums and versions, every data file and partition set its versions name (each exists, with the size and checksum the catalog records), and each root, on every branch. It prints the latest version and state hash of each branch and any issues, and fails when it finds one. It only reads, and it is the same as `call check()` in a query. See [L-Store](../engines/wvlet-engine-lstore.md#check).

```bash title="Usage"
wvlet store check [store options] <database>
```

```bash
wvlet store check data/prod
```

### `wvlet store expire`

Expire the versions of a database that its retention policy no longer keeps (7 days by default, set with `call set_retention(...)`), delete the data files and partition sets that no retained version reads and the garbage older than 3 days, and print the oldest readable version and, per table, the versions expired and the files and bytes deleted. It is the same as `call expire()` in a query, and works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#retention-and-expiry).

```bash title="Usage"
wvlet store expire [store options] <database>
```

```bash
wvlet store expire data/prod
```

### `wvlet store remove-orphans`

Remove the garbage of a database that is older than 3 days: data files and partition sets no version names (left by failed or discarded writes), temporary files of killed processes in a local database, stale staged changes of transaction blocks, the logs and roots of dropped branches, superseded roots, old retention records, and Iceberg export metadata that no current export names. It prints the files and bytes deleted, the staged changes discarded, and the dropped branches removed. `wvlet store expire` does this too; this command skips expiring versions. It is the same as `call remove_orphans()` in a query, and works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#garbage-collection).

```bash title="Usage"
wvlet store remove-orphans [store options] <database>
```

```bash
wvlet store remove-orphans data/prod
```

### `wvlet workspace`

Read and change the files of a [workspace](../engines/wvlet-engine-lstore.md#workspaces) from a shell. Each command takes the database folder (or its `s3://`, `gs://`, or `az://` URI) and the workspace's name (`sales.docs` outside schema `main`), and `--aws-profile` names the AWS profile of an `s3://` database. They work on every CLI (JVM, npm, and native).

```bash title="Usage"
wvlet workspace create [store options] <database> <workspace> [--template <name>] [--if-not-exists]
wvlet workspace put [store options] <database> <workspace> <source> [--to <path>] [-m <message>]
wvlet workspace ls [store options] <database> <workspace> [<glob>] [--at <version>]
wvlet workspace get [store options] <database> <workspace> <path> [--at <version>] [-o <file>]
wvlet workspace rm [store options] <database> <workspace> <path>... [-m <message>]
wvlet workspace log [store options] <database> <workspace> [--path <path>]
wvlet workspace blame [store options] <database> <workspace> [<glob>]
wvlet workspace diff [store options] <database> <workspace> --from <version> [--to <version>]
wvlet workspace repack [store options] <database> <workspace>
```

```bash
wvlet workspace put data/prod docs notes --to notes/ -m 'import notes'     # a local file, folder, or glob, as one commit
wvlet workspace put data/prod docs out/r.md --to reports/latest.md
wvlet workspace ls data/prod docs 'notes/'                     # files as JSON lines; --at <version> for an older one
wvlet workspace get data/prod docs notes/a.md                  # the bytes to standard output; -o <file> writes a file
wvlet workspace rm data/prod docs tmp/ old.md -m 'clean'       # files and folders (ending in /), as one commit
wvlet workspace log data/prod docs                             # the commits that changed it, newest first
wvlet workspace blame data/prod docs 'notes/*.md'              # each line with the commit that last changed it
wvlet workspace diff data/prod docs --from 120 [--to 130]      # the net path changes as JSON lines
wvlet workspace repack data/prod docs                          # move the live files of mostly dead packs into new ones
```

- `create` makes an empty workspace. `--template source` makes one whose `main` takes changes only by merges and keeps every version, and `--template cache` one that keeps only its latest version. With `--if-not-exists`, it does nothing when the workspace exists.
- `--at <version>` reads that version (default: the latest), and `diff` compares `--from` with `--to` (default: the latest).
- `-m, --message <text>` is the message of the commit, for the commands whose usage line has it.
- `get` writes to the file that `-o, --output <file>` names, else to standard output. `log` with `--path <path>` shows only the commits that changed this file or folder.
- `put` skips files whose content, mode, and metadata are unchanged and commits nothing when none changed. A folder's files and a glob's matches keep their paths below the folder (for a glob, the part before its first wildcard), under `--to` when it names a folder.
- `ls`, `log`, and `diff` print the rows of `from docs`, `show log in docs`, and `show diff in docs from version a`, as JSON lines.
- For the changes of each transaction, run `wvlet store changes data/prod docs --from 120`.

[Merge](../engines/wvlet-engine-lstore.md#merge) a branch's workspaces into `main`, or into the branch `--into` names:

```bash title="Usage"
wvlet workspace merge [store options] <database> <branch> [--into <branch>] [-m <message>] [--resolver <command>]
wvlet workspace merge-conflicts [store options] <database> [--into <branch>]
wvlet workspace merge-resolve [store options] <database> <workspace> <path> \
  (--ours|--theirs|--base|--file <file>) [--into <branch>] [--merge <id>]
wvlet workspace merge-resolve [store options] <database> --resolver <command> [--into <branch>]
wvlet workspace merge-abort [store options] <database> [<id>] [--into <branch>]
```

```bash
wvlet workspace merge data/prod dev -m 'take dev'              # one commit; fails with MERGE_CONFLICT when files conflict
wvlet workspace merge-conflicts data/prod                      # the conflicts of staged merges as JSON lines
wvlet workspace merge-resolve data/prod docs a.md --theirs     # or --ours, --base, --file <file>; the last one commits
wvlet workspace merge-abort data/prod                          # drop the staged merge
wvlet workspace merge data/prod dev --resolver 'sh resolve.sh' # settle conflicts with a command (JSON lines in and out)
wvlet workspace merge-resolve data/prod --resolver 'sh resolve.sh'  # run a resolver on a staged merge's open conflicts
```

`--into <branch>` is the branch the merge goes to (default: `main`). `merge-resolve` settles one path: `--ours` keeps the version of that branch, `--theirs` takes the one of the merged branch, `--base` goes back to the version both started from, and `--file <file>` takes a local file. `--merge <id>` picks a merge when several have the path. `--resolver <command>` settles conflicts with a [command](../engines/wvlet-engine-lstore.md#merge) instead.

[Revert or cherry-pick](../engines/wvlet-engine-lstore.md#revert) a changeset, a version or `<version>.<tx_ordinal>`, as a new commit on `main` or on `--into`:

```bash title="Usage"
wvlet workspace revert [store options] <database> <changeset> [--into <branch>] [-m <message>]
wvlet workspace cherry-pick [store options] <database> <changeset> [--from <branch>] [--into <branch>] [-m <message>]
wvlet workspace rebase [store options] <database> <branch> [--onto <branch>] [--as <branch>]
```

```bash
wvlet workspace revert data/prod 12 -m 'undo 12'               # conflicts stage as in a merge
wvlet workspace cherry-pick data/prod 30.1 --from dev          # transaction 1 of dev's version 30
wvlet workspace rebase data/prod dev --as dev2                  # replay dev onto main (--onto) as dev2; without --as, re-create dev
```

`cherry-pick` reads the changeset from the branch `--from` names (default: the branch it goes to). `rebase` replays the branch onto `--onto <branch>` (default: `main`), and `--as <branch>` puts the result on a new branch.

[Sync](../engines/wvlet-engine-lstore.md#git-sync) a workspace both ways with a branch of a git repository:

```bash title="Usage"
wvlet workspace sync [store options] <database> <workspace> --remote <url> [--branch <branch>] \
  [--allow-unrelated] [--every <time>] [--follow] [--via <git|api>] [--api-url <url>] \
  [--lfs-threshold <size>] [--lfs-url <url>]
```

```bash
wvlet workspace sync data/prod src --remote https://github.com/org/repo.git --every 5m
```

- `--remote <url>` is the git repository, and `--branch <branch>` its branch (default: `main`).
- `--allow-unrelated` merges a workspace and a repository that both have history of their own. Without it, the first round stops.
- `sync` runs one round and ends. `--every <time>` keeps running a round this often, such as `30s`, `5m`, or `1h`. `--follow` also runs one as soon as the workspace changes, and checks the repository every minute unless `--every` says otherwise.
- `--via <git|api>` picks how it reaches the repository: `git` uses the `git` command (JVM and native CLIs), and `api` GitHub's Git Database API with the token in `GITHUB_TOKEN`. By default, it is `git` when that is installed. `--api-url <url>` is the API's address (default: `https://api.github.com` for github.com, `https://<host>/api/v3` for GitHub Enterprise).
- `--lfs-threshold <size>` exports larger files as Git LFS pointers when `.gitattributes` tracks them (default: `50MB`), and `--lfs-url <url>` is the LFS server (default: `<remote>.git/info/lfs` on the host of an HTTPS or SSH remote).

To edit a workspace with ordinary tools, clone it into a folder and sync the folder with its branch, as with git. A commit goes straight to the branch, like a git commit followed by a push:

```bash title="Usage"
wvlet workspace clone [store options] <database> <workspace> [<folder>] [--branch <branch>] [--at <version>] [--lazy]
wvlet workspace fetch [store options] [<glob>...] [--dir <folder>]
wvlet workspace status [store options] [--dir <folder>]
wvlet workspace diff [store options] [--dir <folder>]
wvlet workspace commit [store options] -m <message> [--dir <folder>]
wvlet workspace pull [store options] [--dir <folder>]
wvlet workspace resolve [store options] <path>... [--theirs] [--dir <folder>]
wvlet workspace checkout [store options] <branch> [--dir <folder>]
wvlet workspace branch [store options] <name> [--dir <folder>]
wvlet workspace merge [store options] <branch> [-m <message>] [--dir <folder>]
wvlet workspace log [store options] [<path>] [--dir <folder>]
wvlet workspace blame [store options] [<path>] [--dir <folder>]
```

```bash
wvlet workspace clone data/prod docs notes-wc [--branch exp]  # the files, plus metadata in notes-wc/.wvlet/
                                          # --lazy: leave files of 256 KB or more out until fetched
wvlet workspace fetch ['models/**']       # download the files a lazy clone left out
cd notes-wc
wvlet workspace status                    # M, A, D per changed path against the cloned version; C for conflicts
wvlet workspace diff                      # a unified diff of the local changes
wvlet workspace commit -m 'Fix typos'     # one commit of every change
wvlet workspace pull                      # bring the branch's new commits in, merging text files by lines
wvlet workspace resolve a.md [--theirs]   # mark a conflict resolved (--theirs: take the branch's version)
wvlet workspace checkout exp              # switch the folder to another branch
wvlet workspace branch fix                # start branch fix at the folder's version and switch to it, keeping edits
wvlet workspace merge exp                 # merge branch exp into the folder's branch, then pull the result
wvlet workspace log [notes/]              # the branch's commits as JSON lines, or those that changed a path
                                          # (outside a folder: wvlet workspace log data/prod docs --path notes/)
wvlet workspace blame a.md                # each line of the branch's a.md with the commit that last changed it
```

A mount is a working copy that commits its edits as checkpoints until unmounted (JVM and native CLIs). See [mounts](../engines/wvlet-engine-lstore.md#mounts):

```bash title="Usage"
wvlet workspace mount [store options] <database> <workspace> <folder> \
  [--branch <branch>] [--fork <branch>|--at <version>|--snapshot <name>] \
  [--read-only] [--lazy] [--checkpoint <time>] [--resolver <command>]
wvlet workspace checkpoint [store options] [-m <message>] [--dir <folder>]
wvlet workspace unmount [--dir <folder>]
```

```bash
wvlet workspace mount data/prod docs /work/docs --fork agent_1
wvlet workspace checkpoint -m 'Draft done' --dir /work/docs   # commit now (directly when no mount runs)
wvlet workspace unmount --dir /work/docs                      # commit the last edits and stop the mount
```

- `clone` and `mount` follow `--branch <branch>` (default: `main`). `clone --at <version>` starts from an older version (default: the latest), and `--lazy` leaves files of 256 KB or more out until they are fetched.
- `mount --fork <branch>` creates this branch from `--branch` and follows it. `--at <version>` and `--snapshot <name>` mount one version, read-only. `--read-only` follows the branch without committing.
- `mount --checkpoint <time>` is how long the folder must be quiet before a checkpoint, such as `500ms`, `30s`, or `5m` (default: `30s`), or `manual`. `--resolver <command>` settles conflicting checkpoints with a merge resolver.

- `commit` fails if another writer changed one of your changed files after your folder's version. Run `pull`, then `commit` again. If other writers changed only other files, the commit succeeds, and their changes are written into the folder.
- `pull` takes each file that changed on one side only. If both sides changed a text file, `pull` merges it by lines. Where the changes overlap, it writes git-style conflict markers (`<<<<<<< ours`, `||||||| base`, `=======`, `>>>>>>> theirs`). If both sides changed a binary file, or one side deleted a file the other changed, `pull` keeps your version. Either way, the file is reported as a conflict. `commit` and `pull` refuse to run until you clear every conflict with `resolve`.
- A `.wvletignore` file at the folder's root keeps local files out of the workspace. It uses `.gitignore` syntax. Files the workspace already holds are never ignored. `.wvlet/` and `.git/` are always ignored, in any folder, and so is a path that could lead out of the folder, such as one that starts with a drive name (`C:`). A workspace refuses to `put` such a path.
- `merge` in a folder takes the folder's branch as the target. If files conflict, the merge stays staged on that branch, as `wvlet workspace merge` with `--into` does, and the folder is unchanged.
- `checkout` needs a folder without local changes. Each command finds its folder from the current directory, or from `--dir`. Paths given to `resolve` are relative to the folder's root, as `status` prints them.

## Server commands

### `wvlet server`

The commands of a [wvlet server](./remote-server.md): `start` and `worker` run one, and the others work with one that runs, with the [server connection options](#server-connection-options).

*Not released yet: newer than 2027.1.0 (the group; in 2027.1.0, `wvlet server` starts a server, `cluster worker` is the command for a worker, and the others are top-level commands, such as `deploy` and `job list`).*

### `wvlet server start`

*JVM CLI.* Start the wvlet server: it runs queries for remote clients and serves the [web UI](./ui.md). It needs JDK 25 or later, which Homebrew and the platform packages bundle.

```bash title="Usage"
wvlet server start [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `--port <port>` | Server port (default: 9090) |
| `-p, --profile <name>` | Profile whose connectors queries run on (default: the in-process Wvlet engine) |
| `-w <folder>` | Working folder of the server (default: current folder) |
| `--catalog <name>`, `--schema <name>` | Catalog and schema of queries that name none (default: those of the profile) |
| `--open` | Open the web UI in a browser (macOS) |
| `--tpch` | Load small demo TPC-H tables (scale factor 0.01, or the [`tpchScaleFactor`](../engines/wvlet-engine-sample-data.md#unqualified-table-names) of the profile's connector) |
| `--auth-token <token>` | Require this bearer token on RPC requests (or set `WVLET_SERVER_TOKEN`) |
| `--host <address>` | Address to listen on (default: `127.0.0.1`); other addresses need [users](./remote-server.md#users-and-sign-in) |
| `--allowed-host <name>` | Also answer requests for this host name, such as `wvlet.example.com`, which a proxy in front of the server passes on. `*.example.com` allows every name under it. Repeatable. By default, a server on `127.0.0.1` answers only `localhost` and loopback addresses, and others get `403 Host not allowed`. With another `--host`, it answers every name unless you set this option. Needs `WVLET_SERVER_TOKEN` or [users](./remote-server.md#users-and-sign-in) |
| `--max-running-queries <n>` | Queries running at once; others wait in the queue (default: half the CPUs) |
| `--max-query-memory <size>` | Memory one wvlet-engine query may hold, e.g. `2GB`, before it fails with `RESOURCE_EXHAUSTED` (default: the size of the memory pool) |
| `--memory-pool-size <size>` | Memory wvlet-engine queries may hold together before queued queries wait (default: 70% of the heap) |
| `--allow-remote <prefix>` | Let queries read remote files under this prefix, e.g. `s3://bucket/sales/` or `https://data.example.com/`. Repeatable (default: none). See [Remote files](./remote-server.md#remote-files) |
| `--duckdb-external-access` | Let queries on DuckDB connectors open local and remote files, attach databases, and load extensions, with the server's access (default: off). See [Remote files](./remote-server.md#remote-files) |
| `--allow-driver-install` | Let queries install a missing JDBC driver (DuckDB, Snowflake, Hive) on first use (default: off). See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) |
| `--cluster-port <port>` | Coordinate a cluster: [workers](../engines/wvlet-engine-cluster.md) join on this port with the token in `WVLET_CLUSTER_TOKEN` or in the file `WVLET_CLUSTER_TOKEN_FILE` names (default: no cluster) |
| `--cluster-workers <min>-<max>` | [Start and stop workers](../engines/wvlet-engine-cluster.md#let-the-server-start-the-workers) as queries need them, e.g. `0-4`, on this machine or with [`workers.jsonc`](#server-files) elsewhere (default: none, workers are started by hand) |

**Examples:**

```bash
# Start the server on the default port 9090
wvlet server start

# Start on a custom port and open the web UI
wvlet server start --port 9000 --open
```

#### Server files {#server-files}

The server reads its other settings from the folder `~/.wvlet/server/`, or `server/` in [`WVLET_HOME`](#environment-variables). The files have fixed names, and each is optional:

| File | What it holds |
|------|---------------|
| `server.jsonc` | The settings below |
| `api-keys.json` | The users' API keys, as SHA-256 hashes. See [Users and sign-in](./remote-server.md#users-and-sign-in) |
| `access.json` | What users may do. See [Access control](./remote-server.md#access-control) |
| `queues.jsonc` | Job queues with their limits, and the rules that choose one for each query. See [Queues](./remote-server.md#queues) |
| `machines.jsonc` | The machines and pools that run commands. See [Commands on machines](./remote-server.md#commands-on-machines) |
| `locations.jsonc` | Folders of remote files that users can be granted. See [Storage locations](./remote-server.md#storage-locations) |
| `databases.json` | Databases that every user with a grant sees by name. `create database` adds to it. See [Shared databases](./remote-server.md#shared-databases) |
| `workers.jsonc` | Where on [AWS ECS](../engines/wvlet-engine-cluster-deploy.md#aws-ecs) the workers of `clusterWorkers` start (default: as processes on the server's machine) |

With the folder, the server needs users or a token, unless `server.jsonc` says otherwise. See [Server settings](./remote-server.md#server-settings) for that and for examples.

These are the settings of `server.jsonc`. An option on the command line replaces its setting:

| Setting | Description |
|---------|-------------|
| `port`, `host`, `profile`, `catalog`, `schema`, `maxRunningQueries`, `maxQueryMemory`, `memoryPoolSize`, `duckdbExternalAccess`, `allowDriverInstall`, `clusterPort`, `clusterWorkers` | As the options above, with the same defaults. `duckdbExternalAccess` and `allowDriverInstall` are `true` or `false` |
| `allowedHosts`, `allowRemote` | Lists of what `--allowed-host` and `--allow-remote` take. With the option, the list doesn't apply (default: none) |
| `allowWebhooks` | URLs that flows may post rows to with `activate('webhook', ...)` and hooks, e.g. `["https://hooks.example.com/wvlet/"]` (default: none). See [Webhooks](./remote-server.md#webhooks) |
| `authentication` | `"none"` lets everyone who reaches the server use it as an admin. See [Without users](./remote-server.md#without-users) (default: users or a token are required) |
| `oidcIssuer`, `oidcAudience` | Accept tokens of this OpenID Connect provider issued for this audience (default: none) |
| `oidcClientId`, `oidcCliClientId` | Public clients for [signing in](./remote-server.md#signing-in) on the web UI and with `wvlet server login` (default: none) |
| `oidcUserClaim`, `oidcGroupsClaim`, `oidcOrgClaim`, `oidcOrg` | Map token claims to the user (default `email`), groups (default `groups`), and org |
| `maxQueuedQueries` | Queries waiting to run; submissions past it fail with `RESOURCE_EXHAUSTED` (default: 1000). See [Remote Wvlet Server](./remote-server.md#query-queue-and-logs) |
| `lowMemoryKillerDelay` | How long wvlet-engine queries may stay over the memory pool size, with more than one running, before the one holding the most memory fails with `RESOURCE_EXHAUSTED`, e.g. `10s` or `off` (default: `5s`) |
| `maxQueryInput` | What one query may read, such as `1TB` (default: no limit). See [Usage and limits](./remote-server.md#usage-and-limits), also for the engines it doesn't cover |
| `maxOrgInputPerDay` | What all queries of an org may read on a day in UTC, such as `10TB` (default: no limit) |
| `maxQueryRunTime` | How long a query may run, without its time in the queue, before it fails with `OPERATION_TIMED_OUT`, e.g. `12h` or `off` (default: `2d`). In a flow that the server starts, it limits [each statement of a stage](../syntax/flow.md#stage-configuration-keys) |
| `projectsDir` | Folder of the project revisions that [`wvlet server deploy`](#wvlet-server-deploy) uploads, and of their run records and in-process tables (default: `projects` in the [server's state](./remote-server.md#server-state)). Back it up: it is server state, not build output |
| `jobsDir` | Folder of the job store, its job history database, and the items of activities (default: `jobs` in the [server's state](./remote-server.md#server-state)). See [Job history](./remote-server.md#job-history) |
| `stateStore` | Keep projects, tokens, granted privileges, jobs, and the audit log in this private folder of an object store, e.g. `s3://bucket/wvlet-state`, so that a server on another host goes on with them (default: none). One server at a time. See [Keep the state in a bucket](./remote-server.md#state-store) |
| `jobLog` | Record jobs in a log under this object store folder, e.g. `s3://bucket/wvlet-jobs`, instead of `jobsDir` (default: none). One server at a time. See [Job log on an object store](./remote-server.md#job-log-on-an-object-store) |
| `jobRetention` | How long finished jobs stay in the job history, e.g. `30d` or `12h` (default: `90d`) |
| `maxTokenDays` | The longest that a new [API token](./remote-server.md#api-tokens) of a user may last, from 1 to 365 days (default: 365) |
| `unrecordedUsers` | Keep the successful queries and statements of these users out of the job history and the query event log. Needs [users](./remote-server.md#users-and-sign-in) (default: none). See [Job history](./remote-server.md#job-history) |
| `clusterHost` | Address the cluster port listens on, e.g. `0.0.0.0` for workers on other hosts (default: `127.0.0.1`) |
| `clusterMode` | Where wvlet-engine queries run: `auto` (large ones on the cluster), `local`, or `cluster` (default: `auto`) |
| `clusterLearning` | With `clusterMode` `auto`, whether past runs of a repeated query change where it runs: `on`, `trials` (also try the other place to compare), or `off` (default: `on`). See [Repeated queries](../engines/wvlet-engine-cluster.md#repeated-queries) |
| `clusterWorkerIdle` | How long a worker of `clusterWorkers` may be unneeded before it stops, e.g. `30s` (default: `5m`) |
| `clusterWorkerMemory` | Heap of each worker of `clusterWorkers`, e.g. `8GB` (default: half of the machine's memory, divided by the most workers) |
| `clusterMaxQueryMemory` | Memory one query may hold on all workers together, e.g. `64GB`, before it fails with `RESOURCE_EXHAUSTED` (default: no limit over all workers; on each one, 70% of its heap) |
| `clusterExchange` | Keep what the tasks of cluster queries expected to run 1 hour or longer exchange in this private object store folder, e.g. `s3://bucket/wvlet-exchange`, so that they [go on after a worker is lost](../engines/wvlet-engine-cluster.md#keep-long-queries-going-when-a-worker-is-lost) or the server restarts (default: none) |

### `wvlet server deploy`

Upload the project (its `wvlet.json` and `.wv` and `.sql` files) to a wvlet server as a new revision, and make it active. See [Deploy a project to a server](../syntax/model-pipelines.md#deploy).

```bash title="Usage"
wvlet server deploy [server connection options] [options]
```

Besides the [server connection options](#server-connection-options), it takes these. The project's `wvlet.json` must have a `name`.

| Option | Description |
|--------|-------------|
| `--commit <sha>` | Git commit to record (default: `GITHUB_SHA`, `CI_COMMIT_SHA`, or `git rev-parse HEAD`) |
| `--deployer <name>` | Deployer to record (default: `GITHUB_ACTOR`, `GITLAB_USER_LOGIN`, or `USER`) |
| `-m, --message <text>` | A note kept with the revision |
| `--no-activate` | Store the revision without making it active |

### `wvlet server project`

List the projects deployed to a wvlet server and their revisions, roll back, and start runs of their flows. Each takes the [server connection options](#server-connection-options) and `--project <name>` (default: the `name` in `wvlet.json`), except `list`, which shows all projects.

```bash title="Usage"
wvlet server project list [server connection options]
wvlet server project revisions [server connection options] [--project <name>]
wvlet server project rollback [server connection options] [--project <name>] <revision>
wvlet server project run [server connection options] [--project <name>] <flow>
```

| Command | Description |
|---------|-------------|
| `wvlet server project list` | Deployed projects with their active and latest revisions |
| `wvlet server project revisions` | The project's revisions, newest first: number (`*` marks the active one), time, commit, deployer, `runAs`, files, message |
| `wvlet server project rollback <revision>` | Make an older (or any stored) revision active; the server's schedules switch to it |
| `wvlet server project run <flow>` | Start a run of a flow of the active revision on the server and print its run id; `<flow>` is a name or a flow call like `"daily(segment = 'a')"` |

### `wvlet server job`

List, cancel, and retry the [jobs](./remote-server.md#job-history) of a wvlet server: the queries, statements, and flow runs it ran or runs. You see your own jobs, your org's as an org admin, and all as a server admin. Each command takes the [server connection options](#server-connection-options).

```bash title="Usage"
wvlet server job list [server connection options] [-q <queue>] [--state <state>] [--label <key>=<value>] [--limit <n>]
wvlet server job show [server connection options] <id>
wvlet server job cancel [server connection options] <id>
wvlet server job retry [server connection options] <id>
wvlet server job submit [server connection options] [options] '<command>'
wvlet server job logs [server connection options] [-f] <id>
wvlet server job machines [server connection options]
```

| Command | Description |
|---------|-------------|
| `wvlet server job list` | Jobs, newest first: id, state, queue, owner, time, and the start of the statement. Filter with `-q, --queue <queue>`, `--state <state>` (`queued`, `running`, `finished`, `failed`, `canceled`, or `lost`), and `--label <key>=<value>`. `--limit <n>` is how many it shows (default: 20). A command shows its name and labels |
| `wvlet server job show <id>` | One job with its times, its full statement, and its error |
| `wvlet server job cancel <id>` | Cancel a waiting or running job |
| `wvlet server job retry <id>` | Run a failed or canceled statement or command again, or resume a flow run, as a new job with your permissions, and print its id |
| `wvlet server job submit '<command>'` | Run a shell command on a [machine of the server](./remote-server.md#commands-on-machines), and print its job id |
| `wvlet server job logs <id>` | Print the output of a command, in color on a terminal. `NO_COLOR=1` turns colors off, and `CLICOLOR_FORCE=1` on, as for `less -R`. With `-f, --follow`, print new output until it ends |
| `wvlet server job machines` | The machines you may use, whether their runner is connected, the CPUs and memory in use, their benchmark cores, and `only named` for one that runs [only the commands that name it](./remote-server.md#commands-on-machines) |

Options of `wvlet server job submit`:

| Option | Description |
|--------|-------------|
| `-m, --machine <name>` | The machine to run on (default: any that has room and isn't `only named`). `<name>-bench` is its [benchmark cores](./remote-server.md#benchmark-cores), beside other commands: only for an A/B of at least 5 alternating rounds that looks for 5% or more |
| `--cpus <n>`, `--memory <size>` | What the command needs (default: 1 CPU and `1GB`). It waits until the machine has this much free |
| `--exclusive` | Run with nothing else on the machine, for a benchmark |
| `--time-limit <time>` | Stop the command after this time, such as `90s`, `30m`, or `2h` (default: `1h`) |
| `-C, --folder <path>` | The folder on the machine to run in |
| `--name <name>` | A short [name](./remote-server.md#names-and-labels) that lists show instead of the command, such as `'TPC-H A/B'` |
| `--label <key>=<value>` | A [label](./remote-server.md#names-and-labels) that tells people more, such as `pr=myorg/myrepo#123`. Repeat it for more labels |
| `-f, --follow` | Print why the command waits and its output until it ends |

With `-f`, `submit` and `logs` exit with a non-zero status unless the command succeeds. Ctrl-C stops following, not the command: use `wvlet server job cancel`.

`retry` refuses queries from the web UI that ran only a part of their text, and statements that held credentials. If the session of the original statement has ended, a catalog or schema it chose with `use` no longer applies.

### `wvlet server queue`

Show the [queues](./remote-server.md#queues) of a wvlet server, with the [server connection options](#server-connection-options).

```bash title="Usage"
wvlet server queue list [server connection options]
wvlet server queue show [server connection options] <queue>
wvlet server queue set [server connection options] [--max-running <n>] [--max-queued <n>] [--weight <n>] [--priority <n>] <queue>
wvlet server queue reset [server connection options] <queue>
```

| Command | Description |
|---------|-------------|
| `wvlet server queue list` | Each queue with its running and waiting queries against its limits, weight, and priority. The first line is the whole server |
| `wvlet server queue show <queue>` | One queue, such as `batch/acme` |
| `wvlet server queue set <queue>` | [Change the settings](./remote-server.md#changing-limits-at-run-time) of a queue while the server runs: `--max-running <n>`, `--max-queued <n>`, `--weight <n>`, `--priority <n>`. `/` is the whole server. Server admins only |
| `wvlet server queue reset <queue>` | Go back to the configured settings. Server admins only |

### `wvlet server token`

Make, list, and revoke [API tokens](./remote-server.md#api-tokens) of a wvlet server, with the [server connection options](#server-connection-options).

```bash title="Usage"
wvlet server token create [server connection options] [--days <n>] [--service <name> [--org <name>]] <name>
wvlet server token list [server connection options]
wvlet server token revoke [server connection options] <id>
```

| Command | Description |
|---------|-------------|
| `wvlet server token create <name>` | Print a new token, which is shown only once. `--days <n>` sets when it expires (default: 90, at most 365). `--service <name>` makes it for a service account of your org instead of you, for org admins only. Server admins can name another org with `--org <name>` |
| `wvlet server token list` | Your tokens, newest first, with their id, user, end, and last use. Org admins see those of their org |
| `wvlet server token revoke <id>` | Stop a token at its next use |

Only the token goes to standard output, so a script can store it: `wvlet server token create ci --server <url> > token.txt`.

### `wvlet server usage`

Show what queries read on a wvlet server, one tab-separated line for each day and user, with the [server connection options](#server-connection-options). Org admins see their org, server admins everyone, and other users themselves. See [Usage and limits](./remote-server.md#usage-and-limits).

```bash title="Usage"
wvlet server usage [server connection options] [options]
```

| Option | Description |
|--------|-------------|
| `--from <day>` | The first day in UTC, such as `2027-01-31` (default: 6 days before `--to`) |
| `--to <day>` | The last day in UTC (default: today). At most 92 days in all |

### `wvlet server login`

Sign in to a wvlet server with its identity provider: the command prints a URL and a code to approve in the browser, then saves the tokens under `~/.wvlet/credentials/` and refreshes them as needed. `wvlet run -t wvlet` and the [commands that talk to a server](#server-connection-options) send them when they have no other token for that server. See [Signing in](./remote-server.md#signing-in).

```bash title="Usage"
wvlet server login [server connection options]
wvlet server whoami [server connection options]
wvlet server logout [server connection options]
```

```bash
wvlet server login --server https://wvlet.example.com    # or -p <profile>
wvlet server whoami                                      # the user, groups, org, and role the server sees
wvlet server logout                                      # delete the saved tokens
```

After you sign in, other commands [use this server](#server-connection-options) without `--server`. The npm CLI can use a saved sign-in but can't run `wvlet server login`.

### `wvlet server worker`

*JVM CLI.* Join the cluster of a server that runs with `wvlet server start --cluster-port`, with the cluster token in `WVLET_CLUSTER_TOKEN` or in the file `WVLET_CLUSTER_TOKEN_FILE` names. See [Running on a Cluster](../engines/wvlet-engine-cluster.md) for the setup.

```bash title="Usage"
wvlet server worker [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `--coordinator <url>` | The server's address, with its cluster port. Required |
| `--slots <n>` | Tasks the worker runs at once (default: one per two CPUs, and at least 2) |
| `--advertise <host>` | Host name the server and other workers reach it by (default: its host name, or on AWS ECS the task's private IP address) |
| `--host <address>` | Address to listen on (default: `0.0.0.0`) |
| `--port <port>` | Port of its pages (default: any free port). Set it to open one port in a firewall |
| `--id <id>` | The worker's name in the cluster (default: `<host>-<pid>`). Give each worker another one |
| `--spool-dir <dir>` | Folder for pages that don't fit in memory (default: the system's temporary folder) |
| `--drain-seconds <n>` | How long a stopping worker may take to finish its tasks (default: 300) |
| `--max-silence-seconds <n>` | Exit once the server hasn't answered for this long (default: keep trying) |
| `--token-from-stdin` | Read the cluster token from standard input, and exit when that closes |

```bash
wvlet server worker --coordinator http://<server>:9091
```

## Setup commands

### `wvlet plugin`

*Not released yet: newer than 2027.1.0 (the group; 2027.1.0 has `install [<name>]`).*

*JVM CLI.* `wvlet plugin install` adds the JDBC driver of the DuckDB, Snowflake, or Hive connector, which `wvlet` otherwise downloads the first time a query uses the connector, or the GPU accelerator's cudf (Linux with an NVIDIA GPU). `wvlet plugin list` shows which are installed. See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) and [GPU Executor](../engines/wvlet-engine-gpu.md#running-it).

```bash title="Usage"
wvlet plugin list
wvlet plugin install [--classifier <name>] duckdb|snowflake|hive|gpu
```

`--classifier <name>` picks the cudf build for `gpu`: `cuda12`, `cuda13`, `cuda12-arm64`, or `cuda13-arm64` (default: the one for this machine's CPU and CUDA version).

```bash
wvlet plugin install duckdb
wvlet plugin install snowflake
wvlet plugin install hive
wvlet plugin install gpu                        # the cudf build for this machine's CPU and CUDA version
wvlet plugin install gpu --classifier cuda12    # or cuda13, cuda12-arm64, cuda13-arm64
wvlet plugin list
```

### `wvlet skill`

Print or install the AI-agent skill embedded in this wvlet version, so coding agents read syntax that matches the installed compiler. See [Wvlet for AI Agents](../for-ai-agents.md).

```bash title="Usage"
wvlet skill [<file>|files]
wvlet skill install|list|remove [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-a, --agent <name>` | Agent to install for: `claude`, `codex`, or `pi`. Repeatable (default: all) |
| `-g, --global` | Install under the home folder instead of this project |
| `--dir <folder>` | Install into `<folder>/wvlet` instead of the agents' folders |
| `--force` | Replace folders that wvlet didn't write or that were edited |
| `--json` | Print the result as JSON |
| `--dry-run` | With `remove`, show what it would delete |
| `-y, --yes` | With `remove`, confirm the deletion |

```bash
wvlet skill                          # SKILL.md
wvlet skill syntax                   # references/syntax.md (also models, programs, testing, cli, dbt-migration)
wvlet skill files                    # list the files
wvlet skill install                  # install for Claude Code, Codex, and Pi in this project
wvlet skill install -a claude -g     # install for Claude Code in ~/.claude/skills
wvlet skill install --dir tools      # install into tools/wvlet/
wvlet skill list                     # show installs and whether they are current
wvlet skill remove -a codex --yes    # remove what wvlet installed (--dry-run to preview)
```

### `wvlet upgrade`

*npm only.* Reinstall the latest `@wvlet/cli` with the package manager you used. See [Install](./install.md).

```bash title="Usage"
wvlet upgrade
```

## Configuration

### Profile Configuration

Create profiles in `~/.wvlet/profiles.json` (parsed as JSONC: comments and trailing
commas are allowed, and `${ENV_VAR}` references are expanded from the environment). Set `WVLET_HOME` to keep this file, and the others of
`~/.wvlet`, in another folder.
A profile describes a working environment with one or more named connectors; the
connector marked `"default": true` (or the first one) is the engine queries run on:

```jsonc
{
  "profiles": [
    {
      "name": "local",
      "connectors": [
        { "name": "duckdb", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    },
    {
      "name": "production",
      "connectors": [
        {
          "name": "trino",
          "type": "trino",
          "default": true,
          "host": "trino.example.com:8080",
          "catalog": "production",
          "schema": "analytics",
          "user": "myuser",
          "password": "${TRINO_PASSWORD}"
        },
        { "name": "local", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    }
  ]
}
```

A profile has a `name` and its `connectors`, both required. A connector has these fields:

| Field | Description |
|-------|-------------|
| `name` | The name that queries use for it. Required |
| `type` | The kind of connector, from the table below. Required |
| `default` | `true` makes it the engine that queries run on (default: `false`; without one, the first connector that isn't an Iceberg REST or Unity catalog is used) |
| `host` | Address of the service. Required for `snowflake` and `hive` (default: `localhost` for `trino`, else none) |
| `port` | Its port (default: the usual one of the service) |
| `useHttps` | Whether to connect with HTTPS (default: `true`, except to a Wvlet server on this machine) |
| `user`, `password` | The login (default: `user`, without a password) |
| `catalog`, `schema` | Catalog and schema of names that have none. `catalog` is required for `snowflake` and `unity` (default: those of the engine) |
| `properties` | More settings, which depend on the type (default: none) |

| Type | Its properties |
|------|----------------|
| `wvlet` | [Wvlet engine](../engines/wvlet-engine-tables-reference.md#connector-properties), or a [Wvlet server](remote-server.md#connector-properties) when it has a `host` |
| `duckdb` | [DuckDB](../engines/duckdb.md#connector-properties) |
| `trino` | [Trino](../engines/trino.md#connector-properties) |
| `snowflake` | [Snowflake](../engines/snowflake.md#configuration-parameters) |
| `hive` | [Hive](../engines/hive.md#configuration-parameters) |
| `iceberg_rest` | [Iceberg REST catalogs](../connectors/iceberg-rest.md#properties) |
| `unity` | [Unity Catalog](../connectors/unity-catalog.md#properties) |
| `oltp` | [OLTP tables](../connectors/oltp.md#add-an-oltp-connector) |
| `slack` | [Slack](slack.md#configuration) |

Connectors that run queries also take the properties of [federated queries](federated-queries-reference.md#connector-properties).

Use profiles with `--profile` option:

```bash
wvlet run -f query.wv --profile production
```

### Environment Variables

| Variable | Description |
|----------|-------------|
| `WVLET_HOME` | The folder of your `profiles.json`, sign-ins, JDBC drivers, plugins, [query history](../bindings/query-history.md), and the settings and [state](remote-server.md#server-state) of your servers. An absolute path (default: `~/.wvlet`) |
| `WVLET_HISTORY` | Set to `off` to keep no [history of the queries](../bindings/query-history.md) that programs run in-process (default: on) |
| `WVLET_NATIVE` | Whether the JVM CLI may use its [native binary](#native-commands): `off` never does, and `debug` prints the choice (default: when it can) |
| `WVLET_NO_UPDATE_CHECK` | *npm CLI.* Set to `1` to stop looking for a new release once a day (default: unset) |
| `WVLET_LIBDUCKDB` | *npm and Native CLIs.* Absolute path of [DuckDB's shared library](install.md) (default: looked up in the system's folders) |
| `WVLET_LIBRARY_PATH` | *Python and Rust.* Path of the Wvlet library to load (default: the one of the Python package, and for Rust the one [beside the program or in `lib` of `WVLET_HOME`](../bindings/rust.md)) |
| `WVLET_NO_DRIVER_INSTALL` | Set to `1` to stop downloading a missing JDBC driver on first use (default: unset) |
| `WVLET_DRIVER_DIR` | Where JDBC drivers are installed (default: `drivers` in `WVLET_HOME`) |
| `WVLET_PLUGIN_DIR` | Where `wvlet plugin install gpu` puts the GPU plugin (default: `plugins` in `WVLET_HOME`) |
| `WVLET_MAVEN_REPO` | Maven Central mirror for downloads of JDBC drivers and the GPU plugin (default: Maven Central) |
| `WVLET_ENGINE_PARALLELISM` | Threads that the Wvlet engine runs a query on (default: the number of CPUs) |
| `WVLET_FEDERATION_DISABLED` | Comma-separated steps of [federated queries](federated-queries-reference.md#turn-steps-off) to turn off, e.g. `federation_ship_small_side` (default: none) |
| `WVLET_GPU` | Set to `off` to never load the [GPU plugin](../engines/wvlet-engine-gpu.md) (default: loaded when installed) |
| `WVLET_GPU_POOL_FRACTION` | Share of the GPU's free memory that Wvlet takes when it starts, above 0 and up to 1 (default: 0.8) |
| `WVLET_GPU_CACHE_FRACTION` | Share of that memory that may hold cached columns, above 0 and up to 1 (default: 0.5) |
| `WVLET_GPU_SCAN_FORMAT` | How columns reach the GPU: `parquet` (default) or `arrow`, decoded on the CPU |
| `WVLET_FLOW_STORE` | The [run store](../syntax/flow.md#run-stores) of flows: `file`, `sqlite`, `postgres`, or `lstore` (default: `file`) |
| `WVLET_FLOW_STORE_URL` | Where the `lstore` run store keeps its records. Required for it |
| `WVLET_FLOW_STORE_PG_URL` | The JDBC URL of the `postgres` run store. Required for it |
| `WVLET_FLOW_STORE_PG_USER`, `WVLET_FLOW_STORE_PG_PASSWORD` | The login of the `postgres` run store (default: `postgres`, without a password) |
| `WVLET_SERVER_URL` | The server of [commands without `--server` and `-p`](#server-connection-options) (default: the one of your last `wvlet server login`, or `http://localhost:9090`). *Not released yet: newer than 2027.1.0.* |
| `WVLET_SERVER_TOKEN` | The token that `wvlet server start` requires, and that commands send to the server of `--server` or `WVLET_SERVER_URL` (default: none, and commands use that of [`wvlet server login`](#wvlet-server-login)). With `--profile`, commands send the `token` of the connector instead |
| `WVLET_CLUSTER_TOKEN` | The secret that a server and its [cluster workers](../engines/wvlet-engine-cluster.md) share. Required for a cluster, unless the next one is set |
| `WVLET_CLUSTER_TOKEN_FILE` | A file with that secret, or several, one per line (default: none) |
| `WVLET_CLUSTER_TLS_CERT`, `WVLET_CLUSTER_TLS_KEY`, `WVLET_CLUSTER_TLS_CA` | Files that [encrypt the connections](../engines/wvlet-engine-cluster.md#encrypt-the-connections) of a cluster (default: none, not encrypted) |

Wvlet sets `WVLET_OUTPUT` for the [commands of flows](../syntax/flow.md#shell-commands-with-sh), and `WVLET_TASK_LOCK` for [commands on machines](remote-server.md#commands-on-machines).

## `wv` {#wv}

`wv` opens the [interactive shell](repl.md). It takes the options of [`wvlet repl`](#wvlet-repl), which does the same. *Not released yet: newer than 2027.1.0 (`wv` in the npm package).*

```bash
# Open the shell
wv

# Run one command and exit
wv -c "from users select count(*)"
```

## Examples

### Typical Development Workflow

```bash
# 1. Write queries, and check all of them
wvlet compile

# 2. Run queries against database
wvlet run -f query.wv

# 3. Start the server and its web UI for interactive development
wvlet server start --open
```

### CI/CD Pipeline Example

```bash
#!/bin/bash
# ci-validate-queries.sh

# List the errors of every .wv file in queries/, and fail if there are any
wvlet compile -w queries
```

### Batch Processing Example

```bash
# Process multiple queries
for query in daily/*.wv; do
  output="${query%.wv}.sql"
  wvlet compile -f "$query" > "$output"
  echo "Generated: $output"
done

# Run all reports
for report in reports/*.wv; do
  name=$(basename "$report" .wv)
  wvlet run -f "$report" --format csv > "output/${name}.csv"
done
```

## See Also

- [Installation Guide](./install.md)
- [REPL Usage](./repl.md)
- [Web UI](./ui.md)

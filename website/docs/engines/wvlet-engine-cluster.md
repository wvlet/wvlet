---
sidebar_label: Running on a Cluster
description: "Run large Wvlet engine queries on several machines: start a wvlet server that coordinates a cluster, join worker processes, and check where each query ran."
---

# Running on a Cluster

When a query reads more data than one machine handles well, a [wvlet server](../usage/remote-server.md) can split it over worker processes on several hosts. Clients don't change: they send queries to the server, and the server decides where each one runs.

:::note
Clusters are experimental. Workers read files on a shared file system, Parquet files and Iceberg tables on S3 and https, and L-Store tables, but not every remote source; see [What runs on the cluster](#what-runs-on-the-cluster).
:::

## Start a cluster

You need the [JVM CLI](../usage/install.md) on every host, at the same version, and your data files at the same path on every host (a shared file system, or a copy on each).

1. Choose a token. The server and the workers use it to recognize each other.

   ```bash
   export WVLET_CLUSTER_TOKEN=$(openssl rand -hex 32)
   ```

2. Give the server a cluster port, at an address that workers on other hosts can reach, in its [settings](../usage/remote-server.md#server-settings), and start it:

   ```jsonc title='~/.wvlet/server/server.jsonc'
   {
     "clusterPort": 9091,
     "clusterHost": "0.0.0.0",
     // Only this host can send queries. For others, add users
     "authentication": "none"
   }
   ```

   ```bash
   wvlet server
   ```

3. On each worker host, set the same `WVLET_CLUSTER_TOKEN` and join. `<server>` is the server's host name.

   ```bash
   wvlet cluster worker --coordinator http://<server>:9091
   ```

   The worker prints `wvlet-worker <id> <url>` when it is ready. Other workers and the server read its pages at that URL, so if the host name in it doesn't resolve on the other hosts, set a reachable one with `--advertise <host>`.

4. Run a query through the server, on the server's host:

   ```bash
   wvlet run -t wvlet --host localhost --port 9090 "from '/data/lineitem.parquet' group by l_returnflag agg _.count"
   ```

To run the server and the workers as services, in containers, or on Kubernetes, see [Deploying a Cluster](wvlet-engine-cluster-deploy.md).

To try it on one machine, you need no settings: run `wvlet server --cluster-port 9091`, and start two workers in other terminals with `--advertise localhost`.

:::warning
By default, the cluster port and the workers' ports use plain HTTP. The token keeps strangers out, but data and the token cross the network unencrypted. On a network you don't trust, [encrypt the connections](#encrypt-the-connections).
:::

## Let the server start the workers

Instead of starting workers by hand, tell the server how many it may run on its own machine. It starts them when queries need them and stops them when none does:

```bash
export WVLET_CLUSTER_TOKEN=$(openssl rand -hex 32)
wvlet server --cluster-port 9091 --cluster-workers 0-4
```

The names below are settings of [`server.jsonc`](../usage/remote-server.md#server-settings).

- **Limits**: `0-4` keeps no worker while nothing runs, and at most four. `1-4` always keeps one, so that the first query doesn't wait for a start.
- **Starting**: a query that needs a worker waits while one starts, a few seconds, and `wvlet job show <id>` says so. More workers start while running queries have more tasks than slots, or while jobs of a [queue](#send-a-queue-to-the-cluster) wait for a worker.
- **Stopping**: a worker that wasn't needed for 5 minutes stops, once no query needs its output. No query fails or starts over because of it. Change the time with `clusterWorkerIdle`, such as `"30s"`.
- **Size**: the workers share the machine. Each gets a quarter of the CPUs here, as there are at most four, and a quarter of half the memory. Set the heap of each with `clusterWorkerMemory`, such as `"8GB"`.
- **Which queries**: by default, no query is sent to such workers, because they have no more CPUs than the server itself. Use `"clusterMode": "cluster"`, `use device cluster`, or a queue whose target is `cluster`. This keeps heavy queries out of the server's process.
- **Workers on other hosts** can join too, and the server starts fewer of its own then.
- **On AWS ECS**: with a `workers.jsonc`, each worker runs in [a container of its own](wvlet-engine-cluster-deploy.md#aws-ecs), with CPUs and memory that the server's machine doesn't have. Large queries then go to the workers by default too.

The Cluster view of the web UI, `getClusterInfo`, and `/metrics` (`wvlet_cluster_workers_wanted`, `_starting`) show how many workers the server wants and has. The logs of the last 20 workers are in the `cluster-workers` folder of the server's target folder.

If you [change the token](#change-the-token) while the cluster runs, restart the server too: its workers keep the token they started with.

## Choose where queries run

The setting `clusterMode` applies to every query that clients send to the server and that runs on the Wvlet engine. Flow runs stay on the server, unless their [queue](#send-a-queue-to-the-cluster) sends them to the cluster.

| Mode | Queries run |
|------|-------------|
| `auto` (default) | On the server, unless a query reads 32 GB or more after pruning and the cluster is expected to finish it sooner |
| `cluster` | On the cluster, whatever their size. Use it to test a cluster with small data |
| `local` | On the server |

If no worker is running and the server starts them itself, `auto` also counts the time that a worker takes to start.

A session can choose for its own following queries, whatever the server's setting:

```wvlet skip
use device cluster   -- on the cluster
use device local     -- on the server
use device auto      -- by input size
```

Smaller queries stay on the server because starting them on a cluster takes longer than running them.

### Repeated queries

*Not released yet: newer than 2026.12.3.*

In mode `auto`, the server learns from the past runs of a query. Runs count as the same query if they differ only in values, such as a date, and each user learns only from their own.

- A query that ran out of memory or time in one place runs in the other next time.
- A query that ran in both places goes where it was clearly faster.
- To compare the two on its own, the server has to run a query where it hasn't run yet. It does so only with `"clusterLearning": "trials"`, for a few of its runs. It never runs a query twice for this, but a trial can be slower than usual.
- `"clusterLearning": "off"` chooses by input size only.

The query's details and `explain` show the choice and its reason:

```text
Runs on the local engine: local, durability none (input 1802800 bytes; ...); learned: local: faster in past runs; local 35 ms (2 runs), cluster 1957 ms (1 run)
```

To let queries also move to Trino or Hive, see [Which engine runs my query?](./which-engine.md)

### Send a queue to the cluster

With [job queues](../usage/remote-server.md#queues), an admin can send batch work and flows to the cluster and keep dashboards on the server, without changing any client. Set a `target` on the queues:

```json
{
  "queues": {
    "dashboards": {"target": "local"},
    "batch": {"target": "cluster", "maxRunning": 4}
  },
  "selectors": [
    {"kind": "flow_run", "queue": "batch"},
    {"clientTag": "nightly", "queue": "batch"},
    {"group": "analysts", "queue": "dashboards"}
  ]
}
```

- `local` and `cluster` win over a session's `use device` and over `clusterMode`. With `auto`, or without a target, those two decide.
- What a worker can't run still runs on the server, such as `show tables` or a save to a CSV file. DuckDB, Trino, and Snowflake queries ignore the target.
- The stages of a [deployed project](../usage/remote-server.md)'s flows run on the workers if every host sees the server's `projectsDir` at the same path. Otherwise, the server writes their tables. Stages of flows in the server's work folder run on the server unless its profile keeps tables in L-Store or Iceberg.
- `cluster` applies to queries of any size, so small ones in that queue get slower.
- Jobs of the queue wait while the cluster has no live worker, or while a worker is short of memory and another job runs on the cluster. `wvlet job show <id>` tells why, also for a running flow whose stage waits. This holds for every Wvlet engine query of the queue, even one that ends up running on the server, so keep interactive work in another queue.
- Busy workers don't hold jobs back: queries share them. Set `maxRunning` to limit how many of the queue's jobs run at once.
- A server without `--cluster-port` doesn't start with a queue whose target is `cluster`.

## Check where a query ran

Open the query in the [web UI](../usage/ui.md) and select **Engine plan**, or call `getQueryDetail` of the [monitoring API](../usage/remote-server.md#monitoring-api). The plan starts with the place and the reason:

```
Runs on the local engine: local, durability none (input 1048576 bytes; local 0 ms, cluster 750 ms; no live worker)
```

## Monitor the cluster

Start with **Cluster** in the [web UI](../usage/ui.md#cluster): it shows what every slot worked on and names what holds a query back, such as a skewed key, a slow or lost worker, or other queries using the slots. For scripts and alerts:

- **Workers**: `getClusterInfo` of the [monitoring API](../usage/remote-server.md#monitoring-api) lists the workers with their running tasks, memory, and last heartbeat. Their `status` is `ACTIVE`, `DRAINING` (finishing its tasks before it leaves), `SUSPENDED` (see [A worker keeps failing](#a-worker-keeps-failing)), `LEFT`, or `LOST`. Workers that left or were lost stay listed for an hour.
- **Stages of a query**: `getQueryDetail` reports each stage while the query runs. A stage whose slowest task takes much longer than the median, with much more input, is skewed. A task with more than one attempt ran again after its worker was lost.
- **Past queries**: the [job history](../usage/remote-server.md#job-history) keeps the stages of finished queries, also after a restart. For example, `from wvlet_server.job_stages where max_task_millis > median_task_millis * 5` lists stages with a slow task.
- **Metrics**: the server's [`/metrics`](../usage/remote-server.md#metrics-and-health-checks) covers the whole cluster. Each worker serves its own at the URL it prints when it starts, with the cluster token as the bearer token. Set `--port` to scrape it at a fixed address.
- **Probes**: on a worker, `GET /health` answers 200 while the process runs, and `GET /ready` while it is connected to the server (503 otherwise). Neither needs a token.

## What runs on the cluster

Workers open the data themselves, at the path the query names:

- Parquet, CSV, and JSON files, and Iceberg tables, **on a local or shared file system**
- Parquet files on S3 and https: a file (`s3://bucket/x.parquet`), or a glob on S3 (`s3://bucket/x/*.parquet`)
- Iceberg tables on S3 and https, with their deletes, at the snapshot the query started with, even if others commit while it runs
- The tables of a [`warehouse` folder](./wvlet-engine-tables-reference.md) on a file system that every host shares, at the snapshot the query started with *Not released yet: newer than 2026.12.3.*
- [L-Store](./wvlet-engine-lstore.md) tables, at the version the query started with, even if the table changes while it runs. The database may be in a folder on a shared file system, or on S3, GCS, or Azure

If a file is replaced or removed while a query reads it, the query fails with an error that names the file, instead of mixing the two versions. Run it again. Files added to a folder and commits to an Iceberg table after the query started aren't read.

On a local or shared file system, a file's version is its size and modification time. If each host has its own copy of the files, copy them with their modification times (`rsync -a` or `cp -p`), or queries fail as if the files had changed. Times must match to the millisecond, and some copy tools keep only whole seconds: the error shows the size and time that the query planned with and those it found.

To read from an object store, each worker signs in with its own credentials: set up AWS, Google Cloud, or Azure credentials on the worker's host, including the AWS profile if `create database ... with profile:` names one. The server sends workers the region, endpoint, and profile name, never credentials.

If a worker doesn't see the folder of an Iceberg table, such as a `warehouse` on the server's own disk, the query runs without that worker. If a second worker doesn't see it either, the server runs the query itself, and so the later queries on that table for 10 minutes. The query's **Engine plan** says so. Any other file that exists only on the server's host fails a query sent to the cluster. *Not released yet: newer than 2026.12.3 (in 2026.12.3, the query fails).*

A query that reads anything else, such as inline rows, or CSV or JSON files on S3, runs on the server, or runs there in part. The plan names what a worker can't run.

Workers also write [L-Store](./wvlet-engine-lstore.md) tables, and, on a file system that every host shares, the Iceberg tables of a [`warehouse` folder](./wvlet-engine-tables-reference.md) and [folders of Parquet files](./wvlet-engine-tables-reference.md#folders-of-parquet-files):

```wvlet
from '/data/events.parquet'
where event_date >= '2026-12-01'
save to recent_events

from '/data/events.parquet'
where event_date >= '2026-12-01'
save to '/data/recent_events/' with format: 'parquet'
```

The rows appear together once every worker is done, or not at all if the query fails. If a worker doesn't share the folder, the server writes the files itself. To write to a database on an object store, the workers' credentials need write access to it.

While the workers write a folder, its files are in a hidden folder next to it, such as `.sales.01kd…/` for `sales/`. If the server stops and can't finish the write, that folder stays. The next `save to` or `append to` of the same folder on the cluster deletes it once it is three days old. *Not released yet: newer than 2026.12.3 (the deletion after three days).*

Workers also write the tables of an Iceberg REST catalog that [allows writes from a server](../connectors/iceberg-rest.md#write-from-a-server).

The server itself runs every other write: to partitioned Iceberg tables, folders saved `with format: 'iceberg'`, and CSV or JSON files, inside a transaction block, `append to ... on` keys, and `append to` a table with constraints or column defaults. The query's details say where a statement ran, and why.

Queries that run at the same time share the slots evenly: a free slot goes to the query with the fewest running tasks. A short query still waits for a running task to end before it gets its first slot.

A query that holds more than 70% of a worker's heap there fails. It isn't a setting: to run such a query, give the workers more memory. Most queries write to disk well before that. Those that can't, such as `array_agg` over a whole large table, are the ones that reach it.

A worker keeps the memory that its queries needed, up to its heap size, also between queries, since growing the heap again slows each query down. To have a worker that you start with `wvlet cluster worker` give memory back to other programs on its machine, add `-XX:MaxHeapFreeRatio=70` to its `JAVA_OPTS`. For workers that the server starts on its own machine, limit the heap with `clusterWorkerMemory`.

Two server settings also protect the workers' memory:

- `clusterMaxQueryMemory` (default: no limit) fails a query once it holds more than that on all workers together. Workers write to disk by the size of their own heap, not by this limit, so set it well above what your largest queries need. `maxQueryMemory` limits only what a query holds in the server process.
- `lowMemoryKillerDelay` (default `5s`) applies when queries hold more than 70% of a worker's heap for that long. The query that holds the most on such workers then fails, so that the others can finish. A query that runs alone isn't stopped by this setting. `memoryPoolSize` doesn't change the 70%.

All these errors are `RESOURCE_EXHAUSTED`. For the two settings, the server checks what workers report with each heartbeat, so it can miss a short peak.

The server returns a query's rows after its last task ends. It keeps up to 64 MB of the result in memory and the rest in a temporary file, so a result can be larger than the server's memory, but the server's disk needs room for it.

## Keep long queries going when a worker is lost

By default, a query may start over when a worker is lost, which hurts most for a query that ran for an hour. Give the server a folder on S3, Google Cloud Storage, or Azure Blob Storage, and long queries keep the output of their finished tasks there. After a worker is lost, only the tasks it was running start again. The queries also [go on after a restart of the server](#restart-the-server).

```jsonc title='~/.wvlet/server/server.jsonc'
{
  "clusterPort": 9091,
  "clusterHost": "0.0.0.0",
  "clusterExchange": "s3://my-private-bucket/wvlet-exchange",
  "authentication": "none"
}
```

- **Which queries**: those expected to run for 1 hour or longer on the cluster. A shorter one starts over when a worker is lost, and fails when the server restarts. The estimate comes from the size of the input and the number of workers' threads, so it can be far off for queries with large joins.
- **Credentials**: the server and each worker sign in with their own, and need to read, list, create, and delete objects in the folder. Workers learn the folder from the server and need no option. The server doesn't start without access to it, and a worker doesn't join: the error says what it can't do.
- **Make the bucket private.** The folder holds rows of all users' queries while they run. Queries can't read it, and the server doesn't start when an `allowRemote` prefix or `jobLog` overlaps it, or with `duckdbExternalAccess`.
- **Cost**: such a query writes everything its tasks exchange to the object store, and a stage starts only when the ones it reads are done, so it takes longer than without the folder: 1.2 to 2.4 times as long in our tests (five queries with large joins on 1 TB, two hosts, and an S3 server on one of them).
- **Cleanup**: the server deletes a query's objects when it ends. Any server that uses the folder also deletes what a crashed server left: after about an hour, or after 3 days for queries that the crashed server can go on with when it starts again. *Not released yet: newer than 2026.12.3 (in 2026.12.3, everything after a day).* Don't expire objects sooner than your longest query with a lifecycle rule.
- **A [faulty worker](#a-worker-keeps-failing)**, such as one with a full disk, costs only the tasks that failed there: they run again on other workers. *Not released yet: newer than 2026.12.3.*
- **Writes**: a `save to` or `append to` of a folder of Parquet files, an L-Store table, or an Iceberg table keeps its finished tasks when a worker is lost. After a server restart, it goes on too, if it is the only statement of the query. Its target gets each row once. To find the snapshot that a write made in an Iceberg table, look for `wvlet.write-id` in the snapshot's summary. *Not released yet: newer than 2026.12.3.*
- **Not covered**: after a server restart, these writes fail and you run them again: one in a script with other statements, a `save to` of a table that its own query reads, and a `save to ... if not exists` in an Iceberg REST catalog. A write to an Iceberg table also fails if snapshots made since the write began to commit have expired, because one of them may be its own. For a new table in a REST catalog that picks another folder at each try, the write fails unless it was already in the table. A write that fails because of the restart may still be in its table if the server stopped right at its end, so look at the table before you append again.

A query's **Engine plan** says `durability durable` if it uses the folder.

## Add and remove workers

- **Add** a worker at any time. The next query uses it.
- **Remove** a worker with Ctrl-C or `SIGTERM` (`kill <pid>`), which systemd and Kubernetes send too. It takes no new tasks, finishes the running ones, and exits once no query needs their output, so no query fails or starts over. Stop it a second time to exit at once.
- **Restart workers one at a time**, for example to upgrade the host: start the new worker, then stop the old one. If you set `--id`, give the new one another id. The last worker of a cluster also finishes the queries that are already running.
- **Restart the server**, and the workers join again by themselves. Its running queries fail with `SERVER_RESTARTED`, except those [described below](#restart-the-server).

### Restart the server

A query whose **Engine plan** says `durability durable` goes on after the server is restarted, or crashes and starts again. It keeps its query id, runs only the tasks that hadn't finished, and returns its rows to the client that waits for them. The `wvlet` CLI asks for them again for up to a minute while the server is away. After that, look for the query in the web UI: its result is kept for whoever could see the query before.

Start the server with the same `clusterExchange`, `jobsDir`, and `clusterPort`. A query fails with `SERVER_RESTARTED`, and the error says why, when:

- its user may no longer read or write all of its tables, as the [access policy](../usage/remote-server.md#access-control) is checked again
- the server runs another version of Wvlet: let long queries finish before you upgrade
- a file it reads changed in the meantime
- its script has other queries, or it is a [write that can't go on](#keep-long-queries-going-when-a-worker-is-lost)
- it writes a table whose columns changed, or whose name now means another table
- the server already restarted several times while it ran, as the query may be what stops the server

Queries that wait in a queue, or run without the folder, fail as before. If a query had just finished, its result may be lost with the server's memory.

Workers take these options:

| Option | Description |
|--------|-------------|
| `--slots <n>` | Tasks the worker runs at once (default: one per two CPUs) |
| `--advertise <host>` | Host name the server and other workers reach it by (default: its host name, or on AWS ECS the task's private IP address) |
| `--port <port>` | Port of its pages (default: any free port). Set it to open one port in a firewall |
| `--drain-seconds <n>` | How long a stopping worker may take to finish its tasks (default: 300) |
| `--max-silence-seconds <n>` | Exit once the server hasn't answered for this long (default: keep trying) |
| `--spool-dir <dir>` | Folder for pages that don't fit in memory (default: the system's temporary folder). Each worker makes a folder of its own there, which only its user can read |

A stopping worker waits up to 5 minutes; change that with `--drain-seconds`. Give the process manager at least as long before it kills the process: `TimeoutStopSec` in systemd (90 seconds by default) or `terminationGracePeriodSeconds` in Kubernetes (30 seconds by default).

If a worker's process dies without draining, the server notices within a few seconds. If its host stops answering, that takes 10 seconds, and a process that is only paused, for example by a long garbage collection, gets 30. The tasks of a lost worker start again on the others, and some queries start over, unless they [keep their data on an object store](#keep-long-queries-going-when-a-worker-is-lost).

### A worker keeps failing

One host can be set up wrong: a folder isn't mounted, its disk is full, or it has no credentials for a bucket. When a task fails for such a reason, the query runs once more without that worker. If the query then works, the failure counts against the worker. After three of them within 10 minutes, the worker is `SUSPENDED`: it gets no tasks until the failures are 10 minutes old, and `statusReason` and the Cluster view say what went wrong. The server's log has the full errors.

To bring a worker back sooner, fix the host and restart the worker. If every worker looks bad, none is suspended.

## Encrypt the connections

Give the server and every worker a certificate, and all connections between them use TLS. Each host needs a certificate for the host name others reach it by: the one in the workers' `--coordinator` URL for the server, and `--advertise` for a worker.

1. If you have no certificate authority for the cluster, create one. Keep `ca.key` off the cluster's hosts.

   ```bash
   openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -subj "/CN=wvlet cluster" -keyout ca.key -out ca.crt
   ```

2. For each host, create a key and a certificate signed by the authority. For an IP address, write `IP:10.0.0.5` instead of `DNS:worker1`.

   ```bash
   openssl req -newkey rsa:3072 -nodes -subj "/CN=worker1" -keyout worker1.key -out worker1.csr
   printf "subjectAltName=DNS:worker1" > worker1.ext
   openssl x509 -req -in worker1.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -extfile worker1.ext -out worker1.crt
   ```

3. On each host, name its files, next to the token:

   ```bash
   export WVLET_CLUSTER_TLS_CERT=/etc/wvlet/worker1.crt
   export WVLET_CLUSTER_TLS_KEY=/etc/wvlet/worker1.key
   export WVLET_CLUSTER_TLS_CA=/etc/wvlet/ca.crt
   ```

4. Start the server as before, and the workers with an `https` URL:

   ```bash
   wvlet cluster worker --coordinator https://<server>:9091 --advertise worker1
   ```

The files are PEM, and the key is an unencrypted PKCS #8 key (`BEGIN PRIVATE KEY`). If the certificate has intermediate certificates, append them to its file. Without `WVLET_CLUSTER_TLS_CA`, a process trusts the authorities its Java runtime trusts.

- **Turning TLS on or off** needs a restart of the server and all workers. A cluster never mixes the two: it refuses a worker without a certificate.
- **Renewing a certificate** doesn't. Replace the files, and new connections use them within about 10 seconds. To change the authority, first put the old and the new one in every host's CA file.
- **Metrics and probes** of a worker move to `https` too.
- This covers the traffic within the cluster. The server's own port, for the web UI and clients, still uses plain HTTP.

## Change the token

Keep the token in a file to change it while the cluster runs. On every host, set `WVLET_CLUSTER_TOKEN_FILE` to the file's path instead of setting `WVLET_CLUSTER_TOKEN`. The file has one token per line: a process sends the first one and accepts all of them. It reads the file again within a second or so of a change, so nothing restarts.

1. Add the new token as the second line on every host.
2. Move the new token to the first line on every host, and give it to the scrapers of the workers' `/metrics`.
3. Remove the old token from every host.

Before you start the next step, check that the file has changed on every host, and then wait a few seconds. Otherwise some requests are refused and queries can fail. A mounted Kubernetes secret can take a minute or more to change. Make the file readable only by the user that runs Wvlet. If the file is empty or can't be read, a running process keeps the tokens it has, and a new one doesn't start.

## Troubleshooting

- **`No cluster worker is connected`**: with `"clusterMode": "cluster"`, a query fails after 60 seconds without a worker. Start one, or use `auto`.
- **`No cluster worker is connected: the server couldn't start one`**: the workers of `--cluster-workers` ended or didn't join, three times in a row. The server's log names the log file of each. The server keeps trying, and later queries work once a worker starts.
- **`The server can't reach worker … at http://…`**: the worker can't join until the server reaches it at that address. Set `--advertise` on the worker to a host name or address that the server and the other workers can reach, and check the firewall. The worker keeps trying, so it joins by itself once a DNS name or firewall rule is in place.
- **`Worker … got no pages from worker … at http://…`**: the server reaches that worker, but another worker, or the server for the result, has failed to for a minute. Check the name and the firewall from the host in the message.
- **`Worker … runs wvlet X, but the coordinator runs Y`**: install the same version on every host.
- **A worker keeps logging `heartbeat failed`**: it can't reach the server, or its token differs. Check `clusterHost`, the firewall, and the token on both hosts. If the message mentions a certificate or a handshake, check the [certificates](#encrypt-the-connections).
- **`The certificate of worker … isn't valid for https://…`**: the worker's certificate must name the host in that URL, which `--advertise` sets, and be signed by an authority in the other hosts' `WVLET_CLUSTER_TLS_CA`. A worker with such a certificate can't join. If its certificate expires later, queries that read from it fail with this message.
- **A query fails with a missing file**: the path doesn't exist on that worker's host.

# More concurrent reads from object stores

## Goals

- A scan of Parquet on S3 or https keeps more requests in flight by default, so that users don't set `wvlet.engine.parallelism`.
- Queries on local files run as before, and memory stays within its limits.

## Background

- A pool thread reads a row group's bytes, waits, and decodes them, so a host has at most one request in flight per CPU. With 30 ms added per request, a host with 20 CPUs waits most of the time.
- Three times as many threads for everything cut TPC-H from 83 to 49 s in that setup, in single runs. It would also change local queries: their tasks, partitions, and thread buffers are sized by the thread count.
- The request itself already runs on another thread (`RemoteCall.run`); the pool thread only waits for it.

## Design

Lane: Express. An engine scheduling change with no change in syntax, plans, or results, pre-approved by the goal's fourth run.

- A pool thread that waits for a remote read lends its slot: a spare thread runs the next queued task meanwhile. No more than one task per CPU is started while none waits.
- A task whose read is done goes on at once, without waiting for a slot. Waiting could deadlock, as the tasks with slots may need a lock that it holds. New tasks wait until the excess is gone.
- Up to three spare threads per engine thread, fewer when their Parquet buffers would pass an eighth of the max heap. They end after 5 idle seconds, so a local query never has one.
- A scan of remote row groups submits more parts ahead, still within the scan decode budget.
- Behind the toggle `lend_remote_waits`, on by default. JVM and Native; Scala.js has one thread.
- Tests cover the pool (limits, locks, failures, idle threads) and the number of requests in flight in a scan.

## Alternatives and why not

- More threads for every query: changes local queries, and needs a guess of how slow the store is.
- Reading ahead apart from decoding: needs a uni API and a release, and holds bytes that no budget counts yet.
- Virtual threads for tasks: Native has none, and the thread-local buffers of uni would be made per task.

# Durable queries in `wvlet server`

## Goals

- A long query on the cluster of `wvlet server` goes on when a worker is lost, without starting over, and when the server restarts.
- Queries expected to take 10 minutes or more get this by themselves, once the operator names a folder on an object store.

## Background

- The engine has `durable` exchanges, a journal, and `ClusterCoordinator.resume`. Nothing in the server sets an `ExchangeStore` or calls `resume`.
- Only tasks made of scans, filters, and projections are replayable. Under `durable`, a lost worker with a join or aggregation task whose readers had started still restarts the query. Running stage by stage avoids that, because no reader starts before its input committed.
- `--cluster-mode cluster`, `use device cluster`, and a queue with the target `cluster` force the mode. Forced queries aren't sized today, so the 10-minute rule never applies to them.
- What a crash leaves in the exchange store is never deleted today.

## Design

Lane: Standard, pre-approved by the user on 2026-12-26 (sixth run of the goal).

User flow: an operator adds `--cluster-exchange s3://bucket/folder` to the server and gives the server and each worker host credentials for it. The server starts only if it can use the folder, and a worker joins only if it can. Users change nothing; the query's engine plan says `durability durable`.

- **How workers learn the location:** the server answers a registration with the location (root, region, endpoint), and the worker opens and tests it with its own credentials before it registers again. No credential is sent, and workers need no new option.
- **Early errors:** a test writes, reads, lists, and deletes a small object, and checks that a conditional write is refused for an existing object.
- **Which queries:** the existing rule. A forced cluster query is sized too when there is a location. `--cluster-durable-after` (default 10 minutes) lets an operator change the limit, as the estimate only knows the input size.
- **Durable queries run stage by stage**, and the server reads the result once the last stage committed.
- **Cleanup:** a finished query's folder is deleted in the background, and once more after a while for what late tasks wrote. A running query renews an `_alive` object. Folders with the name of a query and no sign of life for a day are deleted, at start and every hour. Nothing else under the location is touched.
- **Access:** the location holds rows of all users' queries. The server refuses one that overlaps `--allow-remote` or `--job-log`, or DuckDB's external access.
- **Restart (second PR):** what a resume needs (query id, owner, request, result columns) goes in the query's journal, so the job store's format stays as it is. Only a query whose rows come straight from the cluster can resume. The owner's access is checked again.

## Alternatives and Why Not?

- **A worker option for the location:** every host would have to match the server, and a mismatch would show in the middle of a query.
- **The location in each lease:** a worker without access would fail tasks instead of not joining.
- **Requeue only the running tasks while streaming:** a reader that took rows of a task that isn't replayable can't switch to another attempt.
- **A lifecycle rule of the bucket as the only cleanup:** it would delete the data of running queries.

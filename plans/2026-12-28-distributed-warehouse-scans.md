# Workers scan the tables of an Iceberg warehouse

## Goals

- A query on a table of the `warehouse` folder runs on the cluster, at the snapshot it was planned with. Today it stays on the server, and so gets no durable mode either.

## Background

- A worker re-opens a source from values (`SourceDescriptor`). An Iceberg table named by its path has them since codec version 9: its metadata file, and the size and time of each file. A warehouse table (`ManagedTable`) has none, only because it holds more than its path.
- Writes of a warehouse table already run on workers, and fall back to the server when a worker doesn't see the folder.

## Design

Lane: Standard, pre-approved by the goal's seventh run.

- The planner pins a warehouse table as it pins a path: the query reads a plain source at one metadata file, with the table's declared keys. The descriptor and the codec don't change.
- Toggle `distributed_warehouse_tables`, on.
- The version that a write checks for conflicts is still taken before the pin, so a commit in between is a conflict and never a lost update.
- A worker that has no such metadata file is at fault, not the query: the query runs again without that worker, and when no other worker has the table, the server plans it again without the cluster, and the query's details say why. Later queries on the table stay on the server for 10 minutes. Without this, a warehouse on the server's own disk, whose queries work today, would fail.
- No credential is involved: a warehouse is a folder. The access check runs on the query before planning, so it is the same on the cluster.

## Alternatives and Why Not?

- Fail with an error that names the folder, as for other local files: it breaks queries that work today.
- A descriptor of its own for warehouse tables: it would hold the same values.

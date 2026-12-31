# Send the marker of an Iceberg REST write again after a lost connection

## Goals
- A write to an Iceberg REST catalog survives a connection that S3 closed while Wvlet was uploading the write's marker file.
- Every other PUT behaves as today.

## Background
- #4229 sends the upload of a new file again only if nobody else can use its name. The marker `data/<write id>.writing` was left out: a coordinator that takes over a durable write puts it again, and the end of the write deletes it.
- The data files that uni writes with vended credentials were left out too, as uni's names have only 32 random bits.

## Design
Lane: Standard, direction approved in advance.

- The marker is put with `LogStorage.putNew`. It is always empty, only coordinators and workers of the same write read it, and commits check the table's UUID besides the marker. So a put that lands after the marker was deleted leaves an empty file that nobody reads. A coordinator that was paused before its first put leaves the same file today.
- uni chooses the names of the data files in a private field of its writer, and no option changes them. The fix is in uni: a UUID per writer. Wvlet can send these files again once it uses a uni release with that.
- No Lean model changes: the marker isn't in the model of the write protocol, whose steps stay as they are.

## Alternatives and Why Not?
- A marker name for each coordinator: workers would need the name of the coordinator that leased their task, which changes the lease, and a dead coordinator's marker would stay.
- Writing the data files in Wvlet, and committing them with uni's `IcebergFileCommit`, for vended credentials: it can't write partitioned tables, and it doesn't give out the credentials of a table that is being created.
- `If-None-Match` on uni's data files: a refused second put can't tell our own first one from another writer's file.

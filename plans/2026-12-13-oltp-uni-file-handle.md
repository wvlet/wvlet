# OLTP log and sorted runs on uni file handles

## Goals

- Close the gaps #3119 and #3111 left in wvlet-oltp, now that uni 2026.12.3 has `FileSystem.openFile` handles and an incremental `CRC32`.
- Make each group commit one append and one `datasync()` on an open file, instead of reopening, fsyncing and closing the segment.
- Lift the 2 GB cap on a sorted run.

## Background

- `SegmentCommitLog` (and `LogNode`, which keeps its records in one) appends each group with `writeBytes(Append, sync)`: an open, a full fsync, and a close per commit.
- A torn tail is repaired by rewriting the segment's valid prefix to a temporary file and `atomicReplace`.
- `SortedRun.write` builds the whole run in one `ByteBuffer` to compute its CRC, and `read` loads the whole file, so a run can't pass 2 GB.
- All OLTP I/O must stay on uni so the module builds on Scala Native.
- The M6 simulator's `SimFileSystem` implements `FileSystemBase`; it must model the new handle's durability (unsynced appends lost or torn on a crash, a truncate landing or not).

## Design

- Lane: Express — a dependency bump and an internal I/O change with no format or behaviour change; the launch prompt authorized merge.
- Bump `UNI_VERSION` in `build.sbt` and `project/plugin.sbt` together; keep sbt-scala-native in step with uni.
- `SegmentCommitLog` keeps the last segment open as a `FileHandle`: an append writes the group and calls `datasync()`; a new segment is opened with `CreateNew`, and the directory is synced once for its name; `close()` closes the handle.
- A torn tail is cut in place with `truncate(n)` followed by `datasync()`; the temporary-copy repair and its cleanup go away.
- `SortedRun.write` streams entries through a small buffer to a temporary file handle, updating an incremental `CRC32`, then syncs, moves it into place and syncs the folder as before; `read` checks the CRC and decodes in chunks. The file format is unchanged.
- `SimFileSystem` gets a handle whose appends and truncates are unsynced until `sync`/`datasync`, with the same crash points as `writeBytes`.
- Tests: the existing oltp suites on the JVM and Native, the M6 seed set, trace conformance, plus a sorted run written and read across several buffer chunks.

## Alternatives and Why Not?

- Keep `writeBytes(Append, sync)`: measured parity on spark2 in #3119, but it pays an open/close and a full fsync per commit; the handle is the API uni added for this.
- Write sorted runs with `writeStream`: no handle-level sync, and the simulator doesn't support streams.

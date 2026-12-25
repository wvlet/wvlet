# Distributed writes (D16)

## Goals

- `save to`, CTAS, and `append to` write their files in cluster tasks, so one writer no longer limits a large ETL query.
- The target changes in one commit made by the coordinator, or not at all, whatever attempts retry, duplicate, or run late.

## Background

- Today a write statement doesn't use the cluster at all: its query and its write run on the coordinator's engine ([distributed.md](../design/distributed.md), Scope of v1).
- The exchange already has first-commit-wins task commits. A write needs more: its output outlives the query, other writers change the same target, and a commit's answer can be lost.
- Every target already has an atomic commit except a plain Parquet folder: L-Store appends to its log, Iceberg swaps its metadata file.

## Design

Lane: Standard. The user approved the direction and auto-merge on 2026-12-22, and design notes in this track need no approval.

- A write is the last stage of the query. Each task attempt writes files named by the write, its attempt, and a number, so no two attempts share a name.
- The attempt sends its file list with the commit it already sends. The coordinator keeps the list, so losing the worker afterwards costs nothing.
- The coordinator publishes the lists of the committed attempts in one target commit, once every task committed.
  - The commit is checked against the target as it was when publishing began, not when the query did. This is the conflict window of the coordinator write.
  - Cancelling works until publishing begins. After that, the target decides the outcome.
- When the commit's answer is lost, the coordinator asks the target whether the write's id landed before it tries again, and deletes nothing until it knows.
- Cleanup deletes the write's files that no commit names. A file a late attempt writes after the cleanup is never visible, and is left to the target's orphan cleanup.
- Statements the workers can't write stay on the coordinator, with the reason shown: keyed appends, merges, tables with constraints or defaults to check, and CSV or JSON files.
- Parquet folders: files are written in a hidden folder next to the target, and one rename makes it the target, which must be new or empty. An append renames into a sub-folder.
  - The syntax is a trailing slash: `save to 'dir/' with format: 'parquet'`. The local engine writes the same layout, as one file.
  - A folder on an object store stays unsupported, as nothing there renames in one step. Iceberg and L-Store are the answer for those.
  - When a worker doesn't share the path, the coordinator writes, and the query details say so.
- Order: the Lean model and `WriteCommit`, Parquet folders, L-Store, Iceberg, then docs and the measurement.

## Alternatives and Why Not?

- Return the file lists as rows of the root stage, as Trino does: a lost worker would take a committed task's list with it, and the task would write again.
- Check conflicts from the query's start: a `save to` would fail on commits that the coordinator write accepts today.
- Write to a staging folder and rename it: object stores have no atomic rename.

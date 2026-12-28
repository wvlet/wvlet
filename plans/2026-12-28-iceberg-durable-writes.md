# Iceberg writes go on after a server restart

## Goals

- A durable `save to` or `append to` of an Iceberg table, in a warehouse or a REST catalog, is finished by a restarted server, and its rows land once.
- When nobody can tell whether the write landed, it fails and keeps its files.

## Background

- Folders and L-Store tables can already be finished by another coordinator, because the target takes a write id once (`WriteTakeover.lean`). An Iceberg table had nothing to recognize the write by.
- Two coordinators may send the commit at the same time: the old one may only be paused.

## Design

Lane: Standard. The direction was approved with the work item.

- uni 2026.12.17 adds `IcebergCommitId`. Each try of a commit looks for the id in the table version it builds on, so the check and the commit are one step.
- The id is the write id under the summary property `wvlet.write-id`, with the table's UUID and its last sequence number when publishing was decided. That number is the version that `decision/publish` already records, so no record changes its format.
- A missing sequence number after the recorded one is an expired snapshot that may have been the write's. The commit is then not sent.
- An Iceberg target of a durable write answers `NotSent` instead of `Refused`: a paused coordinator may still land the commit, so no file may be deleted.
- `WriteTakeover.lean` gets a `forget` event and the rule that a commit is sent only when the target still knows the ids since the recorded version.

## Alternatives and Why Not?

- Only the summary property, without a snapshot id made from it: a REST catalog may drop properties it doesn't know.
- Look for the id once before the commit: another coordinator can land it between the look and the commit.
- Resume a replace that reads its own table: the version it read is known only to the first process.

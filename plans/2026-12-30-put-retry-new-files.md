# Send the upload of a new file again after a lost connection

## Goals
- A table write survives a connection that the object store closed while Wvlet was uploading a new, uniquely named file.
- Every other PUT behaves as today.

## Background
- uni takes errors such as "Broken pipe" as final, and #4208 sends only GET and HEAD again, since a write that failed may have landed.
- For a name that only one writer uses, a second PUT writes the same bytes to the same place, so it doesn't matter whether the first one landed.
- The user decided on 2026-12-30: "New files only".

## Design
Lane: Standard, direction approved in advance.

- `LogStorage` gets `putNew` and `putNewStream`, which a caller uses to say that the name is its own. The default is one plain put. Stores opened by the engine send it again after a lost connection, up to 4 attempts, and stop when the query is cancelled.
- Callers that opt in, each checked in the code:
  - data files of L-Store and Iceberg tables: write id, task, and an attempt number that is never given twice; or the id of the changeset
  - partition sets: the id of the changeset
  - manifests and manifest lists that uni writes for a commit to an Iceberg REST catalog. uni opens that store and has no way to say "new", so the code that opens the catalog names these files by uni's name pattern
- Not opted in, as their names aren't one writer's alone: exchange segments, workspace objects (named by the request), the staging record, hints, and the marker of an Iceberg write (a coordinator that takes over writes it again), and the data files that uni writes with vended credentials (their names have only 32 random bits).
- No Lean model changes: they model a file as written by one attempt, and a repeated put of the same bytes by that attempt is the same step.

## Alternatives and Why Not?
- Every PUT without a condition: a slow first PUT could overwrite a later one of the same name.
- In uni: needs a uni release.

# Keep the files of an old version that a command is about to name

## Goals

- `restore table`, clone, `create snapshot`, and `create branch` never commit a reference to files that an expiry pass deletes.

## Background

- These commands check that the version is retained, then commit. The commit rules see only the log, and the floors are outside it, so a pass can record a higher floor and delete the files in between.
- Reproduced by suspending each command and a pass at every pair of storage calls: all of them lose files on `develop`.
- A command already writes its operations to `staging/<attempt id>` before it commits, and garbage collection already discards changesets left open for the grace period.

## Design

Lane: Express. A fix with a clear diagnosis, pre-approved under the goal.

- Pin, then check, then commit, as Iceberg exports do. The staged changeset is the pin, and a new branch's own `branch.json` is its pin.
- A pass records its floors, then reads the pins, then reads the heads again. The order matters: a pin goes away only after its commit.
- No stored-format change: expiry reads files that exist today. A pass run by an older build doesn't read them, so mixing builds keeps the old gap.
- Lean first: `Reuse.lean` proves that every pass finds the pin or the commit.

## Alternatives and Why Not?

- **Check again after the commit and undo.** Readers see the broken table meanwhile, and a crash leaves it.
- **Put the floors in the log, so commits check them.** Changes the stored format.
- **A temporary subscription as the pin.** It shows up in `show subscriptions`, and its drop has the same ordering problem.

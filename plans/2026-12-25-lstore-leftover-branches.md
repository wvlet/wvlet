# L-Store: a leftover branch doesn't stop expiry

## Goals

- One branch left by a crashed `create branch` no longer fails every expiry pass of its database, and the user learns which branch to drop.
- A truncation never deletes the log that a branch created meanwhile starts from.

## Background

- `create branch` puts `branch.json`, then checks that the fork is retained, and drops the branch when it isn't. A crash between the two leaves a branch whose fork may have expired.
- Every pass opens all branches and reads the partition sets each one keeps, so one that can't be read fails the pass.
- A truncation lists the branches once, before it commits its horizon. A branch created in between passes its creator's check and then can't be opened. The race test reproduces this, also for a fork above the horizon but below the new root.

## Design

- Lane: Express. A bug fix with a clear diagnosis and no change in the stored format.
- A branch that can't be opened is left out only when the log is truncated past its fork, no floors are recorded for it, and nothing was ever stored in its own folder.
- A branch that opens but inherits expired partition sets keeps everything else it reads. A missing set counts as expired only when the parent no longer retains the fork and no floors are recorded for the branch. Passes record none for such a branch, so a finished one is told apart.
- Any other branch that can't be read still fails the pass, so damage is never taken for a leftover.
- Passes name such branches in a warning and in `call expire()`.
- A truncation lists the branches again after its horizon and roots are written and before it deletes a batch, and skips this time when a new branch needs the log.

## Alternatives and Why Not?

- Drop the leftover branch automatically: its creator may only be suspended, and dropping is the user's decision.
- Leave a branch with expired sets out entirely: a user may have written other tables to it.

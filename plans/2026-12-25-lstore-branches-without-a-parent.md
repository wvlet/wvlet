# L-Store: a branch whose parent was dropped doesn't stop expiry

## Goals

- `create branch b` from `p`, racing with `drop branch p`, no longer leaves a branch that fails every expiry pass.
- When the creator is still running, it fails with a clear error instead of reporting a branch that nobody can open.

## Background

- `drop branch p` lists the branches that start from `p`, then deletes `branches/p/branch.json`. A creator that puts `b` in between isn't seen.
- Branch ids are unique, so once `p` is deleted, `b` can never be opened again.
- #3890 made passes leave out leftover branches whose log was truncated, but not this case.

## Design

- Lane: Express. A bug fix with a clear diagnosis and no change in the stored format.
- The creator checks that every branch it starts from is still there, before it records the floors and again last. If one is gone, it removes the new branch and fails.
- Passes leave `b` out only when its parent, or a parent further up, is gone, no floors are recorded for `b`, and nothing is stored in its own folder. The creator of such a branch always fails its last check, so nobody loses a branch they were told exists.
- A branch with recorded floors or commits of its own still fails the pass, and the error names it, so its files stay.
- `wvlet catalog check` reports such a branch instead of failing.

## Alternatives and Why Not?

- Put the parent back when `drop branch` finds a new child: a pass in between would have deleted the parent's files.
- Mark the parent as being dropped before listing its children: closes the last window, but it is a change of the stored format.
- Treat floors that an older build recorded for a leftover branch as unfinished: they look the same as those of a finished branch with a lost file, so expiry could hide damage. `drop branch` is the workaround, and the error names the branch.

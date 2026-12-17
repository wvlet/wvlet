# L-Store workspaces, phase 4: merges and server-side operations

Phase 4 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md) (Merges, Server-side operations). Phases [1](2026-12-15-lstore-workspaces-phase1.md), [2](2026-12-16-lstore-workspaces-phase2.md), and [3](2026-12-16-lstore-workspaces-phase3.md) landed the format, the statements, and the working copy with its line merge (`wvlet.lang.lstore.text`).

## Goals

- Branches of a workspace database merge, with no server and no working copy: three-way per path, by lines for text. Conflicts are staged, listed in `system.merge_conflicts`, and resolved one by one; the merge commits when none is left.
- `rebase`, `revert`, and `cherry-pick` are ordinary commits built from path changes.
- Blame, a hook that lets an agent resolve conflicts, and `branch`, `merge`, and `log` in a working copy.
- Out of scope: table merges. A merge or rebase whose branches changed a table fails and names the table (phase 8).

## Design

### Merge base

- The history is a DAG of `(branch log, seq)`: each version's parents are the version before it (the fork, for a branch's first) and the sources of its `MergeFrom` records.
- Logs are linear, so the ancestors of a version are, per branch log, every seq up to some seq: its **clock**, a map from branch id to seq. The common ancestors of two heads are the pointwise minimum of their clocks. The merge base is the entry of that minimum whose own clock covers all the others; when no entry does, the merge is criss-cross and fails naming the entries. Heads with no common ancestor (a fork of an empty database) merge over the empty version 0.
- A `MergeFrom` records the source's clock where it exceeds the target's (`ancestors`), so a head's clock comes from its own log alone, and dropping a source branch loses none of a head's ancestry. For an agent branch merged once, that is one entry.
- When the base can't be read, the merge is two-way: every path that differs conflicts, with a message saying so. That is a base whose version expired, or one in a dropped branch's log. A dropped log's versions also have no known clock, so when no readable entry covers the others and some entry is in a dropped log, the merge is two-way rather than criss-cross, which is safe in both cases. An older common ancestor is never used instead, since it could silently undo a revert.

### Format

- Operation `MergeFrom` (the next free tag, 23): source branch name, id, and seq, base (branch id and seq, or nil), relations `[[origin branch id, origin id, target id]...]`, ancestors `[[branch id, seq]...]`, and the target version the merge read. Validation checks its shape, that a transaction has at most one, and that no other `MergeFrom` committed on the target after the version read. It is in the reader feature `merge_from`.
- A workspace's **identity** across branches is the branch log and id of the `CreateWorkspace` that made it. A merge that creates the source's workspace in the target records that identity with the new id, so later merges pair them from the target's log alone.
- Relation `merges` (key: the operation's id) in roots' segments and the state hash, each only while it has a row.
- `workspace.main_commits: merges` in a workspace's properties: validation rejects a `PutFiles` or `DeleteFiles` of it on `main` in a transaction without a `MergeFrom`, unless the transaction creates the workspace. Phase 1 didn't add the rule. The rule applies once the database lists `merge_from`, which setting the property adds, so every build that can commit then enforces it. A property an older build set has no effect until then.
- **Retention.** For each live branch `x`, the version of every other live branch's log that `x`'s clock names caps that log's workspace floors and its horizon. Clocks only grow, so a later base of two branches that were live at the pass is at or above one of them. A branch created later at an old version isn't covered: its base may have expired, and the merge is then two-way. An open staged merge caps the source's log at its source version too. The cap reuses the subscription rule (`capFloor`).
- **Reuse.** `ReusesObjects`' source time becomes the time the writer read a *retained* version naming the object, not that version's batch time. Otherwise nothing could be taken by reference from a branch that was quiet for a day and a half. The Lean deletion proof is extended to cover it.

### Merge

- Only paths the source changed since the base matter: `merge3(base, ours, theirs)` per such path keeps ours, takes theirs by reference, writes a line merge, or conflicts. Content, mode, and metadata merge separately.
- **Commit rule.** The merge carries `NoPathChangeSince(target version read)` on every path *the source changed*, not only those it writes: a path both sides changed alike isn't written, and a later revert of it on the target would change the result. With no other `MergeFrom` since the version read, the base is the same as well; a merge of the same source that landed in between would have moved it, and this one would overwrite its resolutions. Under both rules the commit equals the merge at the version before it (Lean). When either fails, the merge runs again.
- A file on one side at a folder of the other is a conflict of that path.
- A workspace created, renamed, or dropped on one side follows that side. The same name created on both sides, a drop against a change, and a name already taken fail the merge with a message, and stage nothing.
- **Staged merges** are numbered records `merges/<target branch id>/<merge id>/<n>.json`, put-if-absent like subscriptions: the first holds the source version and the conflicts, later ones a resolution each, a re-run, or the end. Two agents resolving different paths never lose one. The clean part isn't stored: the commit merges again at the target's head with the resolutions, so a moved target needs no special case, and a resolution of a path whose sides changed is dropped and the conflict reopens. The commit's `tx_id` is the merge id, so it lands at most once.
- A staged merge expires one grace period after its **first** record, whatever was resolved since, so every object uploaded for a resolution is younger than the grace period at the commit. The commit checks it, garbage collection then removes the merge, and it has to run again. When an expiry pass that raced its creation expired the source version, the commit fails and says to merge again.

### Statements

| Form | Meaning |
| --- | --- |
| `merge branch b [into main] [with message: '…']` | Merge into the current branch, or the one named |
| `from system.merge_conflicts` | One row per conflict of the open merges of this branch, with the text with markers |
| `resolve docs/'a.md' using ours \| theirs \| base \| '<local file>'` | Resolve one path; the last one commits |
| `abort merge ['<merge id>']` | Drop a staged merge |
| `rebase branch b onto main [as c] [with squash: true]` | Replay `b`'s changesets on a new branch |
| `revert changeset 12[.1]`, `cherry-pick changeset 12[.1] [from branch b]` | One commit each; conflicts stage |

## PR split

1. This note and Lean: `MergeBase.lean`, `Merge.lean`, and the reuse rule in `Workspace.lean` (proofs only).
2. Format: `MergeFrom`, `merges`, `workspace.main_commits`, the retention pins, the reuse time, the spec, golden database `merge-from-1`, and the traces with their replay.
3. The merge engine, staged merges, and `system.merge_conflicts`.
4. Statements and CLI of merge, resolve, and abort, with docs and the skill.
5. Rebase, revert, and cherry-pick.
6. The working copy: `branch`, `merge`, `log`, and reuse by reference for renames.
7. Blame, and the resolver hook.

## Alternatives

- **`MergeFrom` without `ancestors`.** Smaller, but finding a base then reads the logs of every merged branch, and a dropped one loses ancestry that a later merge needs.
- **Staging the merged operations in `staging/<tx_id>`**, as the parent plan has it. They are stale once the target moves, and one file can't take two concurrent resolutions.
- **A recursive virtual base for criss-cross merges** (git's). Left to phase 8; `cherry-pick` gets a user past one.
- **Pinning single versions instead of capping floors.** It keeps less history, but needs a second kind of pin in floors, `check`, and the proofs. A stale branch already holds its parent's log back today.

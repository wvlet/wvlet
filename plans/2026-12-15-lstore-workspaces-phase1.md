# L-Store workspaces, phase 1: format and Lean model

Phase 1 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md). That plan holds the survey, the full design, and later phases; this note records only what phase 1 settles and how it is split.

## Goals

- Settle the on-disk form of workspaces before format 1.0: entries, the operations that change them, the conditions writers commit under, and the deletion rule that makes reuse by reference safe.
- Prove the rules first in `WvletFormal/LogCatalog`, so the Scala codecs and the expiry change replay a model rather than define one.

## Background

- Origin/main (2026-12-15) uses operation tags 1–18 and condition tags 1–2, so the plan's provisional tags 19–22 and condition tags 3–4 are free. No open PR touches L-Store.
- Tables and workspaces normally live in separate databases. Phase 1 designs for workspace-only databases and never needs a file commit and a table write in one transaction.
- Two-phase deletion changes expiry for every object of a database that lists `workspaces`. Table-only databases keep today's expiry.
- The changesets phase 1 set the precedent: the Lean PR adds proofs only, and the PR with the Scala code adds the trace cases that replay it.

## Design

Lane: Standard. It changes the L-Store format (a stored format and deletion of data files), so merging waits for the user's approval. The launch prompt carries the approved plan, so work proceeds.

- **PR split.**
  - PR 1 (Lean, proofs only): a new `Workspace.lean` with path uniqueness, `NoPathChangeSince`, and two-phase deletion with reuse; `design/formal-verification.md` lists it.
  - PR 2 (format): reader feature `workspaces` (the format requires a reader feature for new operation tags; older builds then refuse to open, not only to write), operations 19–21 (`CreateWorkspace`, `PutFiles`, `DeleteFiles`) and 22 (`CommitMessage`), condition tags 3–4, the relations, segments, and state hash, the `design/lstore-format.md` rows, trace cases replayed against the Scala code, and golden database `workspaces-1`.
  - PR 3 (expiry): mark and sweep under `gc/marks/<n>` for databases that list `workspaces`, orphans, and `check`.
- **`MergeFrom` waits for phase 4.** The launch prompt scopes phase 1 to the three entry operations and `CommitMessage`. Merge semantics may still change while phase 4 is built, so `MergeFrom` becomes a later reader feature (the plan's Risks already name this option).
- **Paths (Lean).** A path is a list of segments. A workspace state never has two entries at one path, nor a path that is a folder of another. `PutFiles` and `DeleteFiles` keep this, and the versioned rows read at every version equal the state after replay (`read_replay`, reused).
- **`DeleteFiles`.** A named path with no entry fails, and so does a prefix with no entry under it, so a typo never commits silently. A workspace restore therefore leaves out its `DeleteFiles` when the workspace has no entries.
- **`NoPathChangeSince` (Lean).** When it holds, every path it names has the same entry at the head as at the base. Two transactions from one base that write a path the other's condition names can't both commit.
- **Two-phase deletion (Lean).** One object's history: each commit that names it, the batch time it was read live at (its upload, or the `ReusesObjects` source), a mark, and a sweep at least one grace period later that sees no commit naming it since the mark. Under the grace rule (a commit lands within the grace period of the version it read), no version retained at the sweep or committed after it names the swept object. Pack objects are objects: an entry names a pack whatever its offset, so the same theorem keeps packs.
- **What Lean takes as given.** The mark pass's contract (it marks no object that a head at the mark, a later version of an entry committed by then, or a version retained at the mark names) and monotone retention (floors only rise) are hypotheses. No existing theorem proves them for heads and forks; PR 3's traces replay them against the expiry code.

## Alternatives and Why Not?

- **One PR for Lean, format, and expiry.** Each needs its own review, and the combined diff would be too large.
- **`MergeFrom` in phase 1.** It completes the 1.0 operation set, but fixes merge records before merges exist.
- **Model branches and forks concretely in the deletion proof.** It would re-prove linear-log facts that `Expiry.lean` and `FullRoots.lean` already cover; the new risk is the grace arithmetic across reuse chains.

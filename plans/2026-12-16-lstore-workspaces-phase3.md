# L-Store workspaces, phase 3: the working copy

Phase 3 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md) (see its Working copy section). Phases 1 ([2026-12-15-lstore-workspaces-phase1.md](2026-12-15-lstore-workspaces-phase1.md)) and 2 ([2026-12-16-lstore-workspaces-phase2.md](2026-12-16-lstore-workspaces-phase2.md)) landed the format, the statements, path changes, and the non-sync `wvlet workspace ls|get|put|rm|log|diff` CLI.

## Goals

- People and agents edit a workspace branch as a local folder with normal tools, and sync it with `wvlet workspace clone | status | diff | commit | pull | checkout | resolve`.
- A commit is a commit plus a push: it lands on the branch, or fails as a non-fast-forward push does, and never overwrites another writer's change.
- A line differ and a three-way line merge (diff3) in a cross-platform library, used here by `pull` and in phase 4 by merges, rebases, reverts, and blame.

## Design

- **Text library** (`wvlet-lstore`, package `wvlet.lang.lstore.text`, pure Scala on JVM, JS, and Native, with no dependency on wvlet-lang):
  - `LineDiff`: lines keep their terminators (`\n`, `\r\n`, or none on a last line), so line endings and a missing final newline survive a merge. The diff is a histogram diff (git's `--diff-algorithm=histogram`), with a Myers diff for regions where every line repeats too often; `unified` renders git-style hunks.
  - `Diff3.merge(base, ours, theirs)`: aligns both sides with the base, takes the side that changed a region when the other didn't, takes a change made identically on both sides, and otherwise writes a git-style conflict (`<<<<<<< ours`, `||||||| base`, `=======`, `>>>>>>> theirs`). Changes that touch or overlap the same base lines conflict, as `git merge-file` does.
  - `TextLines.isText`: a content type of `text/*`, JSON, YAML, CSV, or markdown, or none, and valid UTF-8 without NUL, up to 16 MB.
- **Working copy** (`WorkingCopy` in the engine's L-Store package, file I/O through uni, so JVM, JS, and Native share it):
  - `clone <db> <workspace> <dir> [--branch b] [--at v]` writes the files of one version and `<dir>/.wvlet/workspace.json`: database, workspace key and id, branch name and id, base version. `<dir>/.wvlet/index.json` holds, per path of the base version, its SHA-256 and mode, and the size, mtime, and SHA-256 of the local file when last hashed.
  - `status` lists added, modified, and deleted paths against the base. A file whose size and mtime match the index keeps its hash, unless its mtime is within 2 seconds of the index's write (git's "racily clean" rule); others are hashed.
  - `diff [path...]` prints a unified diff of text files against the base version, and "Binary files differ" otherwise.
  - `commit -m <message>` commits `PutFiles` / `DeleteFiles` / `CommitMessage` under `NoPathChangeSince(base, changed paths)`. Every uploaded byte is hashed as it is read. A conflict fails with a message to run `pull`. After the commit, paths that other writers changed between the base and the new version are written into the folder (they had no local edits, or they would be in the conditions), and the new version becomes the base.
  - `pull` brings the folder to the branch head: per path, the side that changed wins; both sides changed a text file → `Diff3`, with conflict markers on overlap; binary, delete against modify, or file against folder → the local version stays and the path is a conflict. Conflicts are kept in `.wvlet/conflicts.json`; `commit` refuses while any remains, `resolve <path> [--theirs]` clears one (and with `--theirs` writes the head's version), and a text conflict with markers left refuses `resolve` too.
  - `checkout <branch>` switches the folder to another branch's head, refusing while local changes or conflicts exist.
  - Every command checks that the branch name still has the recorded id and the workspace key the recorded workspace id; a re-created branch or workspace fails with a message to clone again.
  - `.wvletignore` uses git's ignore syntax (comments, `!` negation, a trailing `/` for folders, a leading or inner `/` to anchor, `*`, `?`, `[...]`, `**`). `.wvlet/` and `.git/` are always ignored. As in git, ignoring applies to untracked paths only.
- **CLI**: the commands above under `wvlet workspace`, taking `--dir` (default: the current folder). The phase 2 commands keep their `<database> <workspace>` arguments; `diff` without them diffs the working copy.

## Lean

The plan's Lean section asks nothing of phase 3: `NoPathChangeSince` was modeled in phase 1, path-level merges come with phase 4, and diff3 is checked against `git merge-file` instead of modeled. Property tests cover what the merge function promises: a side equal to the base yields the other side; identical sides yield that side; the result is symmetric up to the ours/theirs labels; edits to disjoint, non-adjacent regions merge without conflict and contain both edits.

## PR split

1. This note and the text library (`LineDiff`, `Diff3`, `TextLines`), with property tests and `git merge-file --diff3` fixtures recorded in the repository, so CI needs no git.
2. `WorkingCopy`, `WvletIgnore`, and the `LogWarehouse` commit of a working copy's changes, with tests on a local database: clone, edit, commit, a concurrent commit, fast-forward of untouched paths, pull with a conflict, resolve, commit, checkout.
3. CLI commands, website docs, `for-ai-agents.md`, and the bundled skill.

## Deferred

- `--lazy` clones (fetch on first read) move to phase 5 with the mount daemon, which needs them.
- Reuse by reference (`ReusesObjects`) for renamed or copied files: phase 4 needs it for merges, and the working copy adopts it there. Phase 3 uploads renamed files again.
- `branch`, `merge`, and `log` inside a working copy: they mirror phase 4's statements.

## Alternatives

- **Myers diff only.** Simpler, but it aligns on frequent lines (blank lines, `}`), which gives worse hunks on markdown and code; git's histogram diff avoids it, and the plan asks for histogram.
- **The working copy in the CLI module.** The phase 5 daemon and Treasure Work need it without the CLI, so it lives in the engine next to `LogWarehouse`.
- **A binary index** (git's). JSON keeps it inspectable; the size is fine up to the in-memory scale of phases 1–6 (10^5 entries).
- **Writing `<path>.theirs` files for binary conflicts.** It pollutes the folder and gets committed by accident; `resolve --theirs` gives the head's version on request.

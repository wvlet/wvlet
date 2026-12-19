# L-Store workspaces, phase 6: the git bridge

Phase 6 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md) (Source code and GitHub sync). Phases 1–4 landed the format, statements, working copy, and merges; the changesets feed ([2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md)) gives `system.changesets`, path changes, and subscriptions. Phases 5 (mounts) and 7 (scale) run in parallel.

## Goals

- A source workspace syncs both ways with a git remote: GitHub, or any repository `git` can push to. People keep git and pull requests; agents keep branches, merges, and statements on L-Store.
- Export writes one git commit per changeset (checkpoints folded), so git log, blame, and bisect follow L-Store's commits. Import turns each git commit into one changeset.
- Every commit crosses once. A crash at any step, a re-run, or two syncs at once never duplicate a commit or loop it back.
- `git clone 'wvlet::<database>#<workspace>'` works, with `fetch` and `push`, through `git-remote-wvlet`.
- Source workspaces keep history forever: `retention.days = inf`.
- Out of scope: a scheduled sync in `wvlet server` (a follow-up), GitHub's merge structure on import (first parent only), symlinks and submodules (skipped), and keeping the sha of signed or merge commits that git pushed in.

## Background

- A changeset is `(version, tx ordinal)` with author, batch time, and `CommitMessage`. Imports and exports read and write only these, plus path changes (`LogWorkspaces.txChanges`).
- Merges refuse branches that changed a table (`lstore-format.md`, Reading the merge). Branch names match `[a-z_][a-z0-9_]*` (`LogBranches`), so git branch names need a mapping.
- A workspace with `workspace.main_commits = merges` takes file changes on `main` only through merges.
- No release contains L-Store yet, and #3368 removed every protocol feature for 1.0, so a format change before the release updates the spec and adds a golden database, with no feature for older builds.
- `"Infinity"` already parses as a `retention.days` value, but the window arithmetic overflows (`LogSystemTables`' restorable-until adds it to a time), and `set_retention` writes it back as `Infinity`.
- Library code does I/O through uni on every platform. uni has an HTTP client (`HttpSyncClient`, as the Slack connector uses) but no process spawning, so running `git` belongs to the CLI.
- No Lean model covers sync: it adds no commit rule. The table in `design/formal-verification.md` is unchanged.

## Design

Lane: Standard (new CLI commands, a retention rule, a merge rule, and a new binary). The user authorized auto-merge for this phase's PRs on 2026-12-19, after CI and quick-review.

### User flow

- An operator makes a source workspace (`wvlet workspace create <database> <workspace> --template source`: `main` takes merges only, history kept forever), then runs `wvlet workspace sync <database> <workspace> --remote github.com/org/repo`.
- The first round imports the remote branch's history into an empty workspace, or exports the workspace's history into an empty repository. When both have history, it refuses unless `--allow-unrelated`, which merges them two ways (every differing path conflicts).
- Agents then commit on branches and merge into `main` while people push to GitHub. Each round imports new git commits, merges them into `main`, and exports `main`'s new changesets. `--every 10m` repeats rounds; `--follow` also exports as soon as a changeset lands.
- A round prints what it imported, exported, and skipped. A merge conflict stays staged as any merge's does; `system.merge_conflicts` and `resolve` settle it, and the next round exports the result.
- A developer who prefers git against L-Store directly runs `git clone 'wvlet::s3://bucket/db#src.repo'`, commits on a branch, and `git push`es it; a push to a moved branch is rejected, so they pull first.

### Identity and cursors

- Export trailer: `Wvlet-Changeset: <database id>/<branch id>@<version>.<tx ordinal>`, naming the last changeset the commit holds. Import trailer in the changeset's message: `Git-Commit: <sha>`.
- **One walk gives both cursors.** A round walks the remote branch's first parents back to the newest commit that either has this database and branch's export trailer, or is a sha that `$git` records as imported. Commits above it are imported; `main`'s changesets after the one it maps to are exported. A crash after a push re-reads the pushed trailer.
- **The `<workspace>$git` table makes imports exactly once.** Each import commits its paths, its message, and a `$git` row (sha, direction, remote, git ref, the changeset, the author and committer lines, skipped paths) in one transaction, under `NoFileChangeSince` on `$git`, so two importers of one commit can't both land. Exports append rows after the push, recording each commit's group of changesets.
- `$git` rows and both cursors are scoped by the remote's URL (without credentials), so one workspace can sync with several repositories. Each branch creates its own `$git` table when it first needs one.
- A crash after a push and before its bookkeeping is recovered by the next walk: it appends the `export` rows of the trailer commits it finds unrecorded.
- `$git` tables are sync bookkeeping, local to each branch: merges, rebases, reverts, and cherry-picks leave them out, where any other changed table fails. A pick (and so a rebase) may carry `AddFiles` or `AttachPartitionSet` of a `$git` table: it takes the files and leaves the row out. Table names ending in `$git` are reserved for this; `create table` refuses them. This changes the spec's merge rule.
- Imported changesets are never exported, and exported commits are never imported, by their trailers.

### Export

- `main`'s changesets after the cursor that changed the workspace, in commit order. Checkpoints (no message) fold into the next changeset with one; a trailing run exports as one commit titled with its count.
- Author from the transaction's author (`Name <email>`, or a `noreply` address made from it), time from the batch time, committer the sync's identity. Two exports of the same group give the same sha; groups already exported are read from `$git`, never recomputed.
- A merge of `github_<branch>` into a `main` that had no other change since the export cursor (and whose workspace then equals the import branch's at the merged version) exports nothing: `$git` maps it to the imported sha, and the cursor walk treats that sha as its export. A merge with changes on both sides exports as a git merge commit whose second parent is the imported sha, so the push is a fast-forward.
- The first export's parent is the imported tip, or none on an empty repository.
- The push is a compare-and-swap on the ref. When the remote moved, the round imports first, then exports again.

### Import

- First-parent commits above the cursor, each as one changeset on branch `github_<branch>` (the git name lower-cased, other characters as `_`, with a short hash when that changed it), forked from `main` at the first round; then one merge into `main`.
- Before importing, the import branch takes `main`'s state (a merge of `main` into it, clean because it has nothing unmerged), so a human commit on top of an export maps to itself instead of coming back as an extra merge commit.
- With `--allow-unrelated`, the import branch forks at the workspace's creation version (where it is empty), so the merge sees both sides as additions. A root commit's import replaces the branch's tree.
- Symlinks, submodules, and paths the workspace refuses are skipped with a warning, recorded in the `$git` row, so one such commit never blocks later rounds.

### Transports

- Git objects (blob, tree, and commit hashing with SHA-1), fast-import streams, fast-export parsing, trailers, and the sync itself are pure Scala in `wvlet-engine` and run on every platform.
- A `GitRemote` interface: read a ref, fetch commits after a sha, push commits with an expected old value.
- **Local git** (JVM and Native CLI): a bare mirror under the cache folder, with `git fetch`, `git fast-export`, `git fast-import`, and `git push --force-with-lease`. It serves any URL git can push to, including local bare repositories in tests. Process spawning sits behind a compat trait in `wvlet-cli-core`.
- **GitHub Git Database API** (every platform, through uni HTTP): blobs, trees with `base_tree`, commits, and refs; it uploads only changed blobs and needs no clone, so it runs in a sandbox. It paces itself to GitHub's limit of about 80 content-creating requests a minute, waiting and retrying, so large rounds are slow but finish.
- `--via git|api`. The default is git when a `git` binary is on the path, else the API. The token comes from `GITHUB_TOKEN` or the profile, and is never written to a commit, a mirror's config, or `$git`.

### LFS

- On export, a file over the LFS threshold (`--lfs-threshold`, 50 MB by default; GitHub refuses 100 MB) becomes a Git LFS pointer when the repository's `.gitattributes` tracks it, after an upload through the LFS batch API. The pointer's oid is the entry's SHA-256, so an unchanged file needs no upload. Without LFS, such a file is skipped with a warning.
- On import, a pointer is resolved through the batch API to the real bytes, so the workspace holds files, not pointers. An unreachable LFS server fails the round, and the next round retries.

### Sync loop

- `wvlet workspace sync <database> <workspace> --remote <url> [--branch main] [--via git|api] [--every 10m] [--follow] [--allow-unrelated]`. One round without `--every` or `--follow`.
- `--follow` waits on a subscription of the workspace (`git_<remote hash>`) through the changes feed's tail read, runs a round per wake plus a remote check every `--every` (1 minute by default), and advances the subscription after each round's push, so it never goes stale while the loop runs.
  - The hash covers the workspace, the remote's URL without credentials, and the branch, so each pair of a workspace and a branch has its own subscription. Subscriptions can follow a workspace (`create subscription s on docs`), waking on its commits.
  - The subscription advances to the version the round started from, so a round's own import merge wakes one more round, which finds nothing. A commit that lands during a round is never skipped.
  - A missing or expired subscription is created again at the head; the first round runs anyway.
  - A round failing with `UNEXPECTED_STATE` (git or the remote failed) or `COMMIT_CONFLICT` (the remote kept moving) is retried at the next check; anything else, such as merge conflicts, ends the loop.

### `git-remote-wvlet`

- `wvlet::<database>#<workspace>`, where `<database>` is a folder or an `s3://`, `gs://`, or `az://` URI, as in the other workspace commands.
- A remote helper with the `import`, `export`, and `refspec` capabilities and marks files. `list` names each branch that has the workspace.
- Fetch streams commits made by the export code, reading recorded groups from `$git`, so a clone and a sync agree on shas. A changeset imported from git is re-created from its `$git` lines, so a linear, unsigned commit keeps its sha; a signed or merge commit gets a new one.
- Push applies the stream as changesets on the branch under `NoPathChangeSince` from the version the helper last served, so a moved branch rejects the push (`fetch first`). It refuses a merge commit (rebase or squash), a git branch name that isn't a valid L-Store branch name, and a push to `main` of a workspace that takes merges only.
- Shipped as a `git-remote-wvlet` launcher next to `wvlet` in the CLI package.
- Exports LFS pointers as `sync` does, so a clone and a sync agree on ids for an LFS-tracked workspace; the LFS server and threshold come from git config `lfs.url` (or `remote.<name>.lfsurl`) and `wvlet.lfsThreshold`, since git passes a remote helper no options.

### Forever retention

- `retention.days = inf` on a workspace or table keeps every version: its floor stays at 0, so expiry and log truncation keep its history. `set_retention(days: 'inf')` writes `inf`; the window arithmetic saturates instead of overflowing.

### Format

- No new operation, condition tag, or feature. The spec changes for `retention.days = inf` (PR 2) and for merges leaving out `$git` tables (PR 4), each with a golden database. Before each, check origin/main's tags and goldens for the parallel phases.

## PR split

1. This note.
2. `retention.days = inf` and `workspace create --template source`; spec, golden database `1.0-forever`, docs.
3. Git objects in pure Scala: SHA-1 of bytes, tree and commit hashing, fast-import writing, fast-export parsing, trailers. Checked against `git` on the JVM (`hash-object`, `mktree`, `fast-import`), and against recorded fixtures on JS and Native.
4. Export and import over local git: `$git`, the merge rule, one `wvlet workspace sync` round; spec, golden database, docs, `for-ai-agents.md`, and the skill. Tests on local bare repositories: recent first-parent history of the wvlet repository imported and exported with equal trees, two-way rounds with edits on both sides converging, a crash after a push, concurrent importers, and skipped symlinks.
5. `--every` and `--follow`, with docs.
6. The GitHub Git Database API remote and LFS pointers, tested against a local HTTP server backed by a bare repository (no real GitHub in CI), with docs.
7. `git-remote-wvlet`: clone, fetch, and push against a local database, with git as the oracle (same shas on re-clone, `git fsck`), with docs.

## Alternatives and why not

- **A git library (JGit)**: Java-only, so not on JS or Native, and much more than the five object kinds the bridge needs.
- **Shelling out to git everywhere**: no sandbox (no git binary) or Scala.js path; the GitHub API covers those.
- **Trailers only, no `$git` table**: an import cursor from trailers can't make two concurrent imports of one commit fail; the table's condition does, and it records export groups and original commit lines.
- **Importing onto `main` directly**: a conflict with agent commits would then block the import, and `main` may take merges only; a branch plus a merge stages it like any merge.
- **The API as the default for github.com**: it works without git but is paced to 80 writes a minute; git is faster and is the oracle the tests use.
- **A Lean model of sync**: the sync adds no commit rule; its no-duplicate and no-loop properties are tested by rounds against both sides, including crashes between steps.

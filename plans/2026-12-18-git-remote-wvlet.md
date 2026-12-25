# git-remote-wvlet: clone, fetch, and push an L-Store workspace with git

PR 7 of [2026-12-19-lstore-workspaces-phase6.md](2026-12-19-lstore-workspaces-phase6.md) (section `git-remote-wvlet`).

## Goals

- A developer who prefers git works on an L-Store workspace directly: `git clone 'wvlet::<database>#<workspace>'`, `git fetch`, and `git push`, with no git server in between.
- A clone and `wvlet workspace sync` agree on SHAs, and a push followed by a fetch gives back the SHAs the developer pushed.

## Background

- git runs `git-remote-<scheme> <remote> <url>` for `<scheme>::<url>` remotes and talks to it over stdin and stdout (gitremote-helpers): `list`, `import` (the helper writes a fast-import stream), and `export` (git writes a fast-export stream). Marks files let both sides refer to commits they exchanged before, so a later fetch sends only new commits.
- #3396's `GitSync` already turns changesets into commits (checkpoints folded, `Wvlet-Changeset` trailer) and commits into changesets (`Git-Commit` trailer plus a `$git` row with the author and committer lines).

## Design

Lane: Standard, already approved with the phase plan; the user authorized auto-merge for this phase's PRs on 2026-12-19. It touches packaging (a new launcher), kept minimal.

User flow:

- `git clone 'wvlet::./db#src'` (or an s3://, gs://, az:// database) checks out `main` of workspace `src`; every branch that has the workspace appears as `origin/<branch>`.
- The developer commits on a branch and runs `git push origin feature_x`. Each commit becomes one changeset on L-Store branch `feature_x` (created from the commit's parent when new).
- A refused push prints git's usual `! [remote rejected] feature_x (<reason>)`: the branch moved (`fetch first`), a merge commit (rebase or squash it), a branch name L-Store can't take, or `main` of a workspace that takes merges only.

Decisions:

- **One history walk for every branch.** The helper walks a branch's changesets that change the workspace and emits commits the way `GitSync` exports them; groups recorded in `$git` (by sync) or in the clone's marks file (by an earlier fetch) are kept as they were, so the history a clone saw never rewrites.
- **Imported changesets are re-created** from their `$git` author and committer lines and their message without the `Git-Commit` trailer, so a linear, unsigned commit keeps its SHA. A commit that `GitSync` imported keeps its SHA too: its parent is found among recorded SHAs by hashing in Scala.
- **Marks:** git's marks file (`*import-marks`/`*export-marks`) plus the helper's own file mapping each mark to the transactions it holds, both under `$GIT_DIR/wvlet/<remote>/`. A fetch skips commits git already has.
- **Push** reads the pushed commits' SHAs from git's marks file and commits each under `NoPathChangeSince("/")` from the version the helper last served for the branch (recorded at fetch time), so any workspace change in between rejects the push.
- **Packaging:** `git-remote-wvlet` is a small shell launcher next to `wvlet` that runs the hidden `wvlet git-remote-helper <remote> <url>` command. JVM and Native CLIs only; the npm CLI can't run it (no git process).

Out of scope: tags, `git push --delete`, force pushes (refused like a moved branch), and LFS.

## Alternatives and why not

- **Serving through a bare mirror and `git push` to it (like sync)**: needs a second repository per clone, and the push would still need the commit-to-changeset step here.
- **Recording the helper's served groups in `$git`**: a fetch would write to the database; the per-clone marks file keeps fetches read-only.

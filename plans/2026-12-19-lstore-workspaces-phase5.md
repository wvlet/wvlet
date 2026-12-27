# L-Store workspaces, phase 5: mounts (agent drives)

Phase 5 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md) (Mounts, Working copy, Pack objects). Phases [1](2026-12-15-lstore-workspaces-phase1.md)–[4](2026-12-17-lstore-workspaces-phase4.md) landed the format, the statements, the working copy (`WorkingCopy` in the engine beside `LogWarehouse`), merges, and the resolver. Phase 6 (git bridge) and phase 7 (scale) run in parallel.

## Goals

- An agent sandbox gets a local folder backed by a workspace branch. Its edits persist as commits (checkpoints) without the agent running git-like commands, and a killed sandbox loses at most the last few seconds.
- Each agent forks its own branch (`--fork`). A person reviews the branch and merges it with phase 4's merge.
- Read-only mounts of a version or a snapshot. Cache drives: workspaces that keep one version, such as a shared dependency cache.
- Large trees cost few requests: small files of a commit share pack objects, and `repack` reclaims packs that are mostly dead.
- The daemon lives in the engine, so Treasure Work and the CLI share it. No FUSE or NFS (phase 8).

## Background

- **Packing isn't built.** The format has entry offsets and readers honor them, but `LogWarehouse.uploadEntries` puts one object per file. The phase 7 session agreed that phase 5 builds pack-on-write, since `repack` needs packs. Phase 7 then benchmarks on top of it.
- **A repack moves paths.** `PutFiles` records a path change at its seq whatever the content, so a working copy whose base predates a repack gets `COMMIT_CONFLICT` on a path whose bytes didn't change. Unchanged content shows no change in the changesets feed, because the feed compares SHA-256. A crash after a commit lands but before `index.json` is rewritten leaves the same false conflict.
- **No FUSE means no read interception.** Tools read a real local folder, so "fetch on first read" can only happen when something asks for the file. Wvlet's own readers and Treasure Work ask through the engine API. Plain tools need the file fetched first.
- uni has a cross-platform watcher (`IOWatch`, recursive, with a polling fallback) and atomic replace. Control between the CLI and a daemon can therefore go through files in `.wvlet/`, with no sockets.
- Phase 4's resolver settles a staged merge's conflicts with a command (JSON lines in and out).

## Design

Lane: Standard. This adds new commands, a daemon, and a change in how commits store bytes. The user's brief and the parent plan already fix the direction, and merge is authorized (2026-12-19), so the work proceeds and the decisions below can be overridden in each PR.

### User flow

- An orchestrator starts a sandbox and runs `wvlet workspace mount data/prod docs /work --fork agent-42` (from `main` by default, or `--branch b`). This forks the branch, clones it into `/work` (lazily with `--lazy`), and runs the daemon in the foreground until it is stopped.
- The agent edits `/work` with any tool. After 30 seconds of quiet (`--checkpoint <duration> | manual`), the daemon commits a checkpoint to `agent-42`. A checkpoint is a commit without a message.
- `wvlet workspace checkpoint [-m msg]` in the folder forces a checkpoint now and waits for it (a message makes it a named commit). `wvlet workspace unmount` checkpoints and stops the daemon. SIGTERM and SIGINT do the same.
- If the sandbox is killed, the next `mount` of the same folder finds the edits the daemon didn't checkpoint and commits them first.
- A person runs `wvlet workspace log`, `diff`, and `merge agent-42` (phase 4) to review and land the work.
- `mount ... --at <version> | --snapshot <name>` mounts read-only. `--read-only` on a branch follows its head and pulls on each interval.

### Pack objects and repack

- `uploadEntries` (used by `putFiles`, `commitPaths`, merges, picks, and rebases) packs files under 256 KB into objects `workspaces/<prefix>/<tx_id>-<n>-pack-<k>` of up to 64 MB, each entry naming its offset. Larger files keep one object each. This needs no format change: the spec already allows packed objects and any `<k>`.
- A working copy or mount reads a pack once for all the entries it needs from that pack.
- `call repack(<workspace>)` and `wvlet workspace repack <db> <ws>`: one commit that rewrites, under `NoPathChangeSince`, the live entries of each pack whose live bytes are under half its size, and small files stored one per object (written before packing, or alone in their commit), into new packs. SHA-256 stays the same and the old packs go through expiry.
- Repack is refused on a workspace that keeps every version (`retention.days = inf`, phase 6's #3394), where it would only add bytes, and on `main` of a `main_commits: 'merges'` workspace, as any direct commit is. Under long finite retention it reclaims nothing until expiry drops the versions that read the old packs.
- The automatic trigger after writes is deferred. No automatic rewrite trigger exists to follow yet.

### Working copy changes

- **False conflicts retry.** When a commit fails with `COMMIT_CONFLICT`, the working copy checks each changed path that moved. If the head's entry equals the base's (a repack) or the local file (our own commit that landed before a crash), the conflict is false: the copy updates its base to the head and commits again, once. Real conflicts fail as before.
- **Lazy clones** (`clone --lazy`, `mount --lazy`): files under the pack threshold come down eagerly, a pack at a time. Larger files are left out and marked lazy in `index.json`. A lazy path that is missing locally counts as unchanged, and a pull that changes it keeps it lazy.
- Fetching a lazy file: `wvlet workspace fetch [path|glob...]`, and `WorkingCopy.read(path)` for in-process readers (Treasure Work, the engine). Writing a file at a lazy path makes it an ordinary local edit. Transparent fetch on `open()` waits for the phase 8 FUSE front end.

### The mount daemon (`WorkspaceMount` in the engine)

- The daemon is a `WorkingCopy` plus a watcher (uni `IOWatch`) and a quiet timer. Watch events only wake it up: each checkpoint rescans with the index's size and mtime cache, so a dropped event delays a checkpoint and never loses an edit. A periodic rescan covers platforms whose watcher polls.
- A lock file (`.wvlet/lock`) serializes the daemon and CLI commands on the folder. `.wvlet/mount.json` records the mode, the interval, the daemon's pid, and the last checkpoint. `checkpoint` and `unmount` write request files that the daemon watches, then wait for its answer file. Without a running daemon, `checkpoint` commits directly.
- **Two writers on one branch** (a convention violation) never merge unattended:
  - The checkpoint commits the paths that didn't conflict.
  - It commits the conflicting local versions to a new branch `<branch>_conflict_<n>`, forked from the folder's base.
  - It parks those paths: they keep the local file, checkpoints skip them, and `status` lists them as conflicts with the branch name. No conflict markers are written.
  - `resolve <path>` keeps the local file as an edit against the head, and `resolve --theirs` takes the head's version. With `--resolver <cmd>`, the daemon instead merges the conflict branch with phase 4's resolver and pulls the result.
- **Read-only mounts** record `read_only` in `workspace.json`, so commit, checkpoint, and resolve refuse. Files and folders lose write permission where the platform has modes, and `unmount` restores it.
- **`--fork <name>`** fails if the branch exists, unless the folder is already a working copy on that branch (a restart).

### Cache drives

- A workspace template `cache` (`create workspace deps with template: 'cache'`, `wvlet workspace create <db> deps --template cache`), beside phase 6's `source`, sets `retention.versions: 1, retention.days: 0`: a workspace with no history. A writer mounts it read-write, sandboxes mount it `--read-only`, and repack plus expiry keep its storage at one version.
- Workspace expiry already reads the retention properties. The PR adds a test that a cache drive keeps one version's objects.

### Treasure Work

- The engine API (`WorkspaceMount.start/checkpoint/stop/status`, `WorkingCopy.read`) is what Treasure Work needs to mount a workspace per agent branch and to review then merge.
- The Treasure Work side lives in another repository. It becomes a follow-up item when the last PR here lands, unless a small JSON status output (`status --json`) is enough and fits here.

### Lean

- No model change. Packs and repacks are `PutFiles` whose entries share object paths. `Workspace.lean` already allows several entries per object (reuse by reference) and keeps objects by path.
- Retry, parking, and conflict branches are client-side and commit through existing operations. No operation or condition tag is added, so no collision is possible with phases 6 and 7.

### Tests

- 10^4 small files commit with a few puts, and every read checks CRC.
- Repack keeps contents and SHA-256, and expiry keeps a pack while any retained entry names it.
- A working copy commits after a concurrent repack, and a crash between a commit and the index write leaves no false conflict.
- Lazy clone, fetch, and pull of a lazy path.
- The daemon checkpoints after quiet. After a kill, the next start commits pending edits.
- A second writer's conflict goes to a conflict branch, not into files.
- A read-only mount refuses writes, `--fork` works, and a cache drive keeps one version.

## PR split

1. This note, pack-on-write, `repack` (call, CLI), and the false-conflict retry, with docs.
2. Lazy clones: `--lazy`, `fetch`, and `WorkingCopy.read`.
3. `WorkspaceMount` and the CLI `mount`, `unmount`, and `checkpoint`: checkpoints, lock and control files, parking and conflict branches, the resolver, read-only mounts, and `--fork`.
4. Cache drives (the mount docs ship with PR 3). Then file the Treasure Work follow-up item.

## Alternatives and why not

- **Make `NoPathChangeSince` ignore content-preserving puts.** That changes the commit rule, the Lean proofs, and the format's semantics. The client-side retry gets the same effect with none of that.
- **Placeholder files for lazy paths** (stubs or sparse files). Tools would read wrong bytes without an error, while a missing file fails loudly.
- **A daemon socket (HTTP or UDS) for control.** Each of JVM, JS, and Native would need its own platform code. Request files in `.wvlet/` work through uni on all three.
- **`mount` forking a background process.** Detaching works differently on each platform. Sandboxes already run long-lived processes under a supervisor, or with `&`.
- **Merging conflicting checkpoints with markers**, as `pull` does. An unattended agent would commit the markers. Parking keeps both versions intact.

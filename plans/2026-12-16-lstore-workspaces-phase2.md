# L-Store workspaces, phase 2: statements, path changes, and CLI

Phase 2 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md), together with phase 4 of [2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md) (path changes of a workspace). Phase 1 ([2026-12-15-lstore-workspaces-phase1.md](2026-12-15-lstore-workspaces-phase1.md)) landed the format (#3342), the Lean model (#3339), and two-phase deletion (#3345); there is no API above `LogCatalog` yet.

## Goals

- People and agents create, read, write, and inspect workspaces from Wvlet and from the CLI, with no working copy.
- A workspace's history is the changesets feed: `changes(docs, from: a)` gives path changes, and `show log` / `show diff` read it.
- The composition of path changes is proved in Lean first, and the Scala feed replays the Lean traces.

## Design

Syntax fits Wvlet's flow style; names follow the plan except where noted. A workspace path is written `docs/'notes/a.md'` (a workspace name, `/`, a string), and a path ending in `/` is a folder.

| Form | Meaning |
| --- | --- |
| `create workspace docs [with k: v]`, `drop workspace docs [if exists]` | `CreateWorkspace`, `DropTable` of the workspace (restore with `restore table`, as for tables) |
| `from docs [at version n \| at branch b]` | One row per entry: `path`, `bytes`, `sha256`, `content_type`, `mode`, `metadata` (JSON), `object_path`, `version` (the seq of its last put) |
| `from files(docs, '**/*.md')` | The same rows, for paths matching a glob (`*` within a segment, `**` across segments) |
| `from read_text(docs[, glob])`, `from read_bytes(docs[, glob])` | The entry rows plus `text` (UTF-8) or `base64` (the engine has no binary type, so the column names its encoding), read only for the matched entries, at the latest version |
| `put 'out/*.json' to docs/'runs/' [with message: '…']` | Uploads local files (a glob keeps names relative to its folder; a target not ending in `/` names one file) and commits one `PutFiles`, with `CommitMessage` |
| `remove docs/'tmp/', docs/'a.md' [with message: '…']` | `DeleteFiles` of paths and folders |
| `changes(docs, from: a[, to: b][, net: true])` | Path changes: `path`, `old_mode`, `new_mode`, `old_sha256`, `new_sha256`, `old_object_path`, `new_object_path`, `bytes`, then `_change` (`add`, `modify`, `delete`) and the changeset columns |
| `show log in docs` | `system.workspace_log` of one workspace, newest first, without the `workspace` column; filter `paths` for one path |
| `show diff in docs from version a [to version b]` | `changes(docs, from: a, to: b, net: true)` |
| `system.workspace_files`, `system.workspace_log` | Entries of every workspace; one row per changeset and workspace with its message, author, time, and changed paths |

- **`read_text` / `read_bytes` are table functions, not scalar functions.** A scalar `read_text(path)` can't tell which workspace or version a path belongs to, and a scalar over any path or URI would let a server user read files outside the workspaces their grants cover. As table functions, the read is a scan of the workspace, so access checks treat it as a table read. DuckDB's `read_text(glob)` / `read_blob(glob)` take the same shape. `from read_text(docs, '**/*.md') select path, text` replaces the plan's `add read_text(path)`.
- **Writes are statements on the current database**, each one transaction, joining an open `transaction { … }`. `put` reads local files through uni, computes CRC32 and SHA-256 while uploading to `workspaces/<ws>/<tx_id>-<k>[.<ext>]`, and takes the content type from the extension. A file whose SHA-256, mode, and metadata equal the live entry at its path is skipped, so re-putting a folder commits only what changed; the transaction carries `NoPathChangeSince` on the skipped paths, so a concurrent change of one fails the commit instead of winning silently, and the statement retries once from the new head. `put` reads files where the statement runs, so access checks treat its source as a file read, as `from '<file>'` is, and a server without file access refuses it.
- **Path changes** (`LogWorkspaceChanges`): each changeset's change of a workspace is taken against the state before it (earlier transactions of its batch included), as table changes are. A path whose `sha256`, `mode`, and metadata are the same before and after (a repack, or a put of the same bytes) is no change. `net: true` gives one row per path between the two versions.
- **Lean first** (`PathChanges.lean`): per-transaction path changes, applied in order to the entries at `a`, give the entries at `b` (`path_changes_compose`), and netting them gives the same keys as the direct diff of `a` and `b` (`path_changes_net`). The net form is computed as the direct diff, so its object paths are those at `a` and `b`, not of an intermediate repack. Trace cases replay `LogWorkspaceChanges` in the conformance test.
- **CLI** `wvlet workspace ls|get|put|rm|log|diff <database> <workspace> …` builds the statements above and runs them locally, as `wvlet changes` does; `get` writes the bytes of one path to stdout or `-o <file>`.
- **Deferred:** presigned GET URLs (`presigned_url`, `wvlet workspace url`) and `save to docs/'report.md'` (rendering query results as files) are left for a follow-up PR: each needs its own design (URL expiry and the copy of packed entries; output formats), and phase 3's working copy doesn't depend on them. Workspace properties beyond `create … with` are set with the existing table property statements.

## PR split

1. This note and Lean: path-change composition (proofs only).
2. Engine: the `LogWarehouse` workspace API (create, drop, put with hashing and skip-unchanged, remove, list, read), `LogWorkspaceChanges`, the Lean trace export and its replay, and `system.workspace_files` / `system.workspace_log`.
3. Language: the statements and reads above, `changes(docs, …)`, and `show log` / `show diff`; website docs, `for-ai-agents.md`, and the bundled skill.
4. CLI: `wvlet workspace`, with its docs.

## Alternatives

- **Scalar `read_text(path)` over the rows of `from docs`** (the plan's spelling). Needs a hidden reference to the workspace and version in each row, and a check that the reference came from a scan the statement's grants allow. Table functions need neither.
- **Content columns in `from docs`.** `select *` in a REPL would then read every file.
- **`put … into docs[/prefix]` with a bare path**, as the plan wrote. Wvlet has no `into` keyword and writes `save to` and `append to`, so `put` takes `to` too. `/` after a name is division elsewhere; a quoted path keeps the lexer unchanged and allows any characters.
- **`delete` as a flow operator over `from docs where …`.** It reads well, but table deletes have their own plan path; `remove` with explicit paths and folders matches `DeleteFiles` one to one. A flow form can follow.

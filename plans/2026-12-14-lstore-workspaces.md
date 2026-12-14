# L-Store workspaces: a git-like file system next to tables

Exploration and plan only. It follows [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md) and the accepted [2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md). No `design/` page changes until a phase lands.

## Goals

- A database holds **workspaces**: versioned trees of files (markdown, JSON, images, PDFs, run outputs) next to its tables, with git's working model: commits with messages, history and diffs per path, branches, merges with line-level merges of text, and a local folder that syncs with a branch.
- A file commit can include table writes in the same version. An agent or a `wvlet build` can publish "the table and the report made from it" atomically, and `at version` reads both as they were.
- Workspaces reuse what L-Store already does for any file: durable put before commit, CRC checks and `wvlet catalog check`, versions, snapshots, branches, `restore`, retention, expiry, orphan removal, and S3/GCS/Azure without LIST on open, catch-up, or commit. There is no server.
- Bytes go straight between the client and the object store. L-Store records only entries and never proxies file contents.
- Queries can list workspaces and read file contents, so derived tables (frontmatter, links, extracted text, embeddings) are built from files and kept in step with them.

Not goals:
- a POSIX file system, partial writes, or appends to a file
- git wire compatibility (`git clone` of a workspace)
- access control (Unity and Polaris own governance)
- serving media at CDN scale

## Decisions

- **2026-12-07:** the first workload is agent and ETL outputs, and the format lands before format 1.0.
- **2026-12-14:** the concept is a git-like file system named **workspace**. It covers trees and history, working-copy sync, merges, and line-level merges of text. This replaces the earlier "volume" draft and reverses "branches are never merged" (R5 of the 2026-12-01 plan) for workspaces. See Merges for how far the reversal goes and why branch logs stay linear.

## Survey

### Unity Catalog Volumes

- Managed volumes live in Unity's managed storage with no direct cloud URI; external volumes point at a path under an external location ([volumes](https://docs.databricks.com/aws/en/volumes/)).
- Files are named `/Volumes/<catalog>/<schema>/<volume>/<path>`; the first three levels are DDL objects, not folders ([paths](https://docs.databricks.com/aws/en/volumes/paths)).
- Governance is grants: `READ VOLUME` (list, download) and `WRITE VOLUME` (create, overwrite, delete), plus `USE CATALOG` / `USE SCHEMA` ([privileges](https://docs.databricks.com/gcp/en/volumes/privileges)).
- Access: SQL `LIST`, `PUT … INTO … OVERWRITE`, `GET … TO`, `REMOVE` (all but `LIST` only through connectors) ([volume files](https://docs.databricks.com/gcp/en/volumes/volume-files)); `dbutils.fs` ([utilities](https://docs.databricks.com/aws/en/dev-tools/databricks-utils)); the Files API, one PUT up to 5 GiB in 2.0 and multipart in the 3.0 beta ([v2](https://docs.databricks.com/api/files/v2/file), [v3](https://docs.databricks.com/api/files/v3/file)).
- No file versions: files behave like cloud object storage, and history and time travel cover Delta tables only ([volumes](https://docs.databricks.com/aws/en/volumes/), [table history](https://docs.databricks.com/gcp/en/tables/history)). This is our reading; the docs don't say "not versioned" in so many words.
- `DROP VOLUME` on a managed volume keeps files 7 days for `UNDROP VOLUME`, then purges them; on an external one it removes only the metadata ([drop volume](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-drop-volume)). L-Store's `dropped_days` is the same contract.
- Volumes can be shared read-only through Databricks-to-Databricks Delta Sharing ([shares](https://docs.databricks.com/aws/en/opensharing/create-share)).
- Open-source Unity Catalog has volume CRUD (`/api/2.1/unity-catalog/volumes`, managed and external) but no file API: clients read `storage_location` with vended credentials ([API](https://github.com/unitycatalog/unitycatalog/blob/main/api/all.yaml), [docs](https://unitycatalog.io/docs/how-to/manage-volumes/)).

### lakeFS

- A branch is a head commit plus a mutable staging area; object bytes are immutable in the store ([KV](https://docs.lakefs.io/v1.81/understand/how/kv/)).
- Committed metadata (Graveler): a commit points to a metarange, an SSTable of ranges, each an SSTable of path → physical address, all in the object store and content-addressed, so unchanged ranges are shared across commits ([internals](https://docs.lakefs.io/concepts/internals/)). Ranges default to at most 20 MiB ([configuration](https://docs.lakefs.io/v1.61/reference/configuration/)); readers cache them locally (1 GiB by default, [configuration](https://docs.lakefs.io/v1.67/reference/configuration/)).
- Uncommitted state lives in a KV store (PostgreSQL or DynamoDB): branches, staging tokens, staged entries. A commit seals the staging token, writes ranges, and moves the branch head by compare-and-set ([KV](https://docs.lakefs.io/v1.81/understand/how/kv/)). This store is the part L-Store does without.
- Merge is three-way against the merge base at whole-object level, never inside a file. An object changed on both sides, or changed on one and deleted on the other, is a conflict; the merge fails, or `source-wins` / `dest-wins` resolves every conflict of that merge ([merge](https://docs.lakefs.io/v1.66/understand/how/merge/), [CLI](https://docs.lakefs.io/reference/cli/oss/v1.69/)).
- GC: retention per branch; an object is kept until it has expired on every branch that references it; unreachable uncommitted objects are collected regardless. It runs as a Spark job (prepare commits, mark, sweep); commits survive and a swept object reads as 410 Gone ([GC](https://docs.lakefs.io/admin/garbage-collection/)).
- Hooks: `_lakefs_actions/*.yaml` committed in the repository; `pre-commit`, `pre-merge`, and `post-*` events run Lua, webhooks, or Airflow; a failing `pre-*` hook aborts the operation. This is lakeFS's write-audit-publish ([hooks](https://docs.lakefs.io/reference/hooks.html)).
- S3 gateway: the repository is the bucket and the key is `<branch or commit>/<path>` ([addressing](https://docs.lakefs.io/howto/virtual-host-addressing/)). Presign mode hands out URLs to the underlying store so bytes bypass the server, the default for `lakectl fs` and the Hadoop `LakeFSFileSystem` ([presign](https://docs.lakefs.io/latest/security/presigned-url/), [Spark](https://docs.lakefs.io/integrations/spark.html)).
- Scale: commit cost follows the number of changes, not of objects; published benchmarks committed about 180M objects (7.5 PB). These are benchmarks, not limits ([sizing](https://docs.lakefs.io/admin/sizing-guide/)).
- Zero-copy import writes metadata only for existing objects in place; later changes to the source aren't tracked ([import](https://docs.lakefs.io/guides/import/)).

### Others

- **DVC** keeps `.dvc` pointer files (path, MD5) in git and the bytes in a content-addressed cache and remotes; a folder is a `.dir` manifest of hashes ([dvc files](https://doc.dvc.org/user-guide/project-structure/dvc-files), [remotes](https://s.dvc.org/user-guide/data-management/remote-storage)). **git-LFS** commits pointers (`oid sha256:…`, `size`, under 1 KB) and moves bytes through a batch API, with optional file locks ([spec](https://github.com/git-lfs/git-lfs/blob/main/docs/spec.md), [batch](https://github.com/git-lfs/git-lfs/blob/main/docs/api/batch.md), [locking](https://github.com/git-lfs/git-lfs/blob/main/docs/api/locking.md)). Both version pointers in git and leave atomicity with data to git; neither knows tables. **Hugging Face Xet** replaces whole-file blobs with content-defined chunks (64 KiB target) for dedup across versions ([chunking](https://huggingface.co/docs/xet/en/chunking)).
- **Delta Lake** tracks table data files only, and `VACUUM` deletes files the log doesn't name ([protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)); a "File data type" RFC is open ([#7147](https://github.com/delta-io/delta/issues/7147)).
- **Iceberg** Puffin blobs are statistics and deletion vectors only ([Puffin](https://iceberg.apache.org/puffin-spec/)). The spec now defines a `file` type (`uri`, `offset`, `size`, `content_type`, `checksum`, `inline`; relative URIs resolve against the table location), following Parquet's `FILE` logical type ([spec](https://iceberg.apache.org/spec/)); which format version gates it is unconfirmed (likely v4, in development). An "unstructured" module proposal was closed ([#859](https://github.com/apache/iceberg/issues/859)).
- **DuckLake** records Parquet data files only; data inlining keeps small inserts (10 rows by default) in catalog tables ([spec](https://ducklake.select/docs/stable/specification/tables/overview), [inlining](https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining)).
- **Snowflake** stages hold files; a directory table lists `RELATIVE_PATH`, `SIZE`, `LAST_MODIFIED`, `MD5`, `FILE_URL` and needs a refresh for internal stages; the `FILE` type stores a reference and metadata ([directory tables](https://docs.snowflake.com/en/user-guide/data-load-dirtables), [FILE](https://docs.snowflake.com/en/sql-reference/data-types-unstructured)). No versions.
- **Lance** blob v2 stores bytes in the table or references an external URI, with ranged reads that skip blobs in scans ([blob](https://lance.org/format/table/blob/)).
- **Nessie** merges and transplants at table level, with per-key conflict behaviors (fail, force, drop) ([spec](https://projectnessie.org/develop/spec/)). **Polaris** generic tables register non-Iceberg formats as tables; no file concept ([generic tables](https://polaris.apache.org/releases/1.5.0/generic-table/)).

### git and Dolt

- **git** stores blobs, trees, and commits by content hash, and a commit has one parent or more ([objects](https://git-scm.com/book/en/v2/Git-Internals-Git-Objects)). A merge takes the best common ancestor as its base ([merge-base](https://git-scm.com/docs/git-merge-base)). The `ort` strategy merges per path, line-level for text, and builds a virtual base from several common ancestors (criss-cross) ([strategies](https://git-scm.com/docs/merge-strategies)). `git merge-file` is the three-way line merge on its own, with diff3-style markers ([merge-file](https://git-scm.com/docs/git-merge-file)). Large binaries need LFS, and every reader clones the whole history.
- **Dolt** versions SQL tables in content-addressed prolly trees ([prolly trees](https://www.dolthub.com/docs/architecture/storage-engine/prolly-tree/)). It merges three-way at cell level ([conflicts](https://www.dolthub.com/docs/concepts/dolt/git/conflicts/)), and exposes unresolved conflicts as system tables (`dolt_conflicts`, `dolt_conflicts_<table>`) that must be empty before the merge commits ([merges](https://www.dolthub.com/docs/sql-reference/version-control/merges/), [system tables](https://www.dolthub.com/docs/sql-reference/version-control/dolt-system-tables/)). Its conflicts-as-relations pattern is the one this plan takes for `system.merge_conflicts`.

### What the survey says for L-Store

- Unity Volumes give files a governed name next to tables, but no versions: a volume is a path prefix, and its history is the storage's. Nothing commits a file with a table.
- lakeFS gives files git semantics over a bucket, with merges, hooks, and an S3 gateway, but runs a server with a KV store for staging and branch heads, and treats tables as files it doesn't understand: a table commit and a file commit are atomic only if both are files in one lakeFS commit.
- lakeFS content-addresses its metadata (ranges), while entries point to physical addresses; a merge or copy reuses an address by reference without copying bytes. Workspaces take the same split (see Design: object paths).
- Table formats are converging on a `file` *value* inside rows (Iceberg's `file` type, the Delta RFC, Snowflake `FILE`, Lance blobs), not on volumes as catalog objects. The two fit together: a workspace owns and versions the bytes, and a `file` column in a derived table points into it (a `file` column in a derived table can point at workspace entries).
- Nobody else versions files and tables together: Unity has governed paths without history, lakeFS has history without table semantics or line merges, git and pointer systems (DVC, git-LFS) know nothing of tables, and Dolt versions rows but not files.
- Merges at object level are cheap (a three-way diff over sorted entries) because objects are opaque; lakeFS stops there. git adds line-level merges for text, and Dolt adds cell-level merges for rows. Workspaces take git's file and line levels, and treat tables at relation level.

## Positioning

| | git | lakeFS | Unity Catalog Volumes | Dolt | **L-Store workspaces** |
| --- | --- | --- | --- | --- | --- |
| What it is | Version control of a source tree | git-like layer over a bucket | Governed path namespace over cloud storage | SQL database with git versioning | git-like file trees inside a versioned database |
| Server | None (hosting is separate) | lakeFS server + KV store | Unity Catalog service | Dolt server, or embedded | None: put-if-absent on a folder or bucket |
| History | Commit DAG | Commit DAG per repository | None; `UNDROP` within 7 days | Commit DAG | Linear log per branch, plus merge records (a DAG of branches) |
| Atomic with tables | No | Only as files in one commit | No | Yes, rows | Yes, one log record |
| Merges | Three-way, line-level for text | Three-way, object-level | — | Three-way, cell-level for rows | Three-way: file-level, line-level for text, relation-level for tables |
| Working copy | Local clone of everything | `lakectl local` / mounts | FUSE `/Volumes` on Databricks | Clone | Folder synced with a branch, lazy for large files |
| Large binaries | Poor without LFS | Yes | Yes | No | Yes, one object per version |
| Access path | git protocol | S3 gateway, API, presigned URLs | Files API, `dbutils.fs`, SQL | SQL, git-like CLI | Wvlet, CLI, presigned URLs; no gateway |

**One line:** git's working model for the files that live next to your tables, over a bucket with no server, committed atomically with the tables.

## Where workspaces fit in L-Store

### Already file-generic

- The log holds entries that point to immutable files, written durably before the commit that names them (`LogStorage.putStream`, computing CRC32 on the way).
- Versions, snapshots, branches, `restore`, and the expiry kept set work on paths: `CatalogRetention` keeps a path when any retained version of any branch reads it, so two entries naming one object keep it alive together.
- `staging/<tx_id>` keeps a changeset durably across a crash, which suits an unfinished merge.
- `ObjectLogStorage` avoids listing on open, catch-up, and commit, and uni's `ObjectStore` has `presign`.
- Schemas (`CreateSchema`, reader feature `schemas`) already give relations a namespace, so a workspace lives in a schema as a table does.

### Table- or Parquet-specific

- `AddFiles` entries carry `rows` and statistics keyed by column id. `rewrite_files`, `NoMatchingFileSince`, partition sets' `c<id>_*` columns, delete files, and the Iceberg export assume Parquet rows.
- A workspace entry needs a logical path that is unique in its workspace, which `AddFiles` doesn't enforce.

### What a workspace changes

| Area | Change |
| --- | --- |
| Format (`lstore-format.md`) | Reader feature `workspaces`, with operations `CreateWorkspace`, `PutFiles`, `DeleteFiles`, `CommitMessage`, and `MergeFrom` (tags 19–23 as of origin/main on 2026-12-14; take the next free tags when phase 1 lands) and condition `NoPathChangeSince` (condition tag 3). It also covers: <br>• the relation operations (drop, rename, properties, snapshot, clone, restore) and the name checks extended to workspaces <br>• workspace relations in full-root segments and in `CatalogStateHash` <br>• layout `workspaces/<workspace>/<tx_id>-<k>[.<ext>]` and `gc/marks/<n>` <br>• a merge changeset with conflicts in `staging/` <br>• condition `ReusesObjects` (condition tag 4) <br>• the horizon and floor rule extended to keep merge bases <br>• two-phase deletion for every object once `workspaces` is listed <br>• a new golden database |
| Relations (`CatalogSemantics`, `CatalogSegments`) | `workspaces` (id → schema, name, properties), `workspace_files` keyed by `(workspace, logical path)` with `added_seq` / `removed_seq`, and `merges` (target seq → source branch id and seq, base) |
| Expiry (`CatalogRetention`, `CatalogOrphans`) | Workspace objects join the kept set by path, and `workspaces/` joins the orphan candidates. Per-workspace floors come from properties, as for tables. `dropped_days` protection is keyed by name across tables and workspaces. Every object is deleted in two phases (mark, then sweep). A branch drop marks its own files instead of removing them at once. Merge bases of live branches are pinned |
| Memory | One in-memory row per live entry, as for files today. Measured: 362 B per table file with two-column statistics. A workspace entry trades statistics for a logical path and a SHA-256, so the size is similar. Phase 6 moves entries into sorted root partition sets |
| Lean (`formal/WvletFormal/LogCatalog`) | Path uniqueness; reuse by reference under two-phase deletion; the three-way path merge and its commit rule; the merge base over branch logs and merge records |
| Access (`LogWarehouse`, engine, CLI) | `system.workspace_files`, `system.workspace_log`, `system.merge_conflicts`, file-reading functions, write and merge statements, the `wvlet workspace` CLI with a working copy, and presigned URLs |

## Design

### Model

- A **workspace** is a relation of a database, like a table. It has an id `[seq, tx, ord]`, a schema, a name that is unique among the schema's tables and workspaces, and properties. It is created, dropped, renamed, cloned, and restored by the table rules. Branches give zero-copy copies of every workspace.
- A workspace holds **entries** keyed by logical path:

  ```
  entry = [logical_path, object_path, bytes, crc32, sha256, content_type or nil, mode, [[key, value]...] sorted]
  ```

  - `logical_path`: UTF-8, at most 1,024 bytes (the S3 key limit), `/`-separated, following the storage path rules. Case-sensitive. As in git, a path is never also a folder of another entry: `a` and `a/b` can't both be live.
  - `object_path`: where the bytes are, relative to the database root, under `workspaces/<workspace>/`.
  - `crc32` as for data files (`check` verifies it). `sha256` (hex) is the content identity that diffs, merges, and working copies compare. SHA-256 needs a streaming hasher in `wvlet-lstore`, pure Scala for JS and Native, computed next to `putStream`'s CRC32. The engine's `Encoding.sha256` hashes only strings.
  - `content_type`: a MIME type, taken from the extension when the writer doesn't give one. It decides whether a file merges as text.
  - `mode`: `file` or `executable`, as in git's tree modes. Symlinks are not supported.
  - User metadata: small string pairs, at most 2 KB per entry. Larger metadata belongs in a table.
- Folders are implicit, as in git: a folder exists while an entry is under it.

### Operations

These are under reader feature `workspaces`, which the first commit with one of them adds. Tag numbers are provisional.

| Tag | Operation | Fields | Fails when |
| --- | --- | --- | --- |
| 19 | `CreateWorkspace` | schema, name, `[[key, value]...]` | the schema isn't live, or the name is taken in it by a table or workspace, or is empty |
| 20 | `PutFiles` | workspace, `[entry...]` | the workspace doesn't exist, a logical path repeats or clashes with a folder, a path is refused, a size is negative, or a reused object isn't allowed (see Object paths); an entry at an existing path replaces it |
| 21 | `DeleteFiles` | workspace, `[logical path or prefix/...]` | the workspace doesn't exist, or a named path has no entry; a path ending in `/` deletes every entry under it |
| 22 | `CommitMessage` | message | the transaction already has one, or the message is over 64 KB |
| 23 | `MergeFrom` | source branch id, source seq, base (branch id and seq, or nil), `[[source relation id, target relation id]...]` | the transaction already has one; it is a record that validation doesn't check against other branches' logs, so replay never reads them |

- Relation operations take a workspace id too, so no new tags are needed for them, but their spec rows change:
  - `CreateTable` and `RenameTable` fail on a workspace's name.
  - `CreateSnapshot`'s relation may be a workspace.
  - A workspace clone counts toward the clone-chain limit.
  - `RestoreTable` of a workspace changes no entry, as for tables. A restore whose entries differ adds `DeleteFiles` of every path and `PutFiles` of `seq`'s entries by reference in the same transaction.

  The phase 1 format PR updates each of these rows.
- Condition `NoPathChangeSince` (condition tag 3) takes `(workspace, base seq, [logical path or prefix/...])`. It holds when no entry at those paths, or under those prefixes, was put or deleted after the base. It is the compare-and-swap that working copies, agents, and merges commit under. Blind puts carry no condition, and the last commit wins, as appends do.
- Every transaction already records an author. `CommitMessage` adds git's message. `system.workspace_log` shows each commit that touched a workspace: version, branch, author, time, message, merge source, and the paths changed.

### Object paths and reuse

- Each upload gets a fresh object path, `workspaces/<workspace>/<tx_id>-<k>[.<ext>]`, written durably before the commit, like a data file. Object paths are never content-addressed.
- Why not `blobs/<sha256>`: a content-addressed path is written by many transactions. A writer that finds the blob present skips the upload. Meanwhile, an expiry pass that saw the last reference retired deletes it, and the writer then commits an entry naming a deleted object. lakeFS entries likewise point at physical addresses, and only its metadata ranges are content-addressed.
- Dedup is by **reference** instead. A `PutFiles` entry may name an object path that another entry already names:
  - a copy or a rename
  - a merge taking the other side's version
  - an unchanged file that a working copy or agent writes again, found by its SHA-256

  Such a transaction carries condition `ReusesObjects` (condition tag 4): `(source branch id, source seq, source batch time, [object path...])`, the version the writer read and found the objects live at, on this branch or another. Table merges and restores that re-add data files carry it too.
- "Live at a version the writer read" is not enough. An expiry pass captures each branch's head when it starts. A reference validated at a later version, or an object revived by `RestoreTable` or a merge after the captured head, can name an object that the pass is deleting. Commit validation reads only the committing branch's log, so cross-branch references (merges) have the same gap.
- Expiry can't tell in advance which objects a later restore or merge reuses. So once a database lists `workspaces`, **every** object that expiry, orphan removal, or a branch drop deletes is deleted in two phases: workspace objects, data files, delete files, and partition sets alike:
  1. A pass **marks** the objects that no retained version of any branch names (`gc/marks/<n>`, put-if-absent).
  2. A pass at least one grace period later **sweeps** a marked object, only if no commit on any branch since the mark names it, and no open `staging/<tx_id>` names it (orphan removal already skips staged paths).

  A dropped branch's own files, which are orphans at once today, are marked at the drop instead, so a merge or copy from a branch dropped mid-way still finds its objects for one grace period.

  A commit that reuses an object must commit within the grace period of the version it read the object at. Validation compares `ReusesObjects`' source batch time with the commit's batch time, which needs no other branch's log. Writers already must commit staged files within the grace period. Every reference then either committed before the sweep's re-check, so the sweep sees it, or its source version is older than the grace period, so validation rejects it with `COMMIT_CONFLICT` and the writer re-uploads. The cost is that reclaiming waits one more grace period (see Risks).
- Small files (under 4 KB) could be inlined in the entry, as DuckLake inlines rows. That is left for later, because it grows the log and memory.

### History and diffs

- `system.workspace_files` lists the live entries at the pinned version. `at version n` and `at branch b` apply as for tables.
- `system.workspace_log` lists commits per workspace. A path filter gives `git log -- <path>`, and following renames is left out (git infers renames too).
- The diff between two versions, or two branches, comes from the entries' `added_seq` and `removed_seq` within the retained window. It is path-level: added, deleted, or modified by `sha256`. A text diff of one path renders with the same line differ that merges use.
- History reaches back only to the retention floor. Versions older than that are expired, as they are for tables, and a named snapshot pins a version (a tag, in git's terms).

### Merges

R5 is reversed for workspaces, but each branch's log stays linear:

- A merge is one ordinary commit on the target branch. It holds the resolved `PutFiles` / `DeleteFiles`, a `MergeFrom(source branch id, source seq, base)`, and conditions. The source branch's log is untouched. Replay, roots, truncation, and every existing Lean model still read one linear log per branch.
- The DAG exists only for finding merge bases. Its nodes are `(branch, seq)`, and its parents are the previous seq on the same branch (or the fork point at the branch's first seq) plus a `MergeFrom` source. The `merges` relation holds the second kind of edge.
- **Merge base:** the lowest common ancestor of the two heads in that DAG. For a branch merged into its parent for the first time, it is the fork. After earlier merges, it is the latest merge point. With several lowest common ancestors (criss-cross merges), phase 4 fails with a message naming them; git's recursive virtual base comes later if needed.
- **Relation identity.** Relations created before the base have the same id on both sides, since the logs share that prefix. Ids of relations created after the base are branch-local, since both logs number from the same seq:
  - A relation created only in the source is created again in the target by the merge commit (a new id, entries and files by reference). `MergeFrom` records the source → target id map, and later merges read it.
  - The same name created on both sides, drop against modify, and a name taken by another relation kind are conflicts. A drop on one side with no change on the other is a drop.
- **Three-way merge per path** of every workspace, comparing base, ours (target), and theirs (source) by `sha256`:

  | Base → ours, theirs | Result |
  | --- | --- |
  | Unchanged on one side | The other side's entry, by reference (no byte copy) |
  | Same change on both sides | That entry |
  | Both changed a text file | Line-level three-way merge (diff3); a clean result is uploaded as a new object |
  | Both changed, and a line merge has overlapping hunks, the file is binary, or one side deleted it and the other modified it | A conflict |
  | A file on one side is a folder on the other | A conflict |

- **Text:** a file merges as text when its content type is `text/*` (or JSON, YAML, CSV, or markdown) and it is valid UTF-8 without NUL, up to 16 MB. Line endings are kept, and conflict markers follow git (`<<<<<<< ours`, `=======`, `>>>>>>> theirs`, with `|||||||` base in diff3 style). The differ is pure Scala on every platform (histogram diff, as git's `--diff-algorithm=histogram`), with no Java-only libraries.
- **Tables in a merge**, since branches cover the whole database:
  - A table changed on one side only takes that side's state, by reference: schema, data files, partition sets, and delete files.
  - Appends on one side combine with appends or a `rewrite_files` compaction on the other, at the same schema version: the merge adds the appended files to the target. A compaction changes no rows, and appends commute with it, as the format's conflict rules already say.
  - Any other change on both sides is a conflict at table level: deletes or delete files, `save to`, retires, or schema changes. There is no row-level merge (Dolt's cell-level merge is out of scope).
- **Conflicts** stage the merge instead of committing it:
  - The merge is saved as a changeset in `staging/<tx_id>`, holding the resolved entries plus a conflict record per path or table. `system.merge_conflicts` lists the records, as Dolt's conflict tables do.
  - Text conflicts get an object with conflict markers, so a working copy shows them as git does.
  - `resolve '<path>' using ours | theirs | base`, putting a fixed file, or a working-copy commit resolves them. The merge commits when no conflict is left. `abort merge` discards the changeset.
  - Staging already survives crashes and resumes on its own branch. A staged merge must commit within the grace period, like any staged change. After that, its uploads may be collected, and its `ReusesObjects` fail, so `merge` runs again from the start (conflict records say when they expire).
- **Commit rule:** the merge commits under `NoPathChangeSince(target seq read)` for every path it writes, and `NoFileChangeSince` for every table it takes. If the target moved, the merge re-runs. Only paths changed since the last attempt re-merge, so retries stay cheap.
- **Retention:** a three-way merge needs its base `(branch, seq)`. For each live branch, its fork and the latest `MergeFrom` base it took part in are pinned on the branch whose log holds that seq: floors and `SetHorizon` stay at or below them, as they do for forks and snapshot versions today. This extends the horizon rule in the format (listed under format changes). A base can still become unreadable when it sits in a dropped intermediate branch's log, or in a database written before workspaces. The merge then degrades to two-way: every differing path conflicts, with a message that says so.
- A source branch can be dropped after merging: objects taken by reference stay alive through the target's entries.

### Working copy

The workflow for people and agents who edit with normal tools, such as Treasure Work workspaces, editors, and coding agents:

- `wvlet workspace clone <db>/<schema.workspace> [--branch b] <dir>` downloads the files and writes `<dir>/.wvlet/workspace.json` (database URI, workspace id, branch, base version) and an index (path, size, mtime, sha256). `--lazy` downloads large or binary files only on first read.
- `status` and `diff` compare the folder with the index (size and mtime first, then sha256) and with the base version.
- `commit -m '<message>'` uploads the changed files, reusing objects whose sha256 is unchanged, and commits `PutFiles` / `DeleteFiles` with `CommitMessage` under `NoPathChangeSince(base)` for each changed path. There are no local-only commits: a commit goes straight to the branch, like a commit plus a push. Offline local commits are a later option.
- If a changed path moved on the branch, the commit fails, as a non-fast-forward push does. `pull` then merges the branch's changes since the base into the folder: three-way per path, line-level for text, conflict markers in files. After that, `commit` again.
- If only other paths moved, the commit succeeds. The client then updates those paths in the folder to the new head, and records the new head as the base, so the folder always equals one version plus local edits. Those paths had no local edits (otherwise they would be in the commit's conditions), so the update overwrites nothing. Without this step, a stale untouched file would later diff as a local edit and revert the other writer's change.
- `checkout <branch>`, `branch <name>`, `merge <branch>`, `log [path]`, and `resolve` mirror the statements below. A `.wvletignore` file (git's ignore syntax) keeps local files out.
- Uploads go straight to the object store, or through presigned PUTs from `wvlet server` (phase 7) when the client holds no store credentials.

### Wvlet statements

Names are provisional. Before 1.0, Wvlet syntax changes without compatibility forms.

- `create workspace docs` and `drop workspace docs`, in the current schema or as `<db>.<schema>.docs`.
- `from docs`, or `from files(docs, '**/*.md')`, reads entries as rows: `path`, `bytes`, `sha256`, `content_type`, `metadata`, `version`, `object_path`.
- `read_text(path)` and `read_bytes(path)` read contents per row. So `from files(docs, '**/*.md') add read_text(path) as body` builds a derived table, and `save to doc_index` commits it with the files inside `transaction { … }` or a build.
- Writes: `put '<local file or glob>' into docs[/prefix]`, `remove from docs '<path>'`, and `save to docs/'report.md'` for query results rendered as files. `commit message '…'` sets the transaction's message.
- History and merges:
  - `show log in docs [path '…']`
  - `show diff in docs from version a [to version b | branch b]`
  - `merge branch b [into main]`
  - `resolve docs/'path' using theirs`
  - `abort merge`

### Signed URLs and gateways

- **Presigned GET URLs:** `wvlet workspace url <db>/<ws>/<path> [--at v] [--expires 1h]` and a `presigned_url(path)` function, for browsers, agents, and other tools. On a local folder, they return a `file:` path.
- **No S3-compatible gateway in this plan.** A gateway is a server that maps S3 semantics onto commits, and L-Store's point is having no server. The working copy and presigned URLs cover tools. Revisit as a read-only endpoint in `wvlet server` later.

### Scale

- Phases 1–5 keep entries in memory, as table files are kept. At about 360–400 B per live entry, 100K entries take about 40 MB and 1M take about 400 MB per process that opens the database. That covers agent outputs, reports, and document workspaces (10^3–10^5 files).
- Larger workspaces need entries out of memory. Phase 6 adds root partition sets per workspace, sorted by path, with min/max path bounds per set (the shape of lakeFS ranges), loaded only for the prefixes that a listing, diff, merge, or lookup touches.
- A merge or diff costs the number of changed paths, which `added_seq` gives, not the number of entries.
- The commit rate is the database's, since there is one log. S3 group commit was measured at 706 commits/s with 256 clients. A bulk import is one transaction whose entries go into a partition set, not one commit per file.

### Workloads, in order

1. **Agent and ETL outputs** (decided 2026-12-07): reports, charts, JSON results, and run logs written by `wvlet build` or an agent next to the tables they came from. Needs phases 1–2.
2. **Document workspaces:** markdown notes, items, and guides edited by people and agents, such as a Treasure Work workspace. Agents work on branches, and users merge them. Needs the working copy (phase 3) and merges (phase 4).
3. **Media:** needs phase 6 indexing, multipart uploads, and presigned PUTs.

## Phases

| Phase | Content | Depends on |
| --- | --- | --- |
| 1 | Format and Lean: reader feature `workspaces`, all five operations including `MergeFrom` (so the format is complete for 1.0), `NoPathChangeSince`, `ReusesObjects`, reuse by reference with two-phase deletion of every object, relations and segments, the state hash, and golden database `workspaces-1`; the `LogWarehouse` workspace API; expiry, orphans, and `check` | lands before format 1.0 |
| 2 | Access: `create/drop workspace`, `from <workspace>`, `files(...)`, `read_text` / `read_bytes`, `put` / `remove`, `system.workspace_files` and `system.workspace_log`, `show log` / `show diff`, presigned GET URLs, and a non-sync `wvlet workspace` CLI (ls, get, put, rm, log, diff); website docs, `for-ai-agents.md`, and the bundled skill | 1 |
| 3 | Working copy: clone, status, diff, commit, pull, checkout, and `.wvletignore`; the line differ and diff3, used by `pull` against the folder's own branch | 2 |
| 4 | Merges: merge base over the merge DAG, three-way per path and line-level, table rules, conflicts in staging, `system.merge_conflicts`, resolve and abort, and base pinning in retention | 1, 3 |
| 5 | Interop: Treasure Work workspaces on a workspace, agent branches, and a review-then-merge flow | 4 |
| 6 | Scale: root partition sets per workspace sorted by path, lazy prefix loading, and bulk import as a partition set; measured at 10^6 and 10^7 entries locally and on S3 | 1, a workload that needs it |
| 7 | Optional: inlined small files; presigned PUTs and a commit endpoint in `wvlet server`; recursive merge bases | 3, server work |

Each phase gets its own plan note when it starts, and updates `design/lstore-format.md` and `design/engine.md` in its PR. Check origin/main's operation tags before coding phase 1, since parallel L-Store PRs have taken the same tag before.

## Lean work

Extend `formal/WvletFormal/LogCatalog` before each phase's code:

- **Workspaces in visibility and expiry** (`Visibility.lean`, `Expiry.lean`): entries keyed by `(workspace, logical path)`, at most one live entry per key at every version, and no path that is also a folder. `read_after_expire` holds for workspace reads, with the kept set taken by object path over all relation kinds.
- **Reuse with two-phase deletion:** an entry may name an object that is live at a source version of any branch, when that version's batch time is within the grace period of the commit. Show that no retained version on any branch ever names a swept object, under concurrent mark and sweep passes, `RestoreTable` revivals, and merges (`keep_mono` with shared paths; time modeled as batch times, as `Horizon.lean` does).
- **`NoPathChangeSince`:** two transactions that commit under it for overlapping paths from the same base can't both commit, mirroring `NoFileChangeSince`.
- **Merge (phase 4), at path level:**
  - The three-way function returns the other side when one side is unchanged, and is symmetric up to the ours/theirs labels.
  - It reports a conflict exactly when both sides changed a path to different contents that the content merge can't combine (with the content merge left abstract).
  - Committed under its conditions, a merge equals the merge function applied to the target's state at the commit's previous version.
- **Merge base:** the computed base is a common ancestor of both heads in the DAG of branch logs and `MergeFrom` edges. Its version stays retained while both branches and the branch holding it live.
- The line-level diff3 is not modeled in Lean. It is checked against `git merge-file` as an oracle (see Tests).
- Regenerate fixtures and run the conformance tests as `design/formal-verification.md` says.

## Tests

- Golden database `workspaces-1`, replayed by `LogGoldenDatabaseTest` on JVM, JS, and Native. It covers:
  - create, put, replace, delete by path and prefix, rename, drop, and restore
  - a clone, a branch, a snapshot, and expiry with marks
  - a merge with a `MergeFrom` and a resolved conflict
- `LogStoreModelTest` extended with workspace operations: reads at every retained version equal the model's, with and without roots and expiry.
- Fault tests (`FaultyLogStorage`): a crash between an object put and the commit never yields an entry naming a missing or torn object, and a crash in an unfinished merge resumes from staging.
- Reuse races on the same branch, across branches, and after a restore, each with mark and sweep passes running: the reuse fails with `COMMIT_CONFLICT`, or the object survives.
- Line merges: generated three-way cases (random edits of markdown, CRLF, a missing final newline, Unicode) compared with `git merge-file --diff3` output recorded as fixtures, so CI needs no git and JS and Native run them too.
- Merges: one-sided changes, the same change on both sides, delete against modify, file against folder, criss-cross (fails with a message), a base in a dropped intermediate branch (two-way), relations created on one or both sides, a staged merge past the grace period, and tables appended on both sides and changed on both sides.
- Working copy: clone, edit, commit, a concurrent commit, pull with a conflict, resolve, and commit, in a temp folder on a local database and on MinIO.
- Commits of files plus a derived table at one version, read `at version`.
- Phase 6: open time and heap at 10^5, 10^6, and 10^7 entries.

## Risks

- **Merges add a DAG beside linear logs.** Keeping it to `MergeFrom` records keeps replay and roots linear. Merge bases, criss-cross merges, and base retention are new surface that the 2026-12-01 plan avoided on purpose.
- **Format 1.0 timing.** Putting all five operations in phase 1 keeps 1.0 complete, but merge semantics may still change while phase 4 is built. If they do, either 1.0 waits for phase 4, or `MergeFrom` moves to a post-1.0 feature.
- **Line-merge quality.** Markdown with long paragraphs (one line per paragraph, as this repo writes) merges coarsely. A paragraph edited on both sides conflicts even when the edits don't overlap. A word-level merge for prose is a later option.
- **Working-copy correctness.** mtime-based change detection, partial downloads, and interrupted commits are where git spent years. Keep the index simple, verify by sha256 before every commit, and test interruptions.
- **Two-phase deletion delays reclaiming.** Every object, data files included, lives at least one more grace period (3 days) past its last reference once a database uses workspaces, which slows the storage relief that expiry gives `save to`-heavy pipelines. Mark files also add a maintenance path that `check` must understand.
- **Memory.** Workspaces make 10^6 entries plausible much sooner than 10^6 table files (rewrite keeps a table at tens of files). Until phase 6, phase 1 must refuse or warn past a configured entry count.
- **Naming.** `workspace` matches Treasure Work's term, which is intended. It must not collide with existing Wvlet words (`use`, `database`, `schema`); check the parser in phase 2.

## Alternatives and why not

- **Volumes without merges** (the 2026-12-07 draft of this plan). Simpler, with no DAG. But it gives no way to combine an agent's branch with concurrent edits on `main`, which is the git workflow the user wants.
- **Store a git repository per workspace** (packfiles in the bucket, or a bare repository on local disk). It gets git's merges and tools for free. But the history isn't atomic with tables, a commit isn't a put-if-absent on object stores (refs need locking), large binaries need LFS, and expiry and branches would duplicate L-Store's.
- **lakeFS in front of the database's bucket.** It gets merges and an S3 gateway. But it adds a server and a KV store, and two garbage collectors over one bucket would conflict. It also has no line-level merges.
- **Dolt.** It gives row- and cell-level merges of tables. But it is a separate database server whose tables aren't L-Store's, and it doesn't hold large files.
- **A binary column in a table.** It already works and is atomic. But every edit rewrites Parquet, there are no paths or working copies, and merges would be row-level.
- **A plain bucket with URIs in tables.** Simplest, but files and tables aren't versioned together, and nothing expires orphans.
- **Content-addressed `blobs/<sha256>`.** Races with expiry (see Object paths). Reuse by reference dedups the cases that matter.
- **Merge commits that rewrite branch logs into a DAG** (git's model). Every reader would then walk parents. `MergeFrom` records give the same merge bases while each branch's log stays linear.

## Open questions

1. Table merges: is "one-sided takes, appends union, otherwise conflict" enough, or should row-level merges for keyed tables follow later?
2. Format 1.0: wait for phase 4 to settle `MergeFrom`, or ship 1.0 with phase 1's operations and allow a post-1.0 change?
3. Local commits in a working copy (offline, several commits pushed later), or commit-is-push only?
4. A word-level merge for prose markdown, or line-level only?
5. A read-only S3-compatible endpoint in `wvlet server` later, or presigned URLs only?

# L-Store volumes: versioned files next to tables

Exploration and plan only. Follows [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md) and the accepted [2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md). No `design/` page changes until a phase lands.

## Goals

- A database can hold files that aren't tables: markdown, JSON, images, PDFs, model and report outputs, in named **volumes** next to its tables.
- A file write commits with table writes in one version, so an agent or a `wvlet build` publishes "the table and the report made from it" atomically, and `at version` reads both as they were.
- Volumes reuse what L-Store already does for any file: durable put before commit, CRC checks and `wvlet catalog check`, versions, snapshots, branches, `restore`, retention, expiry, orphan removal, and S3/GCS/Azure without LIST on open, catch-up, or commit.
- Bytes go straight between the client and the object store. L-Store records only entries; nothing proxies file contents.
- Queries can list volumes and read file contents, so derived tables (frontmatter, extracted text, embeddings) can be built from files and kept in step with them.

Not goals: replacing git for co-edited text, a POSIX file system, an S3-compatible server, access control (Unity and Polaris own governance), or serving media at CDN scale.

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

### What the survey says for L-Store

- Unity Volumes give files a governed name next to tables, but no versions: a volume is a path prefix, and its history is the storage's. Nothing commits a file with a table.
- lakeFS gives files git semantics over a bucket, with merges, hooks, and an S3 gateway, but runs a server with a KV store for staging and branch heads, and treats tables as files it doesn't understand: a table commit and a file commit are atomic only if both are files in one lakeFS commit.
- lakeFS content-addresses its metadata (ranges), while entries point to physical addresses; a merge or copy reuses an address by reference without copying bytes. Volumes take the same split (see Design: object paths).
- Table formats are converging on a `file` *value* inside rows (Iceberg's `file` type, the Delta RFC, Snowflake `FILE`, Lance blobs), not on volumes as catalog objects. The two fit together: a volume owns and versions the bytes, and a `file` column in a derived table points into it (see Design: file values).
- Nobody else versions files and tables together: Unity has governed paths without history, lakeFS has history without table semantics, and pointer systems (DVC, git-LFS) leave atomicity to git.
- Merges are what lakeFS adds over L-Store. They are cheap at object level (a three-way diff over sorted ranges) because objects are opaque: lakeFS never merges the contents of a file or a table.

## Positioning

| | Unity Catalog Volumes | lakeFS | **L-Store volumes** |
| --- | --- | --- | --- |
| What it is | Governed path namespace over cloud storage | git-like versioning layer over a bucket | Files as a relation kind in a versioned database |
| Server | Unity Catalog service | lakeFS server + KV store (Postgres, DynamoDB, …) | None: put-if-absent on a folder or bucket |
| Versions of files | No; `UNDROP` within 7 days | Commits per repository | Database versions, shared with tables |
| Atomic with tables | No | Only as files in one commit | Yes, one log record |
| Branches | No | Yes, zero-copy | Yes, zero-copy (whole database) |
| Merges | — | Three-way at object level, with conflict strategies | No (decided); copy from a branch by reference |
| Hooks / WAP | — | pre-commit / pre-merge actions | `transaction { … test … }` staging; branches |
| Access path | `/Volumes/<catalog>/<schema>/<volume>/…`, Files API, `dbutils.fs`, SQL `PUT`/`GET`/`LIST` | S3 gateway, API, presigned URLs, lakeFSFS | wvlet syntax, CLI, presigned URLs; no gateway |
| Governance | Grants on volumes | lakeFS's own users and policies | None; sits behind Unity / Polaris |
| Scale | Storage-bound | Benchmarked at ~180M objects per commit (ranges in the object store, cached) | ~10^5–10^6 live entries per database in memory (phase 1); more with indexed roots (phase 4) |

**One line:** Unity Volumes with versions and branches, without a service; lakeFS's commit model for the files next to your tables, without merges.

## Where volumes fit in L-Store

### Already file-generic

- The log holds entries that point to immutable files, written durably before the commit that names them (`LogStorage.putStream`, CRC32 on the way).
- Versions, snapshots, branches, `restore`, and the expiry kept set work on paths: `CatalogRetention` keeps a path when any retained version of any branch reads it, so two entries naming one object keep it alive together.
- `ObjectLogStorage` already avoids listing on open, catch-up, and commit, and uni's `ObjectStore` has `presign`.

### Parquet- or table-specific

- `AddFiles` entries carry `rows` and statistics, keyed by column id; `rewrite_files`, `NoMatchingFileSince`, partition sets' `c<id>_*` columns, and the Iceberg export assume Parquet rows.
- A table has a schema; a file entry has none of that and needs a logical path that is unique in its volume, which `AddFiles` doesn't enforce.

### What a volume changes

| Area | Change |
| --- | --- |
| Format (`lstore-format.md`) | Reader feature `volumes`: operations `CreateVolume`, `PutFiles`, `DeleteFiles` (tags 15–17); condition `NoPathChangeSince` (condition tag 3); the relation operations (tags 2, 3, 8, 9, 11, 12) and `CreateTable`'s name check extended to volumes; the volume relation in full-root segments; `CatalogStateHash` covers volumes; layout `volumes/<volume>/<tx_id>-<k>[.<ext>]`; a new golden database |
| Relations (`CatalogSemantics`, `CatalogSegments`) | `volumes` (id → name, properties) and `volume_files` keyed by `(volume, logical path)` with `added_seq` / `removed_seq`; drop, rename, restore, and clone of a volume follow the table rules |
| Expiry (`CatalogRetention`, `CatalogOrphans`) | Volume objects join the kept set by path; `volumes/` joins orphan candidates; per-volume floors from `retention.days` / `retention.versions` properties as for tables; `dropped_days` protection keyed by name across tables and volumes, so a table dropped under a volume's old name doesn't end the volume's protection unexpectedly (the spec states which supersedes); two-phase deletion of reusable objects (see Object paths and reuse) |
| Memory | One in-memory row per live entry, as files are today (measured 362 B per table file with two-column statistics; a volume entry trades statistics for a logical path and a SHA-256, so similar). Phase 4 moves entries into sorted root partition sets |
| Lean (`formal/WvletFormal/LogCatalog`) | Path uniqueness, reuse by reference under two-phase expiry, across branches and restores (see Lean work) |
| Access (`LogWarehouse`, engine, CLI) | A `system.files` relation, file-reading table functions, write statements, `wvlet volume` commands, presigned URLs |

## Design

### Model

- A **volume** is a relation of a database, like a table: an id `[seq, tx, ord]`, a unique name among tables and volumes, properties, and created, dropped, renamed, cloned, and restored by the same rules. `CloneTable` and branches give zero-copy copies.
- A volume holds **entries** keyed by logical path:

  ```
  entry = [logical_path, object_path, bytes, crc32, sha256, content_type or nil, [[key, value]...] sorted]
  ```

  - `logical_path`: UTF-8, at most 1,024 bytes (the S3 key limit), `/`-separated, the storage path rules (no empty or `.` segments, no leading or trailing `/`, no `\`). Case-sensitive.
  - `object_path`: where the bytes are, relative to the database root, under `volumes/<volume>/`.
  - `crc32` as data files have (uni has it on every platform, checked by `check`); `sha256` (hex) is the content identity agents compare to skip unchanged files. The engine already computes SHA-256 (`expr/Encoding.scala`).
  - `content_type`: a MIME type, by extension when the writer doesn't say.
  - user metadata: small string pairs (at most 2 KB per entry), for agent tags, source URLs, and the like. Larger metadata belongs in a table.
- Operations, under reader feature `volumes` (the first commit with one adds it):

  | Tag | Operation | Fields | Fails when |
  | --- | --- | --- | --- |
  | 15 | `CreateVolume` | name, `[[key, value]...]` | the name is taken by a table or volume, or empty |
  | 16 | `PutFiles` | volume, `[entry...]` | the volume doesn't exist, a logical path repeats in the operation, a path is refused, or a size is negative; an existing entry at a path is replaced |
  | 17 | `DeleteFiles` | volume, `[logical path or prefix/...]` | the volume doesn't exist or a named path has no entry; a path ending in `/` deletes every entry under it |

  `DropTable`, `RenameTable`, `SetProperties`, `RestoreTable`, `CloneTable`, and `CreateSnapshot` take a volume id too (they act on relation ids), so no new tags, but their spec rows change: names are unique across tables and volumes (`CreateTable` and `RenameTable` fail on a volume's name), `CreateSnapshot`'s relation may be a volume, a volume clone counts toward the clone-chain limit, and `RestoreTable` of a volume deletes and re-puts `seq`'s entries by reference instead of retiring and re-adding files. The phase 1 format PR updates each row.

- Condition `NoPathChangeSince` (condition tag 3): `(volume, base seq, [logical path or prefix/...])` holds when no entry at those paths (or under those prefixes) was put or deleted after the base. It gives compare-and-swap edits of one file (the `If-Match` an agent needs to edit a doc safely), and a prefix gives "this folder didn't change". Blind puts carry no condition and the last commit wins, as appends do.

### Object paths and reuse

- Each upload gets a fresh object path, `volumes/<volume>/<tx_id>-<k>[.<ext>]`, written durably before the commit, like a data file. Object paths are never content-addressed.
- Why not `blobs/<sha256>`: a content-addressed path is written by many transactions. A writer that finds the blob present skips the upload, while an expiry pass that saw the last reference retired deletes it, and the writer then commits an entry naming a deleted object. Fixing that needs either a touch-and-grace rule on object times or a lock. lakeFS entries likewise point at physical addresses, and only its metadata ranges are content-addressed.
- Dedup is by **reference** instead: a `PutFiles` entry may name an object path another entry already names (a copy, a rename, a copy from another branch, or an unchanged file an agent rewrites, found by its SHA-256). The entry records its source: a relation and version on this branch or another, which the writer read and found the object live at.
- "Live at a version the writer read" is not enough by itself. An expiry pass captures each branch's head when it starts, so a reference validated at a later version, or an object revived by `RestoreTable` after the captured head, can name an object the pass is deleting. The same gap applies to the cross-branch copy that option A relies on, since commit validation reads only the committing branch's log.
- So reusable objects (volume objects, and data files that `RestoreTable` re-adds) are deleted in two phases:
  - A pass **marks** the objects no retained version of any branch names (`gc/marks/<n>`, put-if-absent).
  - A pass at least one grace period later **sweeps** a marked object only if no commit on any branch since the mark names it.
  - A commit that reuses an object must commit within the grace period of the version it read the object at; validation checks the source version's batch time, which the writer already must for staged files.
  - Then every reference either committed before the sweep's re-check, and the sweep sees it, or its source version is older than the grace period, and validation rejects it (`COMMIT_CONFLICT`; the writer re-uploads).
- Unique-path data files keep today's one-phase expiry.
- This is the main new safety argument; Lean work below proves it before code.
- Small files (under 4 KB, e.g. agent state JSON) could be inlined in the entry instead of an object, as DuckLake inlines rows. Left for later: it grows the log and memory, and the first workloads don't need it.

### Reading and writing

Bytes never pass through the log or a server. Proposed surface (names are open questions):

- Wvlet:
  - `create volume docs` / `drop volume docs`, in the current database or `<alias>.docs`.
  - `from docs` (or `from files(docs, '**/*.md')`) reads the entries as rows: `path`, `bytes`, `sha256`, `content_type`, `metadata`, `version` (when it was put), `object_path`. `at version n` and `at branch b` apply as for tables.
  - `read_text(path)` / `read_bytes(path)` per row, so `from files(docs, '**/*.md') add read_text(path) as body` builds a derived table, and `save to doc_index` commits it in the same transaction as the files when inside `transaction { … }` or a build.
  - Writes: `put '<local file or glob>' into docs[/prefix]`, `remove from docs '<path>'`, and a `save to docs/'report.md'` form for query results rendered as files (CSV, JSON, Parquet, markdown). Each is a `PutFiles` / `DeleteFiles` in the session's transaction.
- `system.files` lists every live entry of every volume at the pinned version; `system.volumes` lists volumes. `show versions in docs` works as for tables.
- CLI: `wvlet volume ls|get|put|rm|cp <db>/<volume>[/path]`, with `--at <version>`, `--branch <b>`, and `--if-sha256` for compare-and-swap edits. These sit in `wvlet-cli-core`, so every `wvlet` takes them.
- **Presigned URLs, yes:** `wvlet volume url <db>/<volume>/<path> [--expires 1h]` and a `presigned_url(path)` function return a GET URL for the object path at a version, for browsers, agents, and other tools; on a local folder, a `file:` path. Presigned PUTs come with `wvlet server` (a later item): the server stages the changeset and hands out PUT URLs for fresh object paths, and the client asks it to commit.
- **File values.** A table column of a `file` type (`[volume, logical path, sha256]`, or Iceberg's `file` struct on export) lets a derived table point at volume entries, e.g. an index of documents with extracted fields. Reading it resolves the entry at the table's version. Phase 2 can start with plain string paths; a typed `file` column follows Iceberg's definition once its version is settled.
- **No S3-compatible gateway.** A gateway is a server that proxies or redirects every request and maps S3 semantics (no transactions, no versions in the key) onto commits. That is lakeFS's main adoption path and most of its surface. L-Store's point is no server; tools that need S3 can read the object paths by presigned URL, or by the plain path at a pinned version (`wvlet volume ls --object-paths`). Revisit when `wvlet server` exists.

### Branches and publishing

- Branches already give a volume what lakeFS branches give: an agent writes docs on `agent-42`, tests run against it, and nothing on `main` changes. Today the result is read or dropped; it is never merged ([2026-12-01 plan, R5](2026-12-01-log-structured-catalog.md)).
- For one transaction, staging already is write-audit-publish: `transaction { put …; test …; }` commits files and tables only if the tests pass.
- **Decision (2026-12-07): branches stay never merged (option A).** A branch is read, copied from, or dropped. Copying from it is an ordinary commit on `main` that puts the branch's entries by reference (no byte copy) and re-saves its tables; the writer guards the paths it overwrites with its own `NoPathChangeSince` conditions, or nothing guards them. Options considered:

  | Option | What it does | Cost |
  | --- | --- | --- |
  | **A. Keep "never merged" (chosen)** | Publish by copying: a commit on `main` puts the branch's entries by reference (no byte copy) and re-saves its tables. No conflict detection beyond the writer's own conditions | Nothing new in the format; easy to lose a concurrent change on `main` |
  | B. Publish = apply the branch's changes | `publish branch b` commits on the parent, at one version, every volume entry and table the branch changed since its fork, under conditions: `NoPathChangeSince(fork_seq)` for each changed path, `NoFileChangeSince(fork_seq)` for each changed table. A conflict fails the publish; nothing merges inside a file or a table. No merge commits; the branch's history stays on the branch | A conflict rule per relation kind, a Lean proof that publish equals replaying the branch's changes on the parent's state at fork when the conditions hold; `system.commits` records the branch and its head |
  | C. lakeFS-style merges | Three-way diff with a merge base, strategies (`source-wins`, `dest-wins`), merges of table files (appends from both sides), repeated merges between branches | A commit DAG, merge bases, and table-level merge rules (deletes vs appends); changes R5, expiry floors, and branch retention |

  A adds nothing to the format and keeps R5. B stays a possible later step if workspace docs need guarded publishes: it is one ordinary commit on the parent, so it can come without revisiting replay, roots, or expiry. C would turn versions into a DAG and is out.

### Scale

- Phase 1 keeps entries in memory, as table files are. At about 360–400 B per live entry, 100K entries is ~40 MB and 1M is ~400 MB per process that opens the database. That covers agent outputs, reports, and workspace docs (10^3–10^5 files).
- Larger volumes (media, crawled documents: 10^6–10^8) need entries out of memory: root partition sets per volume, sorted by logical path, with min/max path bounds per set (the shape of lakeFS ranges), loaded only for the prefixes a listing or lookup touches; the tail since the root stays in memory. Commit validation for `NoPathChangeSince` and reuse needs only the paths it names, found through the root sets' bounds. That is phase 4, gated on a workload that needs it.
- Per-file bytes are bounded by the object store (S3 5 TB with multipart). Phase 1 writes through `putStream`; multipart uploads for files over a few GB come with media.
- Commit rate is the database's (one log): S3 group commit measured 706 commits/s at 256 clients. A million-file import is one transaction whose entries go into a partition set (as `AttachPartitionSet` does for tables), not a million commits.

### Workloads, in order

1. **Agent and ETL outputs (chosen first, 2026-12-07).** Reports, charts, JSON results, prompt and run logs, model files written by `wvlet build` or an agent, next to the tables they came from. Atomic with tables, time travel, expiry of old runs, branches as sandboxes. Few writers per path, so no merges are needed, and scale is small.
2. **Workspace docs.** Markdown notes, items, and guides (e.g. a Treasure Work workspace): compare-and-swap edits (`NoPathChangeSince`), `at version` history, derived tables of frontmatter and links, publish from an agent's branch. Needs text extraction functions, and may want guarded publishes from a branch (option B, not planned).
3. **Media.** Images, audio, PDFs at volume: needs phase 4 indexing, multipart, presigned PUTs through a server, and is closest to what plain buckets and lakeFS already do well.

## Phases

| Phase | Content | Depends on |
| --- | --- | --- |
| 0 | This plan; decisions recorded under Open questions | — |
| 1 | Format: reader feature `volumes`, tags 15–17, `NoPathChangeSince`, reuse by reference, segments, state hash, golden database `volumes-1`; `LogWarehouse` volume API; expiry with two-phase deletion of reusable objects, and orphans; `check` reads volume objects' sizes and CRCs; Lean first | part of format 1.0 (decided): lands before 1.0 is declared, with its golden database |
| 2 | Access: `create/drop volume`, `from <volume>`, `files(...)`, `read_text` / `read_bytes`, `put` / `remove`, `system.files`, `wvlet volume` CLI, presigned GET URLs; website docs, `for-ai-agents.md`, bundled skill | 1 |
| 3 | Copy from a branch (option A): `copy files from <volume> at branch b [path prefix]` and `wvlet volume cp --from-branch`, by reference, with optional `NoPathChangeSince` guards | 1 |
| 4 | Scale: per-volume root partition sets sorted by path, lazy prefix loading, bulk import as a partition set; measured at 10^6 and 10^7 entries locally and on S3 | 1, a workload that needs it |
| 5 | Optional: inlined small files; presigned PUTs and a commit endpoint in `wvlet server` | 2, server work |

Each phase gets its own plan note when it starts and updates `design/lstore-format.md` and `design/engine.md` in its PR.

## Lean work

Extend `formal/WvletFormal/LogCatalog` before phase 1's code:

- **Volumes in visibility and expiry** (`Visibility.lean`, `Expiry.lean`): entries keyed by `(volume, logical path)`, at most one live per key at every version; `read_after_expire` holds for volume reads, with the kept set taken by object path over all relation kinds.
- **Reuse by reference with two-phase deletion**: an entry may name an object live at a source version of any branch whose batch time is within the grace period of the commit. Show that no retained version on any branch ever names a swept object, under concurrent mark and sweep passes, `RestoreTable` revivals, and cross-branch copies (`keep_mono` with shared paths; time modeled as batch times, as `Horizon.lean` does).
- **`NoPathChangeSince`**: two transactions that both commit under it for overlapping paths from the same base can't both commit (the CAS property), mirroring `NoFileChangeSince`.
- **Copy from a branch** is a reuse whose source version is on another branch; the lemma above covers it.
- Regenerate fixtures and run the conformance tests as `design/formal-verification.md` says.

## Tests

- Golden database `volumes-1` (create, put, replace, delete by path and prefix, rename, drop and restore a volume, a clone, a branch, a snapshot, expiry) replayed by `LogGoldenDatabaseTest` on JVM, JS, and Native.
- `LogStoreModelTest` extended with volume operations: reads at every retained version equal the model's, with and without roots and expiry.
- Fault tests (`FaultyLogStorage`): a crash between an object put and the commit never yields an entry naming a missing or torn object; orphans are removed after the grace period.
- Reuse races: a writer reusing an object (same branch, another branch, after a restore) while another commit deletes its last entry and mark and sweep passes run; the reuse fails with `COMMIT_CONFLICT` or the object survives.
- CAS edits: two writers editing one path under `NoPathChangeSince`; exactly one commits.
- A transaction that puts files and saves a derived table commits both at one version, and `at version` reads both as of then.
- `ObjectStoreProbeTest` for volume puts, listings, and presigned GETs on MinIO, and once on real S3.
- Phase 4: open time and heap at 10^5, 10^6, 10^7 entries.

## Risks

- **Scope creep toward a file system or git.** Renames of folders, partial writes, appends to a file, locks, and line-level merges are all out. A rename is delete + put by reference.
- **Two-phase deletion delays reclaiming.** A reusable object lives at least one grace period (3 days) past its last reference, and mark files add a maintenance path that `check` must understand.
- **Memory.** Volumes make 10^6 entries plausible much sooner than 10^6 table files (rewrite keeps a table at tens of files). Phase 1 must refuse or warn past a configured entry count until phase 4 lands.
- **Metadata in the log.** User metadata and long paths grow batches and segments; limits (1 KB path, 2 KB metadata) keep them in proportion.
- **Expiry surprises.** Users expect files they deleted to be recoverable "for a while" and gone after; the retention window and `dropped_days` must read clearly in `show versions` and docs for files, not only tables.
- **Two ways to store bytes.** A binary column already works; docs must say when a volume is better (files read by other tools, large objects, per-file metadata and edits).

## Alternatives and why not

- **A binary column in a table (works today).** Atomic, versioned, and branchable now. But each edit rewrites a Parquet file (or appends a version that rewrite later merges), large objects bloat row groups and scans, and other tools can't open a file by path or URL. Good for small blobs inside rows; not for documents and media.
- **git for edited text.** Merges and line diffs, mature tooling. No atomicity with tables, no zero-copy branches of data, poor at large binaries (git-LFS adds a server), and every reader needs a clone. Workspace docs that people co-edit may still belong in git, with L-Store holding agent-written copies and derived tables.
- **A plain bucket or CDN with URIs in tables.** Simplest and scales without limits, but the table and the bytes aren't versioned together: an overwritten or deleted object breaks old versions, and nothing expires orphans. Volumes add exactly what this lacks.
- **lakeFS in front of the database's bucket.** Gets merges and an S3 gateway, but adds a server and a KV store, and L-Store's own log, branches, and expiry would duplicate and conflict with lakeFS's (two GCs over one bucket).
- **Unity Catalog Volumes.** Governance and paths, no versions, and a service. L-Store volumes can sit behind Unity's (external locations) later, as tables do.
- **Only a `file` value type in tables** (Iceberg, Delta RFC, Snowflake). References bytes, but someone must still own, version, and expire them; without volumes the referenced objects are a plain bucket (the alternative above). Complementary, not instead.
- **Content-addressed `blobs/<sha256>`.** Dedup across uploads, but a shared path written by many transactions races with expiry (see Object paths). Reuse by reference dedups the cases that matter (copies, publishes, unchanged rewrites) without it.
- **Volumes as tables with a fixed schema** (`AddFiles` with a "file" flag). Reuses more code, but logical paths would need uniqueness and per-path conditions anyway, and statistics, `rewrite_files`, and Iceberg export would need to skip them everywhere. A separate relation kind keeps both sides simple.

## Decisions and open questions

Decided by the user (2026-12-07):

1. Merges: branches stay never merged (option A); copying from a branch is an ordinary commit by reference.
2. First workload: agent and ETL outputs.
3. Timing: volumes ship before format 1.0 and are part of it.

Open:

1. Syntax names: `volume` vs `files` vs `stage`; `put … into` vs `save to <volume>/'path'`.
2. Should `wvlet server` get an S3-compatible read-only endpoint later, or are presigned URLs enough?
3. Revisit publish-by-apply (option B) if workspace docs become a workload?

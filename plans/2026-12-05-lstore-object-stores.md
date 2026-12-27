# L-Store on object stores (reliability plan, phase 7a)

## Goals

- Let an L-Store database live under `s3://`, `gs://`, or `az://`, with the same guarantees as a local folder: every rule of [design/lstore-format.md](../design/lstore-format.md) holds (put-if-absent for log, root, claim, retention, and segment files; no rename-based step; relative, checked paths).
- Keep commits correct when a put's result is unknown (a timeout after the object landed), and keep opening, expiry, GC, check, and rewrite_files efficient where each request costs a round trip.
- Attach such databases with `import database 's3://…'` / `create database 's3://…'`, with credentials chosen per database by a named profile, never written in the query; servers accept only allowed prefixes.
- Measure commit latency (p50/p99), commits/s with group commit, open time as the log grows, and expiry/GC pass time, and record them in the PRs and `design/engine.md`.

## Background

- `LogStorage` (read, putIfAbsent, list with `after`/`limit`, put, delete, info) is the only way the log, roots, partition sets, segments, retention records, staging, and data files are written. `LocalLogStorage` implements it over uni's FileSystem; `MemoryLogStorage` backs most tests.
- uni 2026.4.6's `ObjectStore` has `putIfAbsent` (S3/Azure `If-None-Match: *`, GCS `ifGenerationMatch=0`), `putIfMatch`, `get`, `getRange`, `head`, recursive `list`, and `delete` for S3, GCS, and Azure. Its `list` has no start-after or limit. Its errors are `StorageException`, not `IOException`.
- Phases 1–6 already did the protocol-side work: the committer resolves an `IOException` on put by reading `log/<seq>` and comparing the batch id, retrying the same bytes at the same seq and reporting `Unknown(txId)` after `maxTries`; opening lists `log/` after the root's seq and reads the tail in parallel (`Follower.catchUpListing`).
- What is still local-only: `LogWarehouse.open/create` build a `LocalLogStorage`; `LogFiles.sizeMismatch` stats data files through FileSystem; a table's data files are read by absolute path, and `ParquetSource.ofFiles` refuses remote file lists; the engine reads remote Parquet only for `s3://` and https, with one engine-wide `S3Settings`.
- GC and truncation call `info` per candidate file: on an object store that is a HEAD each, while a listing already carries size and time.
- No MinIO or localstack setup exists in the repo or CI; `design/testing.md` names none.

## Design

Lane: Standard (new user-facing capability; touches credentials and storage paths). The launch prompt carries the design and records merge authorization for the L-Store reliability chain, so this note is the transcription and proceeds.

Two PRs:

**PR 1 — `ObjectLogStorage` and the catalog over it (wvlet-lstore, catalog layer)**

- `ObjectLogStorage(store, ObjectUri root)` maps each `LogStorage` call to one request: `putIfAbsent` → `store.putIfAbsent`; `put` → a plain put (an object put is atomic, and every replace in the spec is already safe as a blind write: `catalog.json` copies its claim, segments and data files are written once); `delete` → delete; `info` → head; `list` → one recursive listing of `root/prefix`, then filter, sort, and cut by `after`/`limit`.
- Error mapping makes the existing unknown-result path apply: a timeout, connection error, 5xx, or throttling (`SlowDown`, 429) becomes an `IOException` (the committer reads back and retries the same bytes); not-found is `None`; access denied and other 4xx stay errors and stop the committer.
- Paths: the same `checkPath`/`checkPrefix` as local storage; the root key always ends at a `/` boundary, so `db` never lists `db2/`.
- `LogStorage.listInfo(prefix)` (default: list + info) returns size and time with each path; the object store answers it from the listing. Orphan removal and log truncation use it, so a GC pass costs listings plus deletes, not a HEAD per file.
- `LogFiles` size checks and `check` go through the database's storage, not FileSystem.
- `MemoryObjectStore` (an in-memory `ObjectStore` with conditional puts) backs tests; `FaultyLogStorage` over `ObjectLogStorage` covers "put landed but timed out", "put failed", and "read back fails N times → Unknown with the tx id".
- The catalog suites (commit, branches, roots/full roots, expiry, orphans, truncation, check, protocol, rewrite) get a storage factory and run again over `ObjectLogStorage(MemoryObjectStore)`.
- Measurements over an object store with injected per-request latency, and on a real bucket when one is available.

**PR 2 — attaching object-store databases (engine, runner, CLI, docs)**

- User flow: `create database 's3://bucket/prefix/prod' as prod with profile: 'analytics'` (or `import database …`), then use `prod.t` as with a local folder; `wvlet catalog check|expire|compact-catalog|rewrite-files 's3://…' [--profile analytics]` work the same. Failure modes are the existing errors (`CATALOG_NOT_FOUND`, `PERMISSION_DENIED` for a prefix the server doesn't allow, storage errors naming the URI).
- Credentials: `profile` names an AWS profile (`~/.aws/config`, SSO included) for `s3://`; non-secret `region`, `endpoint`, and `path_style` options reach S3-compatible stores such as MinIO and R2. `gs://` and `az://` use their default credential chains (ADC, Azure environment/CLI). Keys and secrets are never accepted as options. Without options, `s3://` uses the engine's existing S3 settings and the AWS default chain.
- Data files are read through the database's own store (ranged GETs pinned to the entry's size), so each database uses its own credentials and `gs://`/`az://` work, independent of the engine-wide `S3Settings`.
- A server checks database URIs with the existing `--allow-remote <prefix>` policy (`RemoteAccess.check`).
- Docs: lift "local folders only" on the L-Store page, `for-ai-agents.md`, and the bundled skill; record measurements in `design/engine.md`; `design/lstore-format.md` states that object stores satisfy the durability and put-if-absent rules.

## Alternatives and Why Not?

- Rename-based or lock-object commits on object stores: renames aren't atomic there, and locks add a liveness dependency; put-if-absent is already the only primitive the format needs.
- Reading data files through the engine's existing `RemoteFiles` with one engine-wide `S3Settings`: no per-database credentials, and no `gs://`/`az://`.
- Credentials as query options (`access_key: …`): leaks secrets into query text, history, and logs.
- A MinIO container in CI: adds a cloud dependency the testing page doesn't have; the in-memory store with conditional puts covers the protocol, and a real bucket covers the latency.

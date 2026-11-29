# ADR: Remote reads obey one process-wide policy and read one version of a file

Date: 2026-11-29 · PR #2659

## Context

- The engine opened every remote single file as a local path. Globs and Iceberg tables on `s3://` already reached uni's object stores, so a server's users could read S3 with the server's credentials.
- A server runs queries for others. A query that can name any URL reaches what only the server can: internal hosts, a cloud metadata service, buckets its role can read.
- uni's HTTP source follows redirects, sends no `If-Match`, and buffers errors that may quote a signed URL. Its S3 store takes no condition on ranged reads.

## Decision

- **The policy is process-wide and in `wvlet-lang`** (`RemoteAccess`), as `MemoryPool`'s process pool is: a session, profile, or connector can't choose another one. Every open checks it again, whatever is cached. Command line and embedded API: https and s3, and http only from localhost. Server: nothing, plus `--allow-remote` prefixes, set before anything can open a file.
- **Requests go to what was parsed.** `RemoteLocation` rejects what two parsers may read differently (user info, `.`/`..` also when encoded, control characters, unencoded characters), and requests are sent to its parts, not to the text. Prefixes compare scheme, host, port, and path, and must end with `/`.
- **The engine has its own HTTP source** on uni's `HttpChannel`, below uni's client: redirects are followed by hand, checking each hop, and never from https to http. S3 requests still go through `S3ObjectStore`, for signing, with a channel below it that adds the condition and checks the answer. S3 redirects are never followed.
- **Datasets get a guarded store.** Table metadata may name files anywhere, so the `ObjectStore` given to uni checks each object, and refuses writes.
- **A query pins one version of each file.** A source of a remote file is made per query, holds the size and validators of one HEAD, and every answer is compared with them.
- **Errors are built from codes.** No response body, cause, query string, or user info is quoted. A URL with a query string (presigned) is rejected.
- **Requests run on their own threads.** Pool threads aren't interrupted when a query is cancelled; they wait for the request and check `QueryToken` every 20 ms.

## Consequences

- What is guaranteed about versions: with a strong ETag (S3, most https), every byte of a single file in a query comes from one version, or the query fails, also when an answer carries no ETag. With a weak ETag or none, a change that keeps the size and what the server sends (ETag, Last-Modified) goes unnoticed, and footers are not cached across queries.
- A server that denies HEAD is asked for its first byte instead. A server that doesn't announce range support is asked for ranges only for files up to 64 MiB, since it may send the whole file.
- The policy covers paths the engine opens and file references in Wvlet. A DuckDB or Trino connector still opens what its own functions and raw SQL name, and follows redirects itself.
- Files read through a dataset (globs, Iceberg) are not pinned yet: an object overwritten during the query can mix versions, as before. They come next.
- A server writes no remote path, also not through DuckDB's `save to`.
- A server that denies HEAD and also ignores ranges has its whole answer read into memory before it is rejected, as uni's channel buffers it.
- Plans and results of local files don't change, so there is no `Optimization` toggle.

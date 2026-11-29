# Read Parquet from https and S3

## Goals

- `from 'https://.../x.parquet'` and `from 's3://bucket/x.parquet'` run on the wvlet engine with row-group parallelism, instead of failing with NoSuchFileException.
- A server never lends its network position or cloud credentials to the people who can query it, unless its operator says so.

## Background

- Uni has HTTP range and S3 sources with the AWS credential chain. The engine opens every remote path as a local file.
- Probe (2026-11-29, throwaway): with uni's HTTP source at the one place single files open, count, sum, TPC-H q1- and q6-like, and `limit` queries on a 441 MB file (98 row groups) returned what the local file returns, reading 10-107 MB in about 100 requests. 30 ms of latency per request added at most about 0.8 s to a query. The machine was busy and each time includes JVM start, so only requests and bytes are reliable.
- Two costs showed: `limit 5` read 127-140 MB, as every scan thread starts a row group, and a count read 10-19 MB that a footer alone can answer. Footers are not cached for remote files.
- A wvlet server runs queries for others. A query that can name any URL can reach hosts only the server can reach, such as a cloud metadata service, and an `s3://` path would be signed with the server's credentials.

## Design

Lane: Standard (credentials and network access are always-gate areas).

- **User flow:** the user runs a query on a URL or an `s3://` path. Public https needs no setup. S3 uses the credentials the AWS CLI would use. A missing object, a denied request, or a server without range support is a status-coded error naming the path, with no credential in it.
- **Access policy**, checked where the engine opens a remote path:
  - Command line and embedded API: https and s3 allowed. Plain http only for localhost.
  - Server: remote paths are off. `wvlet server --allow-remote <prefix>` (repeatable) allows paths under a prefix, such as `s3://bucket/sales/` or `https://data.example.com/`. The prefix is matched on the parsed scheme, host, and normalized path, and redirects are not followed out of it.
- **S3 settings** come from the standard AWS environment and profile. The connector's `s3Region`, `s3Endpoint`, `s3PathStyle`, and `s3Anonymous` properties override them. Keys are never read from a profile file.
- **Versions:** footers are cached by path, size, and ETag, and a scan fails rather than mixing two versions of an object.
- **Order of work:** 1. single Parquet files on https and s3, with the policy. 2. globs, folders, and Iceberg on s3. 3. small reads (`limit`, count). gs, az, CSV, JSON, writes, and the browser are later.
- Tests run against an in-process range server and S3 fake, with latency, failures, and changed objects.

## Alternatives and Why Not?

- Allowing remote paths on servers by default: any user of the server could read what its machine and role can.
- S3 keys in the profile file: they get committed and copied; the AWS chain already covers environment, profiles, SSO, and roles.
- Downloading whole files first: the q6-like query reads a quarter of the file.

# Read storage locations with short-lived credentials of the user

**Problem.** The server reads all S3 locations with one AWS credential. A mistake in the access check would expose every bucket, and CloudTrail names only the server.

**Outcome.** A location may name an IAM role. The server assumes it for each user and location, narrowed to the location's prefix and to what the user was granted. The storage itself then refuses everything else.

## Design

- `locations.jsonc`: a location takes `role` (an IAM role ARN) and `externalId`, or `profile` (an AWS profile of the server) for a store without STS, whose static keys can't be narrowed.
- The session policy allows `s3:GetObject` on `<bucket>/<prefix>*` and `s3:ListBucket` on the bucket with the condition `s3:prefix` = `<prefix>*`. Writes come with `save to 's3://…'` (item 3).
- The session name and the tags `user` and `org` identify the user. Both are cut to the characters and lengths that STS takes; a digest keeps two users with the same cut name apart.
- **Where the credentials are chosen.** A server session belongs to one principal and has an engine of its own, so the engine maps a path to `S3Settings` with the id of a provider in `S3Credentials`. Schema reads while compiling and scans both go through `WvletEngine.engineFileSource`, so neither can use the server's own credentials for a location with a role.
- **A missed path fails, and never falls back.** Flow runs (`FlowRunLauncher.execute`, `FlowStageTask`) and builds make connectors of their own, not those of a client. So `RemoteFiles` and `RemoteTable` refuse a path in a location with a role unless its `S3Settings` name that location's credentials. An entry point that forgets to set the user gives an error, not the server's credentials.
- An id holds the location and the principal, never a key. `RemoteTable.contentKey` and the caches of files and footers have the S3 settings in their keys, so users don't share entries.
- Admins use the role too, so that CloudTrail names them.

## Clusters and pools

- A scan with a credentials id stays on the server today. First keep that, and document it.
- A stage on a pool gets the role and the user in its task, not keys, and assumes the role itself. Its task role needs `sts:AssumeRole`.

## To check while implementing

- The caches of heads, footers, and schemas in `RemoteFiles` have the S3 settings in their keys (`RemoteFile.Key`), and so has `RemoteTable.contentKey`. Still to check: `RemoteText`, `HeldFiles`, `RemoteS3.regions`, and `LogDataFiles`.
- `RemoteTable` and `RemoteFiles` open some files with `S3Settings.default`: https only, or S3 too?
- Glob listings with the `s3:prefix` condition, whose prefix may be longer than the location's.

## Validation

A fake STS that keeps each session's policy, and an S3 API that enforces it. With the access check bypassed on purpose, a user is still refused by the storage, and the same read succeeds with a grant.

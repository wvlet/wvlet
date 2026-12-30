# Storage locations: grant folders of a bucket to users and groups

**Problem.** With an access policy, every user who may run queries reads every path under `--allow-remote`, so users of one server can't share a bucket without seeing each other's files.

**Outcome.** The operator names folders in `locations.jsonc`, and admins grant them: `grant read on location sales to group analysts`. A remote path in a statement works only with a grant on its location.

## Rules

- Locations are in `WVLET_HOME/server/locations.jsonc`, read at start: `{"locations": {"sales": {"path": "s3://bucket/sales/"}}}`.
- Privileges: `read`, `write`, and `ownership`, which includes both. `write` doesn't include `read`.
- Locations can't overlap, or the server doesn't start. So a path or glob is in one location at most.
- Under a policy, a path outside of all locations needs an admin, also with `--allow-remote`.
- The refusal is the same for a location without a grant and for a path in none, so it doesn't tell what exists.
- A table or file in a location leads to no file outside of it (Iceberg metadata, https redirects), for admins too. Otherwise whoever writes to one location could read another through the server.
- Paths in the options and properties of tables and schemas need `write`, since the database opens them with a shared credential.
- `import database` and `create database` stay admin-only.
- With no policy, statements are not checked, and nothing changes unless a `locations.jsonc` is added.

## Not in this PR

- Credentials for each user and location, so that the storage refuses too.
- `save to 's3://…'` on a server.

## Validation

Two users with one prefix each over an S3 API, refusals before any grant and a control that succeeds (`ServerLocationAccessTest`), the generated attacks of `AccessCheckAttackTest`, and `ImportDatabaseAccessTest`.

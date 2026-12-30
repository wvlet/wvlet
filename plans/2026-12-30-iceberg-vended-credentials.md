# Vend storage credentials with Iceberg tables

A client that loads a table from the server's Iceberg catalog needs access to the bucket, which undoes the grants.

- A database in `databases.json` may have a `role`, only for clients. The server reads and writes as before.
- For a client that asks for `vended-credentials`, a load assumes the role with a policy that names each file of that version: get only, no wildcard, no listing.
- Without a role, off S3, or with more files than a policy can name (2,048 characters), the client gets the table, no credentials, and the reason in a property.
- Each load is a new session, tagged with the user, that lasts an hour.

Tests: a store that enforces the policy refuses another table, files of older versions, the log, listings, and writes; uni's client and DuckDB read with nothing but these credentials.

# Read a server's tables through the Iceberg REST protocol

Other engines can't read a server's shared databases by name. `wvlet server` answers the read part of the Iceberg REST protocol at `/iceberg`: a warehouse is a database, a namespace is a schema.

- The same keys, tokens, and grants as queries. Hidden and missing names have the same answer.
- Authentication runs for every method of the path, not only POST.
- Loading a table exports its latest version, only if it changed, to a folder apart from the user's own exports. Replaced metadata stays for clients that still read it.
- Read-only: other methods answer 406, and `config` doesn't list them.
- Tables that Iceberg can't hold fail with the reason.

Credentials for the files come next (catalog 3). Until then clients use their own.

Tests: uni's client and DuckDB read the same rows as Wvlet; each endpoint without a token, without `run_job`, and without a grant; a revoked grant; commits between loads.

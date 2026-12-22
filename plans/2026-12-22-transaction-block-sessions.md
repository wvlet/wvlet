# A session of its own for each transaction block

## Goals

- Clients of one `wvlet server` run `transaction { … }` blocks at the same time.
- While a block is open, other clients' writes commit on their own, and other clients don't see the block's uncommitted rows.

## Background

- The server's runners share one `ConnectorProvider`, and so one `WvletEngineSession` per connector. The open block was a field of that session, and its staged changes a field of each shared `LogWarehouse`.
- Tests on two runners showed: a second block failed with "transaction blocks don't nest"; another client's `append` was staged into the open block, reported as done, and lost when the block was discarded; and other clients saw the block's uncommitted tables and columns.
- Clients share the session on purpose: tables in memory, imported databases, open L-Store catalogs, and generated tables are common to them.

## Design

- Lane: Express. A bug fix with a clear diagnosis; no stored format, commit protocol, or syntax changes.
- A block runs on a copy of the shared session: its own table registrations, compile-time catalog, and staged changes (`LogWarehouse.sibling`, as mirror compaction uses). It shares the L-Store catalogs (the log), the memory pool, hosted catalogs, and the sources of registered tables.
- The copy reads every L-Store table at the version its changeset is based on, so a commit that lands while the block opens is either read or conflicts.
- When the block ends, the shared session registers what the block committed, and takes over what isn't transactional: tables in memory and new schemas' databases.
- A `COMMIT_CONFLICT` still re-runs an L-Store block, on a new copy. An OLTP block is still never re-run.
- The shared session never has a block open, so nothing waits for one.

## Alternatives and Why Not?

- An engine session per server session: clients would stop sharing tables in memory and imported databases, and each would open every L-Store catalog.
- Block state per runner inside the shared session: every path that reads a registered table or a warehouse would need to know its runner.
- A lock held for a block: one client's block would stop every other client.

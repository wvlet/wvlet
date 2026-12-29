# `use` statements of one server client stay with it

## Goals

- `use database`, `use branch`, `use gpu`, and `use cpu` of one client of `wvlet server` change nothing for the others, which today read and write other tables without an error.

## Background

- The runners of a server share one `WvletEngineSession` per connector. It holds the current database, the branch (in `LogWarehouse`), and the device.
- Tables in memory, imported databases, and declared constraints live in the same session, and clients rely on sharing them.
- `use <connector>` and `use schema` are state of each runner already.

## Design

- Each client gets an engine session of its own over the shared one, from `ConnectorProvider.forClient()`. The CLI has one client and keeps the plain session.
- The current database and the device are fields of the client's session. Names resolve there for the compiler, the access check, and the engine alike, so a statement reads the database that its check saw.
- A client on another branch than the shared session opens the database again on that branch, and registers its tables for itself alone. Everything else stays shared. Back on the shared branch, it shares the tables again.
- Under an access policy, `use database` stays for admins only.

## Alternatives and Why Not?

- Write the database into names while compiling, as `use schema` does: covers neither branches nor devices, nor statements that name no table (`show branches`, `create snapshot`).
- Copy the whole session per client, as a transaction block does: clients would no longer see each other's tables in memory and imports.

# Access control for Snowflake and Trino connections

## Goals

- Phase 5 of [access control](2026-12-13-access-control.md): a hosted server reaching Snowflake and Trino through one service credential per connection must not let a grant on one connection's catalog open a same-named catalog on another, or a catalog the admin never meant to serve.
- Backend query history must name the Wvlet user and query id, so a Snowflake or Trino admin can trace a query to a person.
- Document a least-privilege setup, so the connection's own credential is a tight ceiling under Wvlet's grants.

## Background

- Grants name catalogs by the backend's catalog name (`AccessCheck.qualify`: a Snowflake database, a Trino catalog), not by the connection. `sf.public.t` through connector `sf` with database `PROD` is checked as `table prod.public.t`.
- One credential reaches more than its configured catalog: Trino reaches every catalog its user may see (`tr.iceberg.s.t`, `use tr.iceberg.s`), and Snowflake every database of its role. A 3-part name `c.s.t` whose `c` is not a connector name goes to the active connection as written.
- So with connections `a` (Snowflake account 1) and `b` (account 2, database `FIN`), a user granted `read on catalog fin` for `b` can read account 1's `FIN` by writing `fin.s.t` while `a` is active.
- `use <connector>` switches the active connector, but the raw-SQL check keeps asking for `usage` on the profile's default connection (`GlobalContext.defaultConnectionName` is set once), so `use tr` then `sql"…"` is checked against the wrong connection.
- System schemas are already plain schemas to the check: `information_schema` under a catalog, `snowflake.account_usage` in the `snowflake` database, Trino's `system` catalog. They need grants like any other; nothing exempts them.
- `show catalogs` / `show schemas` / `show tables` and name resolution already filter by grants (`AccessFilteredCatalog`, `AccessCheck.rewriteShows`).
- Snowflake connections are one shared JDBC connection per connector; Trino sends `X-Trino-Source` from the profile on every request. Neither carries the Wvlet user today.

## Design

Lane: Standard (security boundary), pre-approved by the goal's design; merge authorized by the launch prompt.

### PR 1: catalogs belong to one connection

- A Snowflake or Trino connector serves its configured catalog plus the catalogs listed in its `catalogs` property (Snowflake databases or Trino catalogs). Under an access policy, a non-admin's table, write target, `use`, or `show` that reaches such a connection in another catalog is not found, as a hidden object is. Admins are unchanged.
- The connection a name reaches is the one it is sent to: its connector prefix, else the active connection. Engine databases and other connector types (DuckDB, in-process engine, source connectors) are not bound.
- A server started with an access policy rejects a profile in which two Snowflake or Trino connectors serve the same catalog name, so a catalog grant means one connection.
- `use <connector>` makes that connector the active connection for the raw-SQL `usage` check too.
- `show catalogs` for a non-admin lists only catalogs that are both visible and served by their connection.
- System schemas: no exemption. Tests pin that `information_schema`, `snowflake.account_usage`, and Trino `system.*` need grants, and that `snowflake` / `system` catalogs must be listed in `catalogs` to be reachable.
- Docs: design/access-control.md contracts; a website section on connections (service credential as the ceiling, one Snowflake role or Trino user per Wvlet catalog set, `catalogs`, what `usage on connection` reaches).

### PR 2: audit tags

- Each statement a server session sends to Snowflake carries `QUERY_TAG` = `wvlet:user=<user>,query_id=<id>`, set per statement (the JDBC connection is shared by sessions, so no `ALTER SESSION`).
- Each Trino request carries `X-Trino-Client-Tags` with the same user and query id, and `X-Trino-Source` stays the profile's source.
- Tags carry identity for audit only; Snowflake and Trino still authorize as the service credential.

## Alternatives and Why Not?

- **Key grants by connection (`table sf.prod.public.t`).** Changes every grant and the merged syntax; unique catalog names per server give the same isolation.
- **Mirror grants as Snowflake roles.** Out of scope in the goal: two sources of truth.
- **Leave unlisted catalogs reachable.** Fails open: any catalog the service credential reaches becomes grantable by name.
- **`ALTER SESSION SET QUERY_TAG` before each query.** Races between sessions sharing the connection.

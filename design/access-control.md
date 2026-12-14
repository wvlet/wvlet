# Access control

Grants on catalogs, schemas, tables, and connections, checked in the compiler so every backend gets the same check ([plan](../plans/2026-12-13-access-control.md)). Code: [`wvlet.lang.access`](../wvlet-lang/src/main/scala/wvlet/lang/access/) and [`AccessCheck`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/AccessCheck.scala).

## Contracts

- **Allow-all is a no-op.** With `AccessControl.allowAll` (no policy configured), `AccessCheck` returns at once and `GlobalContext.visibleCatalog` returns the catalog itself. Don't add work outside these two guards.
- **The check never changes plans for an admin.** Admins run the phase, the catalog filtering, and the scan assertion, and always pass; only non-admins get `show` rewritten. `AccessCheckConformanceTest` compiles every `spec/basic` file both ways and requires identical SQL.
- **Hidden is absent.** `AccessFilteredCatalog` drops schemas and tables without `usage` from lookups and listings, so name resolution treats them exactly as missing. This is an input to the name lookup modeled in Lean, not a new rule: no Lean file changes, and `NameLookupConformanceTest` must keep passing.
- **Unresolved names are checked too.** A `TableRef` the catalogs don't know goes to the backend as written, so `AccessCheck` qualifies it like a table: not found when hidden, `read` otherwise.
- **`usage` doesn't inherit; other privileges do.** A `usage` grant covers only its object. Every other privilege covers what is inside its object and implies `usage` on it (`AccessPolicy.check`).
- **Definitions are checked when used.** Model, flow, and function definitions are walked leniently (a denial is ignored). A `ModelScan` walks the model's body strictly with the caller's grants. `sql"…"` written in a model body counts for that model; elsewhere in a user unit it needs `usage` on the connection for the whole unit. Stdlib templates are exempt because the check reads the user unit's parsed plan.
- **Scan assertion.** `GenSQL.expand` (model expansion, used by SQL generation, federation fragments, and the engine) calls `AccessCheck.assertScansChecked`: every `TableScan` or `TableRef` must be among the names the check allowed in the current compile (the set is cleared when `AccessCheck` starts). A miss without `read` is `PERMISSION_DENIED`; with `read` it is an internal error for non-admins and a warning for admins.
- **Unknown means existing.** A write target in a catalog the compiler can't look into is checked as an existing table, and names longer than `catalog.schema.table` need an admin. `show` of one table or schema reports a hidden one as not found; the backend's own roles need an admin.
- **Grant statements never reach a backend.** `grant` / `revoke` (`PrivilegeCommand`) need `ownership` on the object; `AccessCheck` qualifies the object and stores it in `target`, and the runner grants on exactly that object. `show grants` (`ShowGrants`, and SQL's `Show(grants)` under a policy) compiles to `Values` from the policy for every principal, admins included: on an object it needs `ownership`, to a grantee membership (`AccessControl.granteesOf`), and bare it lists the principal's own grants (all for an admin). Without a policy, `PrivilegeCommand` and `ShowGrants` fail in `AccessCheck` with `NOT_IMPLEMENTED`; SQL `show grants [on [table] t]` stays a `Show(grants)` and passes through to Trino. Grant checks are strict inside definitions too, since the listing is rewritten wherever it appears.
- **A catalog belongs to one connection.** A Snowflake or Trino connector serves its configured catalog and those its `catalogs` property lists (`Profile.servedCatalogs`, set on the compiler with `setServedCatalogs`). For non-admins, a name that reaches such a connection (its connector prefix, else a pinned model's connector, else the active connection) in another catalog is absent: `visibleEntry` hides unserved catalogs of a connector's provider, and `AccessCheck` reports reads, writes, DDL, and `use` of them as not found. A server with a policy rejects two such connectors serving one catalog name (`checkServedCatalogs`). Other connector types and engine databases are not bound.
- **The active connection follows `use`.** `switchConnector` sets `GlobalContext.defaultConnectionName`, which raw SQL, table functions, and unprefixed names are checked against.
- **Fail closed.** `FileAccessControl` throws when its file is missing or invalid at startup; a bad edit keeps the last good policy (`refresh`, called once per compile).

## Adding a plan node

A new relation or statement that reads a table, file, or connection, or changes a table, needs a case in `AccessCheck.Checker.checkNode` (or `checkSave` / `checkDDL` / `checkCommand`). Otherwise it is either unchecked or, for scans, fails the scan assertion for non-admins. Cover it in `AccessCheckTest`, and run `./sbt "langJVM/testOnly wvlet.lang.access.*" "runnerJVM/testOnly *EngineAccessControlTest"`.

## Not yet

- Projects, `run_job`, and per-run checks of flows.

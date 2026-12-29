# Let non-admins run `use database` under an access policy

## Goals

- Under an access policy, a user without admin rights may run `use database prod` on a database they have `usage` on, and then write `orders` for `prod.main.orders`.
- The switch grants nothing: every read and write is still checked against the user's grants.

## Background

- Only an admin could switch, because the switch held for every client of a server. Since #4132 it holds for the client's own session.
- The check and the engine each look a name up. The engine reads `s.t` in the current database if that has a schema `s`, and in the connector's own catalog otherwise. Another client can drop that schema between the check and the run, so a check alone can't tell what such a name reads.
- The compiler of a client knows only the databases that this client imported, while the engine knows those of all clients.

## Design

Lane: Standard — it loosens an access rule. The direction was approved on 2026-12-29, and so was the merge of this one PR.

- The user flow: run `use database prod` by itself, then write names without a database. `use database wvlet` goes back. A database without `usage` is reported as not found, with the same message as one that doesn't exist.
- For a non-admin with a current database, the compiler writes that database into the names of a statement, as it does for the schema that `use schema` chose. The engine then reads the name that was checked.
- Names in a definition from before the switch stay as written. The check takes `t` and `main.t` for tables of the current database, as the engine does, and refuses `s.t`.
- Names after a switch in the same script are refused, as after `use schema`: the script was compiled before the switch ran.
- Two holes that exist on develop without a switch are closed on the way, since the same lookup decides them: the owner of the connector's catalog could read and drop `h2.shared` in a database that another client imported, and the owner of one database could list the tables of all of them with `h2.information_schema.tables`.
- An admin's plans, `use branch`, the statements only an admin may run, and everything without a policy stay the same.

## Alternatives and Why Not?

- Only drop the admin rule: names would be checked under the connector's own catalog and read from the current database.
- Resolve names in the check alone: leaves the gap for `s.t` between the check and the run.

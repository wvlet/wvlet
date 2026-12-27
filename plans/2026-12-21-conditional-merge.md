# Conditional merge with `append to t on keys`

## Goals

- Let a single statement apply a change feed to a table: update some matched rows, delete others, insert new keys, and remove rows the feed no longer has. Today this takes several statements or a connector's own SQL.
- Keep one write statement for keyed writes, so `append to t on k` stays the simple upsert and gains clauses only when needed.
- Make SQL `MERGE INTO` (already parsed by `SqlParser`) run, on connectors and on the Wvlet engine, by mapping it to the same plan.

## Background

- `append to t on k1, k2` (`AppendTo.keyColumns`) is an upsert: a match replaces the row's mapped columns, the other rows insert. `GenSQL` lowers it to `MERGE INTO ... WHEN MATCHED THEN UPDATE SET ... WHEN NOT MATCHED THEN INSERT`. The Wvlet engine runs it in `TableWriter.appendTo`, which rewrites only the L-Store files whose statistics may hold an incoming key, and OLTP tables run it through `KeyedWrites.append` (`wvlet-runner/.jvm`, keys must be the table's primary key).
- What it can't express: a condition on a branch, an update that reads the existing row (`visits = users.visits + new.visits`), a delete on a match (CDC tombstones), and deleting target rows that the feed lacks (mirroring a full snapshot).
- `SqlParser.merge()` parses only one `WHEN MATCHED THEN UPDATE SET` and one `WHEN NOT MATCHED THEN INSERT VALUES` into `Merge` (`sqlPlan.scala`). No code generates SQL from that node or runs it.
- The Wvlet engine doesn't run `update` yet (`table-management.md`), so it has no path for expression updates today.
- When several incoming rows match one table row, engines disagree today: the Wvlet engine applies them in turn (last wins), while DuckDB's `MERGE INTO` fails ("cannot affect the same target row more than once").
- Access control: `append to`, keyed or not, needs `append` on the table; `delete` and `update` need `write` (`AccessCheck.checkSave`).

## Design

Lane: **Standard**. This adds syntax and engine behavior, and it touches access control, an always-gate area.

User flow:

- A user loading a CDC feed writes:
  ```wvlet
  from user_changes
  append to users on user_id
    when matched and new.op = 'delete' then delete
    when matched then update visits = users.visits + new.visits, name = new.name
    when unmatched then insert
  ```
- A user mirroring a full snapshot adds `when missing then delete`.
- They check the result with an ordinary `from users`, and back out with time travel on L-Store (`users at version ...`), as for any write.

Decisions:

- **Syntax**: `when` clauses after `append to t on keys`, following SQL `MERGE` semantics: clauses are tried in order and the first whose condition holds applies. `when matched` (a table row with the key) takes `update <col> = <expr>, ...` or `delete`. `when unmatched` (an incoming row with a new key) takes `insert`, which maps columns by name as the keyed append does today, or `insert <col> = <expr>, ...`. `when missing` (a table row no incoming row has) takes `delete` or `update`. SQL's `not matched` and `not matched by source` map to `unmatched` and `missing`.
- **Naming the two rows**: `new.<col>` is the incoming row and `<table>.<col>` (or the last name part) is the existing one, even when the input query also reads the table. A bare column name that both rows have is ambiguous and fails, as in SQL.
- **No `when` clauses** keeps today's behavior exactly (replace on match, insert otherwise), on every engine.
- **Defaults when only some clauses are given**: a kind of row that no clause covers is left alone. For example, with only `when matched then update ...`, new keys are not inserted. This matches SQL `MERGE`.
- **A missing table**: a merge with `when` clauses fails when the table doesn't exist, since its clauses read the table's columns; plain keyed append still creates it.
- **Several incoming rows matching one table row** is an error on every engine, plain keyed append included: the result would otherwise depend on row order, and DuckDB already fails (sql-semantics: DuckDB, then fail closed). This changes the Wvlet engine's last-wins behavior.
- **Connectors**: lower to `MERGE INTO`. DuckDB runs every clause form. Trino and Snowflake have conditions and `delete` but no `when missing`, and Hive allows at most two `matched` clauses; each rejects what it lacks at compile time, naming the clause.
- **Wvlet engine**: keep the existing file-pruned rewrite (`appendToWarehouse` → `replaceFiles`, not the Lean-gated incremental apply). The engine computes each matched pair's action and new values with a key join of the incoming rows and the touched files' rows, then writes the result in the same single snapshot as today. `when missing` must read every file, so only that clause gives up the pruning. The same evaluation gives the engine expression updates, so the docs' "doesn't run `update` yet" notes are revisited. OLTP tables get the same clauses in `KeyedWrites`; there `when missing` scans the whole table inside the transaction.
- **SQL `MERGE INTO`**: `SqlParser` builds the same `AppendTo` plan (with all clause forms: `AND cond`, `DELETE`, `INSERT (cols) VALUES (...)`, `NOT MATCHED BY SOURCE`) when its `ON` compares same-named columns of the two sides; other `ON` conditions are rejected. The `Merge` node is removed.
- **Access control**: every keyed append, with or without `when` clauses, requires `write`, since it replaces rows. Plain `append to` keeps `append`. This is a case in `AccessCheck.checkSave`, kept a no-op without a policy and covered by `AccessCheckConformanceTest`.
- **Incremental models**: no change. Updates and deletes reach dependent models as file changes, as `delete` and keyed append already do.
- **Docs**: the keyed-append section of `table-management.md`, `for-ai-agents.md`, and the bundled skill.
- **Tests**: parser and formatter round trips, generated SQL on DuckDB and Trino, engine results on memory, L-Store, and OLTP tables compared against DuckDB, access checks, and spec cases under `spec/basic`.

## Alternatives and Why Not?

- **A new `merge into t using src on cond` statement**: repeats the SQL shape and creates a second keyed-write statement next to `append to ... on`.
- **Arbitrary `on` conditions instead of key columns**: loses the key-based file pruning and the OLTP point lookups. SQL input with a non-equality condition would still be accepted for connectors only.
- **Three statements (update, delete, append)**: not atomic outside a transaction block, and each one re-reads the feed.

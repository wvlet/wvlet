# L-Store changesets, phase 1: `system.changesets`, `changes()`, and `wvlet changes`

Phase 1 of [2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md). That plan holds the survey, the full design, and later phases; this note records only what phase 1 settles.

## Goals

- People and agents can see what each committed transaction did (`system.changesets`), and read a table's row changes between two versions in commit order (`changes(t, from: a)`), from Wvlet and from the CLI as JSON lines.
- Incremental models keep using `fileChanges` in this phase. They move to the net form of `changes` in phase 2, once delete files are covered.

## Background

- The log already holds every transaction (`[tx_id, author, reads, conditions, operations]` per batch). `system.commits` keeps one row per `tx_id` with version, author, kinds, and time, but no order inside a group-committed batch and no per-table summary.
- `LogWarehouse.fileChanges` gives one net file diff of a table for incremental builds. It gives up on delete files, schema changes, and replaced tables. It has no per-transaction order, no metadata, and no updates.
- `LogCatalog.storage` already reads a branch's batches across its fork, so reading `log/<seq>` needs no new storage code. Batches below the horizon may be deleted; full roots then hold only the commit rows.
- Table function calls name arguments with `x = v`, `x => v`, or `x := v` (in scalar calls `x = v` stays a comparison). Only model activation accepts `x: v`, and `from` and `to` are reserved tokens. The approved plan writes `changes(t, from: a, to: b)`.
- `AccessCheck` checks a table function call only as `usage` of the default connection, not `read` on a table.
- `show versions in t` already lists a table's versions, which is where a user finds a `from`.

## Design

Lane: Standard — new syntax, a new system table, and a new CLI command. The launch prompt carries the approved plan, so work proceeds; merging waits for the user's approval.

- **PR split.** (1) Lean and `system.changesets`. (2) `changes()`. (3) `wvlet changes` with docs for AI agents and the skill. Each PR updates its design pages and user docs.
- **Lean first (PR 1).** `ZSet.lean` gets per-transaction changes and `changes_compose`: the changes of a sequence of transactions, each taken against the state the earlier ones left, carry the rows at `a` to the rows at `b`. This extends `diff_split` from one diff to a sequence, and gives the net form (`changes_net`) and empty compactions as corollaries. It also gets consolidation within a transaction and key pairing, each proved not to change the Z-set; pairing turns only one-to-one key matches into updates. PR 1 adds proofs only. PR 2 adds trace cases with the Scala code they replay against, and regenerates the fixture and runs `IncrementalConformanceTest` in the same PR.
- **`system.changesets` (PR 1).** One row per transaction at the pinned version, newest first: `version`, `tx_ordinal`, `tx_id`, `author`, `time`, `message`, `merge_from`, `relations` (an array of `[relation id, name, kind, change]`). It decodes the batches above the horizon. Below the horizon it lists the root's commit rows, with null `tx_ordinal` and `relations`. `message` and `merge_from` are null until workspaces add them. No format change.
- **`changes()` (PR 2).**
  - Syntax: `from changes(orders, from: 120 [, to: 130] [, net: true] [, key: [id]])`. The range is `(from, to]`: `from` is the last version the reader already has, and `to` defaults to the pinned version. Table function calls (not scalar calls) accept `name: value`, with the reserved `from` and `to` allowed as names when a colon follows.
  - Users find versions with `show versions in orders` or `system.changesets`; the docs and the skill point there.
  - Columns: the table's columns, then `_change`, `_version`, `_tx_ordinal`, `_tx_id`, `_author`, and `_time`, in `(_version, _tx_ordinal)` order.
  - Each transaction contributes its added files' rows as inserts and its retired files' rows as deletes, against the state before it (earlier transactions of its batch included). `RewriteFiles` and the add it names contribute nothing.
  - Equal rows on both sides of one transaction cancel, so copy-on-write carry-over disappears. A delete and an insert of the same key, from `key:` or the table's declared primary key (not its other unique keys), become `update_before` / `update_after`.
  - `net: true` sums the whole range into one Z-set, extending `fileChanges`. Its rows carry `_change` but null transaction columns, since a net row may come from several transactions.
  - Clear errors, each with a `StatusCode`: delete files in the range, a schema change, a drop, replace, or restore, `VERSION_EXPIRED` for an expired `from`, and `NOT_IMPLEMENTED` on DuckDB, Trino, and other non-L-Store backends.
  - `changes` reads its table, so `AccessCheck` gets a case for it that requires `read` on the table, as a table scan does; `design/access-control.md` and `AccessCheckTest` cover it.
- **Engine.** The engine evaluates `changes` like other table functions, so filters, projections, joins, and `save to` work over it. Transactions with only inserts or only deletes stream their files. One that both retires and adds files holds those files' rows in memory to consolidate them; the result reports the bytes it read. No optimizer rule changes, so no `Optimization` toggle is needed.
- **CLI (PR 3).** `wvlet changes <db> <table> --from <v> [--to <v>] [--format jsonl]` writes flat JSON lines: the row's columns plus the change columns. `<db>` is the database's path or URI, as the `wvlet catalog` commands take it. It runs the same query as `changes()`; `--net` and `--key` are left out, since a query covers them. Subscriptions, `--follow`, and Debezium come in later phases.
- **Tests.** Group-committed batches with appends, `save to`, copy-on-write deletes, and compactions: the per-transaction changes applied to the rows at `a` equal the rows at `b`, and they sum to the net form. Tests also cover update pairing with and without a key, each error case, `system.changesets` below and above the horizon, and the CLI output.

## Alternatives and Why Not?

- **`changes(t, from_version = 120)`, with today's argument syntax.** It needs no parser change, but the approved plan, the docs for agents, and the later `since: subscription` form all use `name: value`.
- **One PR.** The Lean proofs, the engine function, and the CLI each need their own review, and the combined diff would be too large to review.
- **Materialize every transaction in memory.** Simpler, but a large append would hold its whole file in memory, though it needs no consolidation.

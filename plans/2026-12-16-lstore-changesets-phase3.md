# L-Store changesets, phase 3: subscriptions

Phase 3 of [2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md) (phases 1–2: [phase 1](2026-12-14-lstore-changesets-phase1.md), [phase 2](2026-12-15-lstore-changesets-phase2.md), #3273, #3315, #3320, #3341). The parent plan holds the design ("Subscriptions (cursors)", "Delivery"); this note records what phase 3 settles.

## Goals

- A consumer keeps a named cursor on a branch (a **subscription**) and reads `changes(t, since: subscription 's')`. While it stays within `max_lag`, expiry keeps every file and log batch its next read needs, so it never misses a change.
- A stalled consumer can't hold storage forever: past `max_lag` its subscription turns stale, stops pinning, and its reads fail with `SUBSCRIPTION_EXPIRED`.
- `wvlet changes --subscription s [--follow]` is an at-least-once consumer loop that waits on the log tail without listing.
- Incremental models, whose recorded versions are in-database cursors, pin retention the same way.

## Design

Lane: Standard (new stored format, syntax, and CLI). The launch prompt carries the approved parent plan and its decisions (`max_lag` 7 days by default, settable per subscription; flat JSON lines by default).

- **Records.** `subscriptions/<branch id>/<name>/<n>.json` (`main` for the main branch, `n` 20 digits from 1), put-if-absent, never replaced: `{"name","branch","tables":[ids],"version","max_lag_millis","time","state"}` with `state` one of `live`, `stale`, `dropped`. Every change of a subscription is the next record: create, advance (version never moves back), the stale mark, and drop. One put-if-absent sequence orders them, so an advance racing a stale mark or a drop loses and re-reads, and a name is re-created after a drop by the next record. The parent plan's separate `stale` file would need a second read on every access and a rule for re-created names.
  - The latest record is in force. A reader that knows record `n` reads `n + 1`, … until one is missing; it lists the subscription's folder only the first time (or when `n` was collected). Garbage collection deletes a record once a later one is older than the grace period, oldest first, as retention records.
  - `tables` empty means every table of the branch.
- **Pin.** An expiry pass reads the live subscriptions before it computes floors. Each caps the floor of its tables (the branch floor, when it follows every table) at its version, so their files, and the log batches after it, stay. Floors never move back, so a cap can only hold a floor, and the expiry keeps of `Expiry.lean` (`expire_keeps`, `keep_mono`) apply unchanged.
- **Creation is linearized with expiry** through the retention record: `create subscription` puts its record at the branch's head `h`, then puts retention record `m + 1` unchanged (where `m` is the latest it read before its put). An expiry pass reads the subscriptions inside its `RetentionRecord.update`, so either its put wins and the creator re-reads a floor (retrying at a new head when a floor passed `h`), or the creator's wins and the pass retries, now seeing the subscription. Advancing needs no bump: a cursor only moves forward.
- **Lag and stale.** Lag counts from the batch time of the first version after the cursor that changes a followed table; a caught-up consumer has none. When it passes `max_lag`, the pass puts the stale record. A stale subscription keeps pinning for one grace period after its mark, then stops. A read checks the latest record first and fails with `SUBSCRIPTION_EXPIRED`; a read that started before the mark finishes within the grace period, so every file it reads is still kept.
- **Lean first.** `WvletFormal/LogCatalog/Subscriptions.lean`: (1) with a live cursor as a cap, every file `changes(t, from: cursor)` reads (the read at the cursor and every file added after it) is kept, by `expire_keeps`; (2) two passes that read the same subscription at cursors `c1 ≤ c2` keep sets that both hold that read's files (`keep_mono`), so concurrent passes and advances never delete one; (3) the stale rule: a read that checked a live record at `t0` and ends before `t0 + grace` reads only kept files, and a read after the mark fails; (4) creation: under either order of the two retention puts, the subscription's head is at or above the floor the next pass records. The fixture gains subscription cases replayed against `CatalogExpiry.floorOf` and `kept` in `LogCatalogConformanceTest`.
- **Language (PR 2).** `create subscription etl [on orders, customers] [with max_lag: '3 days']`, `drop subscription etl`, `show subscriptions` (reads `system.subscriptions`: name, tables, version, max_lag, lag, state, pinned bytes is left out until it is cheap to count), and `from changes(orders, since: subscription 'etl')`, which reads from the cursor to the statement's version. Reading doesn't advance the cursor; `advance subscription etl to version 130` does, for scripts that consume in Wvlet. `changes` checks that the table is one the subscription follows.
- **CLI (PR 3).** `wvlet changes <db> <table> --subscription s [--follow]` reads since the cursor, writes JSON lines, then advances the cursor to the version it read up to. `--follow` repeats after waiting for the next batch: it catches up the catalog (reading `log/<seq + 1>` by name, no listing) every poll interval, and reads only when a new version changes the table.
- **In-database cursors (PR 4).** Expiry reads the `wvlet.incremental.sources` of each live table of the branch (`IncrementalState.fromProperties`): each same-database source caps its table's floor at the model's recorded `base`, with the default `max_lag` (lag measured as above). No stale mark: a source past `max_lag` stops pinning, and the next build sees the expired version and rebuilds (`full (version <v> of <source> has expired)`), as today. A source in another database gets a subscription record named `model:<model table id>` in that database, advanced after the build commits.
- **Stored format.** `design/lstore-format.md` gets the `subscriptions/` path and the pin under Retention; a golden database `subscriptions-1` holds a live, an advanced, a stale, and a dropped subscription. Records aren't read by older builds' expiry, which then doesn't pin: no reader misreads them, so no protocol feature; the spec says so, as for retention itself.
- **New `StatusCode`s:** `SUBSCRIPTION_EXPIRED` (user error), `SUBSCRIPTION_NOT_FOUND`.

## PR split

1. Plan, Lean (`Subscriptions.lean`, fixture, conformance replay), records (`LogSubscriptions`), the expiry pin and stale marks, record GC, `StatusCode`s, the spec, and golden database `subscriptions-1`. Scala API only.
2. Syntax: `create` / `drop` / `advance subscription`, `show subscriptions`, `system.subscriptions`, `changes(t, since: subscription 's')`; docs (L-Store page, `for-ai-agents.md`, the skill).
3. CLI `--subscription` and `--follow`; docs.
4. Incremental models' recorded versions pin retention, and cross-database sources get subscription records; `design/incremental.md`.

## Alternatives and why not

- **A separate `stale` file** (the parent plan): two reads per access and no order against a racing advance; one record sequence does both.
- **Cursors in the retention record.** One file to read during expiry, but every advance would contend with expiry and with every other consumer on one put-if-absent sequence.
- **Dropping the pin at the mark and deleting through two-phase deletion.** Same guarantee, but a second deletion path for table files; keeping the pin for a grace period reuses expiry as is.
- **Advancing on read.** Simple, but a crash between the read and the write loses changes; the parent plan's at-least-once contract needs the advance after the consumer's write.

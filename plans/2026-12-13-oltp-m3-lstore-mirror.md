# OLTP M3: batch subscription into L-Store

## Goals

- Mirror OLTP tables into L-Store, so the engine and the distributed engine can run analytics over them. This is the "Batch subscription into L-Store" part of [plans/2026-12-12-oltp-engine.md](2026-12-12-oltp-engine.md).
- Each mirrored table in L-Store must be an exact copy of the OLTP table at some cut version V: never half of a transaction, and never a mix of two cuts.
- If the subscriber crashes or loses a commit result, it must be able to retry or resume without applying a change twice and without a full reload.
- Prove the mirror rule in Lean first and replay the model's traces against the code, as M1 did.

## Background

- The OLTP store is a key-value store. A table is a key prefix (`IndexedTable`): the row key is the prefix plus the primary key, and the value is the encoded row. The log holds `TxnRecord(version, writes)` with dense versions. A background flush truncates the log behind the sorted runs.
- In L-Store, mirrored tables are ordinary tables. Their catalog lives in `wvlet-engine` (`LogWarehouse`, `LogCatalog`), not in `wvlet-lstore`, which is only the log layer. So the subscriber needs both `wvlet-oltp` and `wvlet-engine`.
- L-Store already has most of what the subscriber needs:
  - A transaction block (`beginTransaction`/`endTransaction`) commits changes to several tables at one seq.
  - `replaceFiles`, with `KeyedDeletes` and the key-range statistics filter, is the copy-on-write keyed rewrite that `TableWriter.applyByKey` uses.
  - `reads` is a map of string to int in each transaction. Today only `catalog.json` has a meaning there, and staged transactions always write it empty. Transaction blocks always take a fresh ULID `tx_id`, which also names their data files.
  - Table properties are part of the catalog's relations, so full roots and truncated logs keep them.
  - Writer features constrain what may be committed without changing how anything is read (`design/lstore-format.md`, Protocol).
- M4 (#3111, the replicated log tier) is in flight. It touches `build.sbt` and `design/formal-verification.md`, but not `OltpStore` or `CommitLog`.

## Design

Lane: Standard. The user already approved the direction (survey note "Revised direction", 2026-12-12) and authorized auto-merge for the M1–M7 chain. This note only fills in the details.

### What a user does

- Open an OLTP store, and open or create an L-Store database.
- Start a subscriber. Its config gives:
  - an id for the OLTP source
  - the mirrored tables, each with a key prefix, an L-Store table name, its columns, and a row decoder
  - a cut interval
- The subscriber creates any missing mirrored tables, then applies a batch every interval: all transactions after the mirror's version, up to the latest committed version V, in one L-Store commit.
- Readers query the mirrored tables as usual. Each table's properties `wvlet.oltp.source` and `wvlet.oltp.version` say which OLTP version it reflects.
- Stop and restart the subscriber at any time. It resumes from `wvlet.oltp.version`, with no reload.

### Decisions

- **Module.** A new cross-built module, `wvlet-oltp-mirror` (JVM and Native, like `wvlet-oltp`). It depends on `wvlet-oltp` and `wvlet-engine`. `wvlet-oltp` keeps depending only on uni, so it can still move out later. The module's tests also depend on `wvlet-oltp`'s tests, so they read the same `oltp-traces.json` fixture. (2026-12-13: folded into `wvlet-oltp` as package `wvlet.lang.oltp.mirror`.)
- **One commit per cut.** A batch takes the log records from mirror version + 1 to V and groups the writes by table. Within each table, the last write per key wins, which gives the net upserts and deletes. Every table's keyed rewrite (`replaceFiles` on the files whose key range may hold a changed key, otherwise `append`) and the version properties are staged in one transaction block. So one L-Store seq holds whole OLTP transactions up to V for all tables.
- **One cursor for all tables.** Every batch sets `wvlet.oltp.version` = V on every mirrored table of the source. A table added to the config later is created and seeded from the OLTP snapshot at the cut, in the same commit as the cut. On the first start, every table is created and seeded that way. So there is never a commit that creates tables without a cut.
- **The commit rule on `reads` (new writer feature `oltp_mirror`).** This is the plan's "V in `reads` makes retries idempotent":
  - A transaction that records `"oltp:<id>": V` is rejected when a table it changes already has `wvlet.oltp.source` = `<id>` and `wvlet.oltp.version` ≥ V. A retry of a batch that landed, or a stale second subscriber, is therefore rejected, even below the L-Store horizon.
  - A transaction that changes a mirrored table without recording its source's `oltp:<id>` is rejected. This blocks writes from every entry point: SQL writes, restore, rename, schema changes, and the CLI. A data compaction (`AddFiles` plus `RewriteFiles`, which keeps the rows) and a drop are still allowed.
  - The rule checks only the tables a transaction touches, so it reads no listing. Every attempt uses a fresh `tx_id`, so data file paths never collide.
  - The first commit with an `oltp:` key adds the feature. Builds without the feature can then no longer commit to the database, but they can still read it.
- **Retry and resume.** After an unknown commit result or a `COMMIT_CONFLICT` (for example, with a compaction), the subscriber re-reads `wvlet.oltp.version`. If it is at least V, the batch landed. Otherwise the subscriber builds the batch again on the new L-Store version. Resuming reads the same property, which full roots and truncated logs keep. The Lean model shows that a batch built from a stale cursor is still exact, as long as the rule lets it land.
- **Log pin.** `OltpStore` gets a public change feed (`changes(from, to)`) and named pins, which are persisted under the store's folder through uni and honored from open. The log keeps every record after the lowest pin. The subscriber moves its pin to V after each commit. `dropPin` removes a subscription, so the log can't grow without bound. An in-memory store keeps its pins in memory.
- **Re-seed.** If the log no longer holds the records after the mirror's version (for example, a pin was dropped), the subscriber reads the snapshot at the current version and replaces every mirrored table in one commit, under the same rule. The mirror is still exact, just at a higher cost. Once M4's log archive lands, the archive can serve as the catch-up source instead. That is a follow-up.
- **L-Store format.** No codec changes. The spec gains the `oltp_mirror` writer feature, the `oltp:<id>` key of `reads`, the two table properties, and the commit rule. A golden database `oltp-mirror-1` holds such commits, so later builds keep reading them.
- **Lean model** (`WvletFormal/Oltp/Mirror.lean`, built on `Replica.lean`'s `stateAt`):
  - A keyed rewrite of a batch's net changes into a row set with unique keys equals applying the batch's write sets in order, and keeps keys unique.
  - A batch built from any cursor at or below the mirror's version still gives the state at its cut.
  - Under any sequence of batches and re-seeds, including stale, duplicate, and retried attempts, the mirror equals `stateAt log V` at its recorded V, which is what a replica reads at V. A retried attempt is a no-op, and the cursor only grows.
  - The `oltp-traces` fixture gains a `mirror` section, and a conformance test replays it against `OltpStore`, the subscriber, and an in-memory `LogWarehouse`.
- **Benchmarks.** A JVM bench in the new module drives YCSB-style writes and records subscriber lag (versions and ms behind) and L-Store commits per cut. It runs only on the DGX Sparks under `flock ~/wvlet-bench.lock`. The numbers go in the PR, with no targets.

## Alternatives and Why Not?

- **Put the subscriber in `wvlet-oltp`**: the module would then depend on `wvlet-engine` and wvlet-lang, which breaks its uni-only rule.
- **Deduplicate by a `tx_id` derived from the from version**: no protocol change, but L-Store forgets `tx_id`s below the horizon, and a retry that reuses a `tx_id` writes to the same data file paths as the attempt it repeats.
- **Merge-on-read deletes**: this needs a new L-Store format feature. Copy-on-write is enough for now, and batching spreads its cost.
- **One L-Store commit per OLTP transaction**: L-Store pays about 159 ms per commit on S3, so this can't keep up with OLTP rates.

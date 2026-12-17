# L-Store changesets, phase 5: schema changes, restores, Debezium, and sinks

Phase 5 of [2026-12-14-lstore-changesets.md](2026-12-14-lstore-changesets.md) (phases 1–3: [phase 1](2026-12-14-lstore-changesets-phase1.md), [phase 2](2026-12-15-lstore-changesets-phase2.md), [phase 3](2026-12-16-lstore-changesets-phase3.md)). The parent plan holds the design ("Row changes of a table", "Delivery"); this note records what phase 5 settles.

## Goals

- `changes(t, from: a)` follows a table across `alter table` (add, drop, rename, widen a column) and `restore table` inside the range, instead of failing with `NOT_IMPLEMENTED`.
- `wvlet changes --format debezium` writes Debezium-style envelopes (`before`, `after`, `op`, `source`, `ts_ms`); flat JSON lines stay the default.
- `wvlet changes --subscription s --follow --sink <uri>` delivers changes to a webhook or a Kafka topic, at least once, with Debezium envelopes by default for Kafka (decided 2026-12-14).

## Background

- A file keeps the columns of the schema version it was written at. `LogTable` and `MappedLogPart` read an older file by column id into the table's current columns: a column the file lacks reads as NULL, a widened one is cast (`olderColumns`). Delete files are read by column id too (`DeleteKeyCache`).
- `changes` reads every file of the range through the table at version `to` (`changeSides`), so its rows are already in `to`'s columns. Only the guards in `txFiles` (`SetSchema`, `RestoreTable`) and in the net form (`schemaVersion` differs) stop it.
- `alter table` without a rewrite commits only `SetSchema`. With a rewrite (a type change that isn't a widening, or `rewriteFiles`) it also commits `RetireAll` and `AddFiles` of the rewritten rows.
- `restore table t to version v` commits `RestoreTable`, then `RetireAll` and `AddFiles` of version `v`'s files when the live files differ. An older schema comes back as a new schema version with the old column ids. Restoring a dropped table (undrop) adds no file operation when its files at the drop equal `v`'s, since a dropped table keeps its files.

## Design

Lane: Standard. The launch prompt carries the approved parent plan and its decisions.

- **Schema changes: read in the schema at `to`, by column id.** Every row of the range, before or after a schema change, reads in the columns at `to`: a column added later is NULL in older rows, a dropped column is gone, a renamed one keeps its values under its new name, and a widened one is cast. A transaction that only changes the schema has no rows. A rewriting `alter` retires and re-adds every row, which cancels within its transaction except where values changed: a column whose type changed without widening is a new column (a new id), so the rewrite shows every row as an update of that column when a key is known.
  - The parent plan said "metadata-only column changes". Rewrites fall out of the same rule, since consolidation cancels unchanged rows; they cost a full read of the table's rows, as any rewrite does in `changes`.
  - The net form reads the same way, so its schema check goes too. Incremental models keep `full (the schema of t changed)`: their stored result has the old columns.
- **Restores: their file operations.** A restore of a live table is the `RetireAll` and `AddFiles` it commits, which already consolidate to the rows that changed. A restore that brings back a dropped table inherits the files it has at the restore, as a clone does, so its rows are inserts. A range that crosses a `drop table` still fails: a drop isn't a row change.
- **Order of updates.** Within a transaction, each `update_after` row follows its `update_before` row, so a consumer pairs them without knowing the key. The pairing (`ZSet.pairByKey`, `pairByKey_weight`) is unchanged; this only orders the rows it labels.
- **Lean first.** `ZSet.lean` gets a schema section: files carry a schema version, and a read maps each file's rows into the target schema by column id (`readFile`). Proofs: (1) reading by any per-file map keeps `Steps`, so the per-transaction changes of the read files compose to the read rows at `b` (`changes_compose_read`) and sum to the net form; (2) a transaction that changes only the schema contributes nothing (`schema_only_zero`); (3) a rewrite whose output reads as its input contributes nothing after the map (`rewrite_read_zero`); (4) a restore, as a retire-all and an add of the restored version's files, contributes exactly the restored rows minus the rows before it. The incremental fixture gains schema changeset cases (add, drop, rename, widen-like map, a restore), replayed by `IncrementalConformanceTest` against the engine's column map.
- **Debezium envelopes (CLI).** `--format debezium` writes one JSON object per change: `op` is `c` (insert), `d` (delete), or `u` (an `update_before` and its `update_after`); `before` and `after` hold the row's columns (null on the side that has none); `source` holds `db`, `table`, `version`, `tx_ordinal`, `tx_id`, `author`, and `ts_ms` (the commit time); top-level `ts_ms` is the commit time too, so replays are deterministic. Snapshots (`op: r`) aren't produced: a consumer reads `from t at version a` first. The conversion is a pure function in `wvlet-cli-core` (shared by JVM, JS, and Native).
- **Sinks (CLI).** `--sink <uri>` (`--to` already names the last version) sends each written line to a sink instead of stdout, with `--subscription` (and usually `--follow`), and the cursor advances only after the sink acknowledged the whole range, so delivery is at least once.
  - `--sink http://…` / `https://…`: a webhook. One POST per transaction with the lines as `application/x-ndjson`; the client retries connection failures and 5xx answers with backoff, and any other non-2xx answer fails the command, leaving the cursor. Shared code over uni's HTTP client, on the JVM and Native (Node.js can't wait for an answer on its event loop).
  - `--sink kafka://<bootstrap servers>/<topic>`: one Kafka record per line, keyed by the table name so that one partition keeps the table's changes in commit order; the producer is idempotent with `acks=all` and is flushed before the cursor moves. Debezium envelopes by default; `--format jsonl` picks flat rows.
  - Kafka needs a Java client, so it lives in a new JVM module `wvlet-kafka` that registers a `WvletChangeSinkProvider` through `ServiceLoader`; `wvlet-cli-core` defines the `WvletChangeSink` interface and finds providers through a compat trait (none on JS and Native, where `--sink kafka://` fails with a message naming the JVM CLI). The JVM CLI pack and the server include the module; compression codecs other than gzip are excluded to keep the pack small. Tests against a real broker are `Integration`-tagged; default CI tests the sink with a fake producer at the provider boundary.
- **Docs.** The L-Store page of `website/docs`, the CLI reference, `for-ai-agents.md`, and the skill (`references/cli.md`, `references/syntax.md`) in each PR that changes them; `design/engine.md` for the engine rules; `design/connectors.md` for the sink provider.

## PR split

1. Plan, Lean (schema section, fixture cases, conformance replay), `changes` across schema changes and restores (per-transaction and net), update ordering, tests, docs.
2. `--format debezium` in `wvlet changes`, tests, docs.
3. Sinks: `WvletChangeSink`, the webhook sink, `--sink`; docs.
4. `wvlet-kafka`: the Kafka sink provider, its pack wiring, `Integration` test with a real broker; docs.

## Alternatives and why not

- **Fail across rewrites, map only metadata-only changes** (the parent plan's wording). Safer to describe, but the rewrite's change is already right after consolidation; failing would make `alter table … rewrite` end every subscription that follows the table.
- **Per-schema segments** (the parent plan's open question 1). Each segment in its own columns would make one result carry several schemas, which a table function can't return; the schema at `to` is what `from t` reads at `to`.
- **Sinks in `wvlet server` first** (the parent plan). The consumer loop already exists in the CLI (`--subscription --follow`), so a sink there needs only a writer; the server can run the same loop as a job once job queues (#3312) run commands. A server-only sink would also leave CLI users without one.
- **A hand-written Kafka producer in shared code.** It would run on every platform, but the wire protocol, TLS, and SASL are large, and JS has no sockets in uni.
- **Install the Kafka client on first use, as JDBC drivers are.** Keeps the pack smaller, but the driver installer loads one jar per driver and kafka-clients needs slf4j too; revisit if the pack size matters.

# L-Store format spec and compatibility protocol

Phase 3 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md).

## Goals

- A written, normative spec of every byte L-Store puts on disk, so a database written by one release opens in every later release and another implementation could read it.
- Format changes become opt-in per database: a build that doesn't know a new feature refuses only the databases that use it, instead of failing on every database (today `LogCatalog.open`, `LogBatchCodec`, and `CatalogRoots` check exact versions, and #2865's five-field file entries already fail older builds at replay).
- Checked-in golden databases that every build replays on JVM, Node, and Native, so a codec change that breaks old databases fails CI.

## Background

- `catalog.json` is `{"id", "format": 1}` and is written once, put-if-absent. Pre-protocol builds read only those two keys and require `format == 1`; extra keys are ignored.
- `LogStorage` has put-if-absent, atomic `put` (replace), list, and delete, on local folders on all three platforms. There is no compare-and-swap on content.
- Batch times are the committer's wall clock, so two commits can share a time or go backwards across machines.
- Phase 2 (#2866) stores retention as numbered `retention/<n>.json` records written put-if-absent, adds the expired floor and `VERSION_EXPIRED`, and adds no operation tags.

## Design

Lane: Standard (on-disk format and `catalog.json`); the direction and merge authorization come from the launch prompt.

- `design/lstore-format.md` is the normative spec and the owning page of the codecs: folder layout and naming, path rules, `catalog.json`, batch encoding, every op and condition tag with its fields, CRC rules, root and partition-set Parquet schemas, statistics per type, types and widenings, commit times, isolation and conflicts. It goes in AGENTS.md's table and design/README.md with the gate "a codec change updates the spec and adds a golden database in the same PR".
- Protocol in `catalog.json`, Delta-style: `minReaderVersion`, `minWriterVersion` (both 1 today), `readerFeatures`, `writerFeatures`, and a `revision`.
  - A build opens a database when it supports `minReaderVersion` and knows every reader feature; it commits when it also supports `minWriterVersion` and knows every writer feature.
  - Reader version 1 is the format as of #2865 (checksums, root format 2, partition sets, statistics), so no feature exists yet and databases created now stay readable by #2865 builds.
  - The legacy `format` key stays 1 while no feature is listed and becomes 2 once any is, so pre-protocol builds refuse such databases instead of misreading them.
  - A feature that adds op or condition tags, or fields an older reader rejects, is a reader feature; unknown tags still fail replay.
- Adding a feature: by an explicit upgrade, or by the first commit whose ops need it; never by a read.
  - The compare-and-swap is a put-if-absent claim `catalog/<revision>.json` holding the new content, then an atomic `put` of `catalog.json`. Readers take the newest of the two, and a writer that finds a newer claim finishes its `put` before committing.
  - Each transaction committed under revision > 0 records the revision in its `reads` (`catalog.json` → revision). Validation rejects a transaction when the log holds a newer revision than the one its writer checked and that revision lists a writer feature the build doesn't know. This closes the window between a writer's check and its commit.
- Commit times: a committer writes `max(now, previous batch time + 1 ms)`, so times are strictly increasing per log and a time resolves to one version.
- The batch envelope keeps version 1; a build reads any envelope version it knows, and a new envelope version comes only with a new `minReaderVersion`. Roots keep their own version and an unknown one is skipped (roots are an access path).
- Golden databases under `spec/lstore/<release>/`, never edited after merge:
  - `format-1`: written by this build through `LogWarehouse`: tables, save, append, delete, alter, rename, drop, a branch, a snapshot, partition sets, and a root with a state hash, plus `expected.json` with each branch's state hash per version and table rows at chosen versions.
  - `legacy-0`: the same database with the pre-protocol `catalog.json`, which is what main wrote before this change.
  - `format-1-expired`: the same writes, then a database and a table retention policy and an expiry pass, so versions below the floor are expired and their files deleted.
  - A shared engine test copies each into `target/`, replays it, and compares hashes and rows on JVM, JS, and Native.
- `check` treats a missing file that no retained version reads as expired, not as an issue; without this, every expired database fails `check`, and the expired golden database would freeze that.

## Alternatives and Why Not?

- Keep features in the log as a protocol op: older builds would need to replay to learn they can't read, and branches would each carry their own protocol.
- A lock file around `catalog.json`: a crash leaves the lock behind and blocks every writer.
- A content CAS in `LogStorage`: needs a new primitive on three platforms and every wrapper, while the claim chain uses put-if-absent, which every backend (S3 included) already has.

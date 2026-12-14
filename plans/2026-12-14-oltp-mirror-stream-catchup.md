# OLTP mirror: stream catch-up steps

## Goals

- A lagging `MirrorSubscriber` folds each catch-up step's records into its net changes as it reads them, instead of first holding every record of the step (up to `maxCatchUpVersions`, 1M by default) in memory.
- Memory per step then follows the distinct keys the step changed, not the number of transactions. At 10M behind, the #3196 bench peaked at about 3 GB of heap.

## Background

- The log and the archive already read lazily. `ReplicatedCommitLog.readFrom(version, until)` decodes one archive segment at a time, and `SegmentCommitLog` decodes one log segment at a time.
- `OltpStore.changes(from, to)` turns that iterator into an `IndexedSeq` so it can check the range is whole (the first version is `from + 1` and the count is `to - from`). Then `MirrorSubscriber.netChanges` keeps only the last write of each key.
- The cut commits only after `netChanges` returns. So an error part-way through the stream still aborts the step before its L-Store commit, exactly like an error from `changes` does today.

## Design

Lane: Express. This is an internal change to how a step reads its changes; the protocol, the stored format, and the error results stay the same.

- Add `OltpStore.changeFeed(from, to)`: the same records as `changes` as a lazy iterator. It checks the range as it goes and fails with the same status codes: `VERSION_EXPIRED` when a version is missing or the log ends early, and `CORRUPTED_LOG_RECORD` from the archive at a hole. `changes` becomes `changeFeed(...).toIndexedSeq`.
- `MirrorSubscriber.applyBatch` folds `changeFeed` into its net changes. An expired feed part-way through still re-seeds, because the step hasn't committed yet.
- No Lean change: the `Mirror.feed` model reads a step's changes as one sequence, and streaming doesn't change which records a cut applies or which errors it sees.
- Sizing steps by bytes isn't needed once memory follows distinct keys. `maxCatchUpVersions` stays as the bound on one commit's size.
- Tests: a feed that expires or has a gap part-way through fails like `changes` and leaves the mirror unchanged. Catch-up from the archive still matches the store. `MirrorCatchUpBench` on spark1 at 1M and 10M behind, before and after, for the catch-up time and peak heap.

## Alternatives and Why Not?

- **Size steps by bytes**: it bounds the records a step holds, but streaming removes that cost entirely, and steps sized by bytes would make a commit's version range depend on record sizes.
- **Apply each record to L-Store as it streams**: that is either a commit per record or a staged transaction as large as the step. Folding into net changes first is what keeps a cut's commit small.

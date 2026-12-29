# OLTP store: failures of the disk, the flush, and the close

## Goals

- An acknowledged commit survives a power loss, also when an earlier sync failed and the process restarted.
- A commit returns, with its version or an error, also while flushes keep failing and when the store fails. A disk call that hangs isn't covered.
- No other process can open a store's folder while this one still writes there.

## Background

- The three cases come from comparing the code with the Quint spec of failover. Each needs a failing test first; a case that can't be reproduced gets no fix.
- After a failed `fdatasync`, Linux may mark the lost pages as clean. They still read back, but a second sync doesn't write them. The open since #4098 only syncs, so it can build on records that the disk never got.
- The `oltp` connector cuts such a group when it reopens the store in the same process. The job store doesn't, and a process that dies first can't.
- Commits pause while more than two memtables wait for their flush, so that they don't fill the heap. A flush that fails is tried again each second, without an end.
- `OltpStore.close` waits a minute for the flush, the compaction, and the upload. Its callers then release `LOCK`, whether these ended or not.

## Design

Lane: Express. The diagnosis is clear, the user approved the three cases with auto-merge, and no stored format, setting, or option changes.

- **Failed sync, then a restart:** opening the local log writes its last segment again, with the same bytes and its zero-filled region, before it syncs. Only the last segment can hold an unsynced group. This covers the job store, the connector, and the log nodes in one place, and needs no repair when a store closes.
- **Flushes that keep failing:** once commits waited 10 seconds for them, they fail with an error that names the cause. The store doesn't stop: it goes on trying, and takes commits again after a flush succeeds. These commits never got a version, so refusing them is safe. The job store tries changes of a job's state again until it closes, so a full disk loses none; only new requests fail.
- **Logging that throws:** nothing thrown while the store fails ends the sequencer, which goes on and answers the commits it holds.
- **Lock:** a store that still writes after its close keeps the lock until it has stopped. A thread waits for that and releases it. The job store also waits for its mirror timer. Until then, opening the folder fails as already open, in this process too. The end of the process releases the lock as well.

## Alternatives and Why Not?

- Repair in `JobStore.close`, as the connector does: misses a process that dies before its close.
- Refuse to open after a failed sync: a restarted process doesn't know about it, and recording it would need a new file on a disk that fails.
- Stop the store when flushes fail: a full disk would then need a restart even after space is freed.
- Wait in close until the flush, the compaction, and the upload end: a slow one would keep the server from ending.

## Models

- No change to Lean or Quint. `Pipeline.lean` and `OltpFailover.qnt` already say that what a new writer reads is durable (`SyncsRecovered`). The fix makes that true after a failed sync too. Refused commits never enter the pipeline, and the lock is outside both models.

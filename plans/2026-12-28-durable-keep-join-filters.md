# Keep the join filters of a query resumed after a server restart

## Goals

- A resumed query exchanges about as much as an undisturbed one. TPC-H q18 at SF1000 exchanged 70.5 GB after a restart, against 28.7 GB.

## Background

- A build task reports its join keys to the coordinator, which keeps them only in memory. After a restart, a filter that wasn't decided yet has no keys of the tasks that had committed, so the probe runs unfiltered.

## Design

- **Express lane**: a recovery fix with a clear diagnosis, pre-approved in the goal's seventh run.
- A build task stores its keys as an object of its attempt, before it commits. A committed task therefore always has them.
- They aren't part of the spool index, which every consumer reads: a Bloom filter can take many megabytes.
- A resumed coordinator reads them before the run starts, only for builds whose filter wasn't decided, and merges the Bloom filters one by one, so that it never holds one per task.
- Missing keys only cost the filter, never rows.
- The object lives as long as its query, and another build never resumes a query, so no stored format changes.

## Alternatives and Why Not?

- Compute the keys again from the build's output: a read of the whole build on the coordinator.

# Row group sizes, several threads, and S3 in `engine-bench formats`

## Goals

- Measure how the row group size changes full and selective reads of a Parquet file, on one and on several threads, and on an S3 server.
- Read the same files with several threads, splitting each format as far as it can be split.

## Background

- `engine-bench formats` ([plan](2026-12-24-parquet-mpc1-bench.md)) reads on one thread from the local disk, and knows one small row group size.
- uni's readers decode on the calling thread. A caller reads row groups, or columns of a row group, in parallel; an MPC1 file splits by column only.

## Design

Lane: Standard, pre-approved: options of a developer tool.

- **Formats:** any Parquet format takes a `-<n>mb` suffix, so one run compares several sizes. It replaces `--row-group-mb` and `parquet-snappy-small`.
- **Threads:** `--threads 1,8` repeats every read per count. Opening the files is one round of tasks, reading them another. CPU time and allocated bytes are summed over the workers.
- **Tasks:** a row group for Parquet and a column for MPC1. One more operation reads Parquet by column too.
- **S3:** `--s3-path` and `--s3-endpoint` put the files on an S3 server. Latency and bandwidth limits belong to a proxy in front of it, not to the command.
- **`--ops`** selects operations, since a run over many sizes and thread counts is long. Without the write from rows, Parquet files are made from columns only, so that files of 6 million rows fit in memory.

## Alternatives and Why Not?

- **Simulated latency inside the command.** It would skip the HTTP client, whose cost per request is part of the question.
- **The engine's scans.** They answer how queries behave, which `engine-bench tpch --row-group-rows` measures already.

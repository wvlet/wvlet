# OLTP store: failures while a store opens

## Goals

- A power loss after a restart never brings back an older list of runs whose files, or whose records in the log, are gone.
- A job store that fails to open leaves no threads behind, and keeps its folder locked until they ended.
- A disk that fails once doesn't hide the job history: the server refuses to start, and says which folder and why.

## Background

- The three cases come from reading the code after #4120. Each needs a failing test first; a case that can't be reproduced gets no fix.
- A flush renames the new manifest and then syncs its folder. A process that dies in between leaves a manifest that only the OS has. The next open trusts it, deletes the runs it doesn't list, and may truncate the log by it.
- `JobStore` moves the store aside after any failure to open, since a server that can't read an old format should still start.
- `format.json` is overwritten in place at every open, without a sync. A full disk or a power loss can leave it empty, and the next start then takes a good store for an unreadable one.

## Design

Lane: Standard. The user approved the direction, the decision on case 3, and auto-merge into `develop` on 2026-12-28.

- **Runs:** opening syncs the folder of the runs before it reads the manifest, so that everything after builds on a durable one.
- **Failed open:** the job store closes what it opened, and releases the lock once the store stopped writing.
- **Move aside only what is unreadable:** the store's own checks say so with `CORRUPTED_LOG_RECORD` or `CORRUPTED_DATA_FILE`, or `format.json` names another version. The checks that threw parse errors until now use these codes too: a manifest that can't be read, a run that the manifest lists and that is missing, and a log file with a strange name.
- **Everything else refuses the start**, also errors nobody thought of: a wrong refusal costs a restart, and a wrong move hides the history.
- **`format.json`** is replaced atomically and durably, and only when its version changes.

## Alternatives and Why Not?

- Move aside unless the error is an `IOException`: an unexpected error would still hide the history.
- Try again before refusing: a service manager restarts the server anyway, and a disk error rarely ends within seconds.
- Write the manifest again at open, as the log's last segment is: the manifest's bytes were synced before its rename, so only its name can be missing.

## Models

- No change to Lean or Quint: neither has a step for the manifest or for opening the job store. `Pipeline.lean` already says that what a new writer reads is durable.

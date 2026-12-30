# Query history of the embedded engine

## Goals

- A user sees which queries their programs ran, when, how long they took, and why they failed, from any language, with a Wvlet query.
- It works without setup, and never makes a query fail or wait.

## Background

- The user decided on 2026-12-30: on by default, in the user's Wvlet folder, unless explicitly disabled. The new L-Store tables are approved.
- The server records its own jobs ([design/jobs.md](../design/jobs.md)); that history stays separate.
- An L-Store commit syncs to disk, which takes longer than a short query. Commits of several processes to one database are safe.

## Design

- Lane: Standard, pre-approved by the goal's auto-goal run and the decision above.
- **User flow**
  - A program runs queries as before. They are in the L-Store database `<Wvlet home>/history`, table `queries`.
  - To read them: `import database '~/.wvlet/history' as history`, then `from history.queries`.
  - To turn it off: `history = false` when opening an engine, or `WVLET_HISTORY=off` for a user or machine.
  - To delete it: delete the folder. The next query creates it again.
- **A row:** id, start time, duration, status, error code, error, row count, language, client, database, and text. One row per call, written when it ends.
- **Privacy**
  - The text is stored with its `?`, never with the values. `StatementSecrets` hides secrets in the text and the error, and parameter values are hidden in the error.
  - The folder is readable only by the user.
- **Cost:** a query only adds its row to a queue in memory. A background thread appends the queue in batches, and closing the engine writes the rest. Node.js has no threads, so it writes in batches between queries and at close.
- **Failure:** a missing or read-only home, a full disk, or a busy database drops rows and logs once at debug level.
- **Bounds:** long texts are cut, rows are kept 90 days, and the oldest go first above a size limit. Maintenance runs in the background, at most once a day over all processes.
- **Tests** point `WVLET_HOME` elsewhere or turn the history off, in the build settings, so no suite writes to the developer's history.

## Alternatives and Why Not?

- Write with `append to` statements: compiles a statement per batch, and starts a second engine in every program.
- Text or JSON files, loaded later: safe to append, but two formats to keep, and not a table until something loads it.
- A commit per query before it returns: nothing is lost in a crash, but every short query waits for the disk.
- The history in the open database: mixes a program's data with its log, and queries without a database would be lost.

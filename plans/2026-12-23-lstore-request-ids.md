# Request ids: a restarted task commits once

## Goals

- A caller gives a transaction a request id. At most one transaction with that id commits, whichever process runs it, even when the work only appends rows.
- An attempt that starts after the request committed learns the committed version before it does any work.
- A transaction can carry metadata, such as its task's name, run, and attempt, that readers can query.
- Transactions without either behave as today, with no extra request per commit.

## Background

- Every changeset gets a random `tx_id`. The commit rule already rejects a `tx_id` that is in the log, against earlier versions and against earlier transactions of the same batch, but a restarted task opens a new changeset with a new id. So two attempts that only append both commit.
- `tx_id` has two jobs today: it is the identity the commit rule checks, and it names the changeset's files (`staging/<tx_id>`, `<tx_id>-<k>.parquet`). Only the second job needs a value per attempt.
- Two places tie a file's name to an id. Garbage collection matches file names with `staging/`, to protect the files of open changesets. The commit rule wants the names of new workspace objects to start with the transaction's `tx_id`.
- The check counts only commits at or above the log's horizon, which only expiry moves. Commits below it may be deleted, so no node can answer for them.
- Other systems also take the id from the client, since only the client knows that two attempts are the same work. Iceberg's REST catalog asks for a UUIDv7 and Snowflake's SQL API for a UUID; Stripe and DynamoDB take any string but fail when it is reused with other content.

## Design

Lane: Standard. It adds an API whose guarantee callers will rely on, and an operation to the log format.

**Use**

- The caller makes a request id and saves it before the first attempt, for example with the state of its run. A restarted attempt reads the same id back. An id made anew by each attempt protects nothing.
- The task opens a transaction with the id. If the request has committed, it gets that version and stops.
- Otherwise it stages its writes and commits. If another attempt committed first, the commit adds nothing and returns the other attempt's version. Either way the caller holds the one version that has the work.
- If the result is unknown (storage failed during the commit), the error says to run again with the same request id.
- There is nothing to clean up: garbage collection removes the losing attempt's files, as it does for any abandoned transaction.

**Request ids**

- **The request id becomes the committed `tx_id`; each attempt keeps its own random id for file names** (staging, data files, partition sets, folders of new tables). The existing commit rule then does the work, and older builds that commit to the same log enforce it too.
- **Only generated ids are accepted: a ULID or a UUIDv7.** A name would be reused by accident, and the second write would then disappear without an error. We can't detect that by comparing content, because honest attempts write different file names and row orders.
- A UUIDv7 is stored as the ULID with the same 128 bits, the form every other `tx_id` has. Both start with their creation time, so lookups by id range work as they do now.
- The staged file stores the request id, so an attempt that another process resumes keeps it.
- **The first commit wins; a restart doesn't cancel the older attempt.** Both attempts do the same work, so either result is right. Cancelling would cost a write at each start and would need an order between attempts.
- The same id with different content returns the earlier commit.
- **Period:** a request is remembered while its commit is at or above the horizon, which is at least the retention period (7 days by default; shorter if a caller expires sooner). After that it can commit again. Every lookup uses this same bound. The docs always state the period with the guarantee.
- **Scope:** one log. A branch knows the requests its parent committed before the fork; after it, each branch has its own.
- A transaction that stages nothing commits nothing and returns no version.
- Putting workspace files in a transaction with a request id is refused for now. Supporting it changes object names and garbage collection.

**Metadata**

- A new operation, `TransactionMetadata`, holds string pairs. It changes no state, never affects whether a transaction commits, and is limited to one per transaction and 64 KiB.
- `system.changesets` shows it in a `metadata` column. Like `message` and `relations`, it is null once expiry has deleted the log entry.
- Older builds reject an operation they don't know, so it is a reader feature, `transaction_metadata`. The first commit that carries metadata adds it, and from then on older builds can't open the database. A database that never uses metadata stays readable by them.

**What the PR has**

- The Lean model of the request rule first, then its fixture and conformance test; the engine API; the metadata operation with a golden database; the format page and the docs of `system.changesets`.
- Tests: two processes racing on one log, two attempts in one batch, a restart after a crash at each step, a commit covered by a root and reopened, a resumed attempt, a request below the horizon that a snapshot still pins, and no added reads for commits without a request id.

**Later**

- Syntax such as `transaction with request_id: '…' { … }`.
- Flow and batch runs that save a request id for each stage and item, and fill in the metadata, by themselves.

## Alternatives and Why Not?

- **Names as keys** (`load-2026-12-23`): easy to read, but reuse loses data without an error. Names go in the metadata.
- **UUIDv5 made from a name:** the same risk as a name. It can be allowed later for schedulers that can't store an id.
- **Record the id beside a random `tx_id`:** older builds would ignore it and commit twice, and roots would need a new relation.
- **Use the request id as the changeset's only id:** two live attempts would overwrite each other's staged changes and data files.
- **Metadata as lines of the commit message:** no format change, but readers would have to parse text, and a user's message could be mistaken for it.
- **Remember requests longer than the horizon:** needs a stored relation with its own expiry. It can be added later if the period proves short.

# L-Store: find forgotten branches that hold storage

Follow-up of #2869 ("Known limitations / follow-ups"), within phase 2 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md).

## Goals

- Branches are usually created and forgotten. A forgotten branch keeps the data files it wrote, and the files its latest version reads, until someone runs `drop branch`. Make that cost visible so forgotten branches are easy to find and drop.
- Decide whether L-Store should also drop idle branches by itself.

## Background

- Expiry (#2866) already advances every branch's floor with the database policy, so an idle branch keeps only what its retained versions read (by default its latest version). Its old versions expire like main's.
- Files a branch shares with main from its fork point cost nothing extra: main reads them too. What a branch alone holds is the files written on the branch, plus files main has since retired or expired that the branch still reads.
- `drop branch` frees those files at the next expiry; garbage collection (#2869) removes the branch's log and roots one grace period (3 days) later. Nothing brings a dropped branch back.
- `show branches` / `system.branches` list `name, parent, fork_version, version, current` today. Nothing shows a branch's size or when it was last written, so finding the forgotten one means guessing.
- A branch's id is a ULID, so its creation time is known without a format change. Each commit records `time_millis` (`system.commits`).
- PR B (`restore table`, `dropped_days`) is in flight in another session and edits `RetentionPolicy` and `set_retention`.

## Design

Lane: Standard (a user-visible change to a system table; the alternative deletes user data automatically).

Recommended direction: report, don't drop automatically.

User flow:

- A user sees the database growing, or runs `show branches` from habit.
- `show branches` (and `from system.branches`) now also shows, per branch, when it was last written and the files and bytes only it holds: what `drop branch` would free at the next expiry.
- To find forgotten ones: `from system.branches where last_commit_millis < <cutoff> order by own_bytes desc`.
- They `drop branch exp`. The next `call expire()` (or the next write's automatic expiry) deletes the files main retired that the branch still read, counted per table, and the files written on the branch as garbage, counted as `orphan_files`/`orphan_bytes`. Files written on the branch in the last 3 days wait out the garbage grace period.
- Limits shown in the docs: a branch with children can't be dropped until they are, and files that only two forgotten siblings share count in neither's `own_bytes`, so dropping both frees more than the sum.

Decisions:

- **New columns** on `system.branches` / `show branches`, appended so existing positional reads keep working:
  - `last_commit_millis`: time of the branch's latest own commit, or of its creation when it has none (main: its latest commit). Millis, like `system.commits.time_millis`.
  - `own_files`, `own_bytes`: files that this branch's retained versions and its own snapshots read and no other branch's retained versions or snapshots read. Snapshots made on the branch count toward it (they go with it); those inherited from before the fork don't. For main, what main alone holds.
- **Counted with expiry's own rules**: each branch's floor as the current policy would advance it now (without writing a retention record), then the same per-branch kept set expiry uses, so `own_bytes` is what dropping the branch frees through expiry plus garbage collection. No Lean model change: it reads the model's kept sets and deletes nothing.
- **Cost**: listing branches replays each branch's kept set and lists the data folders for file sizes, about the work of one expiry pass without deletes. Acceptable for an interactive listing; the columns are computed only when `system.branches` is read.
- **No change to the retention policy or `set_retention`**, so no conflict with PR B.
- Docs: `design/engine.md` (the `system.branches` contract and its outdated "log stays until garbage collection exists"), the L-Store page (branches section and the "drop a branch you no longer need" note), `for-ai-agents.md`, and the bundled skill.
- Tests cover a branch with its own writes, one with none (own bytes 0), a branch still reading files main retired, nested and sibling branches, a snapshot made on a branch, and that drop + expiry frees `own_bytes` (retired files at once, branch-written files as orphans after the grace period).

## Alternatives and Why Not?

- **Branch TTL / idle expiry** (`create branch exp with ttl '30d'`, or a `branch_idle_days` retention field that drops branches idle that long): fixes forgetting without anyone looking, but deletes user data with no undo, needs an "idle" definition (reads don't write anything to storage, so a branch only read from looks idle), and would edit `RetentionPolicy` while PR B does. Better as an opt-in follow-up once the report shows how branches are used, and after PR B lands.
- **Warn in `call expire()`'s result about idle branches**: needs a threshold, which is the TTL question again; the system table answers it with a filter.
- **Copy-on-fork accounting (bytes the branch has written since forking)**: easier to count, but misses the files main has retired that the branch still pins, which is the surprising part.

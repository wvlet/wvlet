# Preview the effect of an edit before a build

## Goals

- Before `wvlet build`, one command shows which models an edit changes, which are downstream, how their columns differ from the last build, and which models and tests the edit breaks. On request, it compares rows too.

## Background

- `wvlet build --dry-run` prints the SQL of every model, and stops at the first missing column.
- An `incremental` model records a fingerprint of its definition in its table. `table`, `view`, and `snapshot` models record nothing, so only their built columns and rows can be compared.
- Recording a definition for them is new stored state, which needs a decision by the user. It is not part of this change.

## Design

- Lane: Standard, pre-approved by the goal's authorization. No new stored state.
- `wvlet build --dry-run` prints the effect instead of the SQL, and `--sql` adds the SQL. People already use a dry run to ask what a build will do, so there is no new command.
- Each selected model has one line that says what is known: not built yet, definition changed, definition unchanged, columns changed, or same columns. "Unchanged" is said only of a recorded fingerprint. "Same columns" comes with a note that the query may still differ.
- Column changes come from the engine: it plans the edited query, with the selected upstream models inlined, and the result is compared with the built table. No row is read.
- All models and tests that read a missing column are listed, not only the first, including downstream models outside the selection. The command then fails, as the build would.
- `--rows` (second PR) runs the same query and compares it with the built table by the declared `primary key`, or as whole rows without one. It says what it reads.

## Alternatives and Why Not?

- A separate `wvlet diff` command: it would take all options of `build` again.
- Building into a staged transaction and discarding it: exact, but it writes data files, and works on L-Store only.
- Comparing with the last Git commit: a commit isn't a build.

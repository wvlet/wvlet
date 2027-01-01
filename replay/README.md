# Bug replay

Patches that put known wrong-result bugs and small semantic mutants back on main, one at a time, to measure which tests notice. Manual use; CI doesn't run this. The first results are in [`plans/2026-11-29-bug-replay-baseline.md`](../plans/2026-11-29-bug-replay-baseline.md).

- `bugs/<PR>-<topic>.patch` undoes the fix of one wrong-result PR. `catalog.json` lists, as regular expressions over `class: test`, the tests that came with the fix: they are reported apart (`own`) and don't count as a detection. A bug whose own tests pass isn't back, so its patch is wrong. An optional `generated` note says whether the generated queries find the bug, and why not when they can't.
- `mutants/<class>-<n>-<topic>.patch` breaks one condition: a key field, a NULL guard, a join side, a residual, or a pruning bound. The `sqlgen`, `parser`, `typer`, `rewrite`, and `inline` classes break the compiler instead: parentheses and precedence, set operation operands, SELECT block folding, window frames and keys, quoting, numeric promotion, NULL rewrites, and positional arguments. A mutant that can only change the SQL text, never the rows, is equivalent and doesn't count as a survivor; `sqlgen-06` is one: UNION DISTINCT is associative, and no parsed query puts a flow `concat` directly under a SQL UNION.
- `own-specs/<bug>.patch` removes the spec files that came with a fix. Suites that read a whole spec folder fail on them too, so a bug's detecting classes run again without them, with a control run that drops tests failing for the missing specs.
- `open/<Test>.patch` adds a failing test for a bug that main still has. Delete it when the bug is fixed and its test moves into the suite.

```bash
replay/run.py --list
replay/run.py bugs/2408-nanos-row-groups    # one patch, every gate it can affect
replay/run.py mutants --first               # every mutant, stopping at the first gate that detects it
replay/run.py --generated bugs              # only the generated queries, judged by their report
replay/run.py --logic-tests sqlite,duckdb   # only the sqllogictest samples of PRs; --full: the whole corpora
replay/run.py open                          # bugs still on main
replay/run.py --clean                       # remove the scratch worktree
```

- The runner checks out `--base` (HEAD by default) into `target/replay/worktree`, applies the patch there, builds main and test code, and runs `langJVM`, `engineJVM`, and `runnerJVM` with `testOnly *`. A patch of `wvlet-engine` skips `lang`, which doesn't depend on it. Results go to `target/replay/results/`, sbt output to `target/replay/logs/`. JS and Native are not run.
- Verdicts: `detected`, `own tests only`, `not detected`, `doesn't apply`, `doesn't build`, `timed out`, `incomplete` (a test class gave no report, or none when its failures were rerun), `own specs don't apply` (the patch in `own-specs/` is stale), and for `open/` `reproduces` or `no longer reproduces`. Only `detected` is a kill. A test that fails without the patch is ignored, and a class with three or fewer failures counts only the tests that fail again alone. Tests that error (`x` in the sbt output) write no XML report and end their run; they are read from the log, the other classes run again, and the tests of the same class that didn't get to run are run one by one; one that still gives no result makes the verdict `incomplete`.
- `--generated` and `--logic-tests` judge by the suite's own report, and the unpatched commit must have no findings. For the corpora (`target/logic-tests/<corpus>-verdict.tsv`, written by `SltVerdict`), a patch is `found` only by rows or types that differ, or a query accepted that must fail, when the difference is new or seen more often than listed. A listed difference that changes is new. `undecided` is a finding that can come without a wrong result: a listed difference that is gone (its query may be rejected or skipped now), one for which DuckDB didn't answer, one where only the file differs, more accepted differences than the ceiling, or a run that compared no query at all. `not found (fewer queries compared)` is only a lowered floor or more rejected queries, and time-outs and lost shares prove nothing. A whole run of SQLite's files takes hours on few cores (`--workers`, `--timeout`). With `--generated`, queries that time out are also `undecided`.
- One run at a time: a second one stops, since both would patch the same worktree.
- Never apply a patch outside the scratch worktree.
- A patch that stops applying is rewritten against the new code, or removed with a reason in the pull request.

# Comparison with dbt

How Wvlet's builds, its migration guide, and its daily work are checked against dbt. Moving a dbt project to Wvlet is the work of an AI agent that follows [`references/dbt-migration.md`](../plugins/wvlet/skills/wvlet/references/dbt-migration.md) of the bundled skill. There is no converter: an agent covers more of a project, and a converter would need upkeep with each syntax change.

## The same rows as dbt

- `./sbt "cliCoreJVM/testOnly *DbtShopParityTest" "cli/testOnly *WvletDbtShopParityTest"` applies three days of inserts, updates, and deletes to the raw tables of [`spec/dbt/shop`](../spec/dbt/shop), builds the native models in `spec/dbt/shop/wvlet` with both builders, and compares every model with `dbt build` after each day.
- The test also requires the models it lists to refresh incrementally on the later days, and its data tests to warn about as many rows as dbt's in `expected/tests.csv`.
- A difference is a bug to fix or a finding to file. Never change `expected/` or add a workaround to a model for it.
- After changing the dbt project or the days, run [`spec/dbt/regen-shop-expected.sh`](../spec/dbt/regen-shop-expected.sh) (needs `uv`), which also checks that dbt's incremental build equals its full build.
- [Snapshots](snapshots.md#gates) have a comparison of their own.

## Trials of the migration guide

After a larger change of the guide, have a fresh agent migrate [`spec/dbt/jaffle_shop`](../spec/dbt/jaffle_shop) and `spec/dbt/shop/dbt` with it. This is not a gate and doesn't run in CI.

- Give the agent a folder with a copy of the dbt project, the skill, and the first day's raw tables. Leave out `expected/`, `spec/dbt/shop/wvlet`, and any notes. Ask for a list of the places where the guide was wrong or cost an attempt.
- Compare the rows yourself, for the shop after each of the three days, with the column names and their order. The agent's own report isn't the result.
- Check that each dbt test has a counterpart, and that it can fail.
- Fix the guide in general terms. Don't use names or values of the sample projects in its examples, or the next trial proves nothing.
- `jaffle_shop/expected` comes from [`spec/dbt/regen-expected.sh`](../spec/dbt/regen-expected.sh).

## Five modeling tasks

[`spec/dbt/five_tasks.py`](../spec/dbt/five_tasks.py) compares how five tasks go in Wvlet and dbt on the shop project: start, add a model, rename a column, find the rows behind a failed test, and backfill. It is a measurement to find where Wvlet loses, not a gate, and doesn't run in CI. It needs `uv`:

```bash
uv run --script spec/dbt/five_tasks.py --wvlet <pack>/bin/wvlet --dbt-v2 --rounds 5
```

- Each task is a list of edits and commands. The script counts them, times the commands, and fails when a command or the final rows aren't as expected. A second table shows what a user meets after an easy mistake.
- Write both sides as an experienced user of that tool would, and give dbt its shortest correct way. When Wvlet gets a better command, change its steps, not the task.
- Measure a package with the Java runtime of a release, made by [`add-jlink-runtime.sh`](../.github/scripts/add-jlink-runtime.sh): without its AOT cache, `wvlet` starts slower than users see.
- The tables hold a few rows, so the times are those of starting, planning, and testing, not of queries.
- The raw tables are where Wvlet looks without a profile (`target/lstore/raw`). Elsewhere it needs a profile, as dbt does.
- dbt v1 is pinned as in `regen-shop-expected.sh`. `--dbt-v2` adds dbt v2, which new installations get. Name the version with every result, since the two differ. The `dbt` package of v2 is not open source: the option downloads its pinned version from PyPI under the [dbt Product Licensing Agreement](https://www.getdbt.com/dbt-product-license-agreement) into the script's temporary folder, with its home and caches, and turns its usage statistics off.
- Both versions make the same edits and commands, so a step must work in both. The slips also run v2 with `static_analysis: strict`, its setting that checks columns.
- The numbers are internal, not for public claims.

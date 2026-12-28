# Product principles

Use this page to settle what Wvlet should do. [`design/principles.md`](design/principles.md) settles how it should look and behave, and [`SECURITY.md`](SECURITY.md) what it must never allow. The linked page owns each rule and its exceptions.

## What Wvlet is

Wvlet is a flow-style query language with a columnar engine built in. The same query runs in-process or compiles to SQL for a warehouse. See the [README](README.md) for an introduction, [Why Wvlet?](website/docs/why-wvlet.md) for the problems it solves, and [`ARCHITECTURE.md`](ARCHITECTURE.md) for the pipelines.

## Who it is for

- **People who write queries and pipelines across engines.** They explore local files, keep tables in a warehouse, and want [one language for both](website/docs/engines/index.md), with models, tests, and flows next to the queries.
- **AI agents that write and edit queries, and the people who review them.** See [when an agent should choose Wvlet](website/docs/for-ai-agents.md#when-should-i-choose-wvlet).

## Principles

- **Flow order over SQL familiarity.** A query reads and types [from left to right and top to bottom](website/docs/development/design.md#core), so each step depends only on what comes before it. Wvlet is [a new language, not a SQL dialect](website/docs/development/design.md#minor-design-choices), so "SQL writes it this way" doesn't settle a syntax question. SQL input and generated SQL do follow SQL.
- **A better syntax over compatibility, for now.** Wvlet's own syntax may change outright, without a deprecation period or the old form beside it, so existing queries may need an edit. Update the specs, docs, and bundled skill in the same PR.
- **The same rows on every engine, or an error.** Once a flow form has a meaning, every target returns the same rows. A target that can't express it fails, even when an approximate translation would run. See [SQL semantics](design/sql-semantics.md#rules-in-order).
- **Correct rows over speed.** A faster plan never justifies a wrong result. DuckDB decides what a SQL query means only when the reference engines disagree; [the order of the rules](design/sql-semantics.md#rules-in-order) matters.
- **One portable function name over each engine's own.** Standard functions are named for Wvlet, not copied from an engine's catalog, although that makes porting functions slower. See [the naming decision](adr/2026-11-23-stdlib-function-naming.md).
- **The best common setup is the default.** Wvlet works well with no options, on the settings that suit most users, although someone with an unusual setup then has more to change. See [defaults](design/principles.md#defaults).
- **Local edits over compact syntax.** A step that can be added, removed, or commented out on its own line suits people and agents better than a shorter form that depends on [distant context](website/docs/development/design.md#use-less-contexts-parentheses-brackets-etc).
- **Reusable parts over one-off queries.** A query should work [as a building block](website/docs/development/design.md#core) for models, functions, and larger pipelines. Prefer a feature that composes with the existing operators to one that works only in a special place.
- **Agents are users.** A syntax or CLI change isn't finished until the agent guide and the bundled skill teach it. See [agent docs](design/agent-docs.md).
- **A failed build must not look like a finished one.** On the Wvlet engine, a failed build or data test publishes nothing. SQL engines write each model as it is built, so don't promise this for every target. See [when a build fails](website/docs/syntax/model-pipelines.md#when-a-build-fails).
- **Activity that isn't recorded can't be improved.** Query logs, usage logs, and telemetry are part of a feature, not a later addition: without them, nobody can analyze or optimize the system. Accept their storage and upkeep cost. Collect them in [L-Store](website/docs/engines/wvlet-engine-lstore.md), so that Wvlet queries its own history. See [activity logs](design/principles.md#activity-logs).
- **Safe pipelines over a fast start.** A pipeline spends its time in its queries, so a second of startup matters little. Put checks before a build, previews of an edit, and correct rows first, in the work and in comparisons with other tools.
- **Report what can't be converted.** A conversion of SQL to Wvlet fails with a message instead of guessing, and a migration ends with a list of what was left out, although that leaves manual work. See the [dbt migration guide](plugins/wvlet/skills/wvlet/references/dbt-migration.md).

## Non-goals

- **Replacing every SQL file.** Plain SQL is fine for a single short `SELECT`, or where a project or tool [already standardizes on SQL](website/docs/for-ai-agents.md#when-should-i-choose-wvlet).
- **Converting dbt projects automatically.** An AI agent rewrites a project with the [migration guide](plugins/wvlet/skills/wvlet/references/dbt-migration.md) of the bundled skill. A converter would cover less of a project, since macros and packages need judgment, and would need upkeep with each syntax change. Replacing dbt isn't what Wvlet is for: building tables is one part of [one language for the whole work](website/docs/why-wvlet.md#one-language-for-the-whole-work).
- **Importing modules from remote repositories.** Modules resolve from local folders. [The decision](adr/2026-11-25-no-remote-imports.md) says what to add first if the need becomes real.
- **An AI chat box in the server UI.** The UI shows state and takes actions, and agents appear in it as work to monitor. See [the recorded choice](plans/2026-11-28-server-ui-jobs-to-be-done.md#preferences-learned).
- **Sandboxing user-defined functions.** Wvlet restricts which scripts may start, but an allowed script runs with the user's permissions. Isolation comes from [an OS sandbox](website/docs/syntax/udf-security.md#run-scripts-in-a-sandbox).

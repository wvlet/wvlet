# AGENTS.md

**Wvlet** is a cross-SQL, flow-style query language for functional data modeling and interactive data exploration. It compiles `.wv` query files into SQL for DuckDB, Trino, Snowflake, and Hive, or runs them on its in-process columnar engine. Stack: Scala 3 (JVM, Scala.js, Scala Native) built with sbt; pnpm workspaces for the UI, docs site, and editor plugins.

[`ARCHITECTURE.md`](ARCHITECTURE.md) is the system map: module map and the compiler, engine, and runner pipelines. [`design/`](design/README.md) holds one page per area with its contracts and gates; [`adr/`](adr/README.md) records decisions. Read the owning design page before changing an area. If a documented contract or gate changes, revise its page in the same PR using [`design/AGENTS.md`](design/AGENTS.md).

[`PRODUCT.md`](PRODUCT.md), [`design/principles.md`](design/principles.md), and [`SECURITY.md`](SECURITY.md) hold the principles that settle product, design, and security decisions.

## Commands

- `./sbt` opens the sbt shell. `./sbt compile`, `./sbt test`.
- Format: `./sbt scalafmtAll`, and `./sbt scalafmtSbt` for `*.sbt` files (CI runs `scalafmtCheckAll` and `scalafmtSbtCheck`). `scalafmtOnly` needs an absolute path, one file per call.
- Compile one platform: `./sbt "projectJVM/Test/compile"`, `projectJS/...`, `projectNative/...`.
- Module tests: `./sbt "langJVM/test"`, `"runnerJVM/test"`, `"engineJVM/test"`, `"langJS/test"`. One class: `./sbt "langJVM/testOnly *DataTypeParserTest"` (keep the quotes so the shell does not glob `*`).
- Spec files: `./sbt "runnerJVM/testOnly *RunnerSpecBasic -- spec:basic:hello.wv"` (wildcards like `query*.wv` work). More runners are in [testing](design/testing.md).
- On another machine (`WVLET_TEST_HOST=<ssh host>`): `scripts/remote-test 'runnerJVM/testOnly *FlowTest'`, or `scripts/remote-test --full` for the format and CI's Scala 3 tests. With `WVLET_TEST_QUEUE` set, runs wait in the job queue. See [testing](design/testing.md#tests-on-another-machine).
- Benchmark A/B of pushed commits on whichever test machine is free: `scripts/remote-bench A=origin/develop B=HEAD -- '<command>'`.
- Debug logs: append `-- -l debug`; SQL generator trace: `-L *GenSQL=trace`.
- CLI: `./sbt cli/packInstall` installs `wvlet` (`WvletMain`) and its `wv` alias of `wvlet repl` (`WvletREPLMain`) to `~/local/bin`. Shared commands and options live in `wvlet-cli-core` (`WvletCliCommands`, `WvletCliOptions.scala`), so the npm, Native, and JVM `wvlet` accept the same command lines. `./sbt cli/pack` builds under `wvlet-cli/target/pack/bin/`. After adding a `@command` method to a CLI command class, run `./sbt cli/clean` once: the `Launcher.of/addModule` macro is not re-expanded incrementally, so the new subcommand fails with "Unknown command" until a clean build.
- Server: `./sbt server/reStart` (stop with `server/reStop`).
- JS: install pnpm with `corepack enable` (the pinned version is `packageManager` in `package.json`), run `pnpm install` once, then `pnpm run ui`, `pnpm run playground`, `pnpm run build-ui`, `pnpm run build-playground`. Docs site: `pnpm --filter website run start` (localhost:3000) and `run build`. Jest packages: `pnpm --filter @wvlet/prismjs-wvlet test`.

## Workflow

- **Before a new task, start from the latest develop:** `git switch -c <prefix>/<description>-$(date +"%Y%m%d_%H%M%S") origin/develop` (in a worktree, branch from `origin/develop`). For a docs-only change, start from `origin/main`. Prefixes: `feature/`, `fix/`, `doc/`, `internal/`.
- **Commit messages** start with `feature:`, `fix:`, `internal:` (not user-facing), or `doc:`, and say why, not what: `feature: Add XXX to improve user experience`, not `feature: Add XXX class`.
- **PRs:** `gh pr create --base develop`, or `--base main` for a docs-only change, saying why, what changed, and how it was tested, with linked issues (`Fixes #123`) and screenshots for UI changes. Fix format, compile, and test failures that CI reports. Read review comments with `gh api repos/wvlet/wvlet/pulls/<n>/comments` and check status with `gh pr checks <n>`. After merging, update the related issues. `Fixes #123` closes an issue only when the commit reaches main.
- **Docs-only changes go to `main`:** a PR that changes only `website/` and describes what `main` already does targets `main`, which deploys the site. Docs of a feature that is still on `develop` go to `develop`, with the feature.
- **develop and main:** a PR into `develop` runs only the format and JVM compile check, so run the tests of what you changed before merging (`scripts/remote-test --full` when a test host is set up). Full CI then tests `develop`, and `promote-main.yml` moves `main` to a commit that passed. When CI fails on `develop`, fixing it comes first: fix it within about 30 minutes, or revert the PR that caused it. Use a shared `topic/<name>` branch only for a series that would leave `develop` broken or half-finished between its PRs. See [develop and main](design/testing.md#develop-and-main).
- **Never merge a PR or enable auto-merge without the user's explicit approval.** Ask after CI passes and reviews are addressed.
- **Moving `main` to `develop` needs no approval, so don't ask.** `promote-main.yml` does it on a schedule. When work needs it sooner, run `gh workflow run promote-main.yml` and report the result. This covers only fast-forwards to a `develop` commit that passed full CI: never force-push `main`, and still ask before pushing a release tag.
- **Before committing:** compilation passes for src/main, src/test, and Scala.js, and the code is formatted.
- **Plans** go in `plans/YYYY-MM-DD-(topic).md`. **ADRs and comments:** none by default. Reasons, alternatives, and measurements go in the PR description, and contracts in `design/`. Add a one- or two-line comment only when an editor would otherwise make a specific mistake that a name, type, or test can't prevent. Write an ADR only for a decision that passes the test in [`adr/README.md`](adr/README.md), and don't edit it after merge.
- Temporary files go under `target/`, which git ignores.
- Do not commit credentials. Reference environment variables in `profile.yml` as `${VAR_NAME}`.

## Code style

- Scala 3 new syntax; check `SCALA_VERSION`. No Scala 2 support. Scalafmt with a 100-column limit.
- Omit `new` (`StringBuilder()`). Always brace interpolated expressions: `${...}`.
- Document public classes, methods, and objects with Scaladoc.
- Avoid returning `Try[A]`; it forces monadic-style callers.
- Configuration case classes have `withXXX(...)` for every field and `noXXX()` for optional ones, e.g. `withTimeout(t)` sets `Some(t)` and `noTimeout()` sets `None`.
- Errors: throw `WvletLangException` with a `StatusCode`; add a code to `StatusCode` when none fits.
- Library modules do file and object-store I/O through uni (`FileSystem`, `IOPath`, `ObjectStore`), not `java.nio.file` or `java.io` file streams, so they keep building on Scala.js and Native; add missing primitives to uni. See [platforms](design/platforms.md).
- Platform-specific code goes in `.jvm/`, `.js/`, or `.native/src/main/scala` behind an `XXXCompat` trait; Scala.js code must not use Java-only libraries. See [platforms](design/platforms.md).

## Tests

- Tests extend `wvlet.uni.test.UniTest` (`shouldBe`, `shouldContain`, `shouldBeTheSameInstanceAs`, `intercept[...]`, `shouldMatch`). Importing `wvlet.airspec.AirSpec` in wvlet-lang fails to compile; copy a neighboring test's imports.
- Test files end with `Test.scala` or `Spec.scala`. Name tests in plain English: `"should parse JSON with nested objects"`, not `"testParseJSON"`.
- Avoid mocks; they break when internals change.
- Log with `LogSupport` (`debug`, `info`, `warn`), which `UniTest` already mixes in, not `println`. Keep `println` only for output that is read from stdout: a child process that a test or script parses, or the report of a benchmark or simulator run from the command line (`main`).
- Cover new features and bug fixes. Add `.wv` cases under `spec/` when a behavior is easier to show as a query; SQL specs use `VALUES` instead of tables that do not exist.
- Use `shouldContain "(keyword)"` to check a string fragment.
- Requirements: JDK 24+ (JDK 25+ for server and Trino connector tests), Node.js 22+, sbt from `project/build.properties`.

## Docs

- New features update `website/docs`, following [`website/AGENTS.md`](website/AGENTS.md): write for users, and keep internals in `design/` and `adr/`.
- When syntax, operators, CLI commands, or options change, update the bundled skill in `plugins/wvlet/skills/wvlet/` in the same PR, and `website/docs/for-ai-agents.md` if the change makes it wrong or belongs in most queries. Details go on the reference pages, not there. See [agent docs](design/agent-docs.md).
- Write markdown docs as one line per paragraph; prefer bullets and links over restating.

## Where the details live

Read the matching page before changing these areas.

| Area | Read | Key rule |
| --- | --- | --- |
| Lean models | [`design/formal-verification.md`](design/formal-verification.md) | Changing `ItemStore`/`TaskQueue`/`BatchExecutor.recoverItems`, `TypeInference`, `TyperRules` operators, `ModelOrder`, `SQLBlock.accepts`, `RewriteExpr`, `TrinoRewritePivot`, name lookup, or the engine's pushdown, NOT IN, join-key filters, `FactorOr`, decorrelation, the server's job admission (`JobQueues`, `TaskPlacement`, the launches of pools in `MachineTasks`) and `JobStore` fencing, the ownership of flow runs (`FlowRunStore`), the distributed exchange or write protocol, the delta rules of incremental models, or the OLTP engine's commit checks, replica reads, index maintenance, or recovery epochs: update the Lean model first, regenerate its fixture, run its conformance test |
| Quint specs | [`design/formal-verification.md`](design/formal-verification.md#lean-or-quint) | Lean owns the rule of a step, Quint what happens sooner or later; changing how cluster workers register, lease, or report, how flow runs and builds start, retry, or publish, how pools launch tasks, or how the OLTP store commits and fails over: compare its spec in `formal/quint/` with the code again and run `formal/quint/check.sh` |
| Parsers | [`design/parser.md`](design/parser.md) | `parseOnly` stays strict; a syntax error uses the words of the query's author, and `spec/syntax-errors/` holds the messages; do no work for errors on the success path |
| Engine | [`design/engine.md`](design/engine.md) | Put every change behind an `Optimization` toggle (listed in `OptimizerOptionsTest`), except plan-identical refactors; regenerate golden plans after an intended plan change; raise coverage ratchets, never lower them |
| Full-text search | [`design/full-text-search.md`](design/full-text-search.md) | A change that gives any text other terms, positions, or lengths bumps `TextAnalyzer.Version`, since indexes store it; keep `SearchFts5Test` passing, and list a new difference from FTS5 there |
| Stdlib | [`design/stdlib.md`](design/stdlib.md) | After changing `wvlet-stdlib/module/standard/*.wv` or bumping an engine dependency, regenerate the DuckDB and Trino catalogs, the docs page, and `spec/snowflake-sql`; run `SnowflakeStdLibSpec` locally before changing an `in snowflake` variant |
| Testing | [`design/testing.md`](design/testing.md) | `TyperCoverageCheck` thresholds only go up |
| Monitoring | [`design/monitoring.md`](design/monitoring.md) | Never change the columns or indexes of a table in `scripts/monitor/schema.sql`: add a table; `status.json` of `scripts/remote/host.py` and the sampler change together |
| Platforms | [`design/platforms.md`](design/platforms.md) | Shared tests that need DuckDB skip themselves on Native; run `langNative/testOnly *DuckDB*` locally after changing native bindings |
| Connectors | [`design/connectors.md`](design/connectors.md) | Register new connectors through `ConnectorFactoryProvider`; main code never references a connector module's classes |
| User-defined functions | [`design/udf.md`](design/udf.md) | UDF calls stay opaque to the optimizer and run only on the Wvlet engine; a change to where they may run in federation updates `Cut.lean` first; `udf.enabled` stays off in the server |
| Engine choice | [`design/dispatch.md`](design/dispatch.md) | A form may move between engines only once `EligibilityAgreementTest` generates it and finds no difference on real engines; change the policy only with `DispatchSimulationTest` passing; raise `QueryTemplates.Version` when a query's hash changes |
| Federation | [`design/federation.md`](design/federation.md) | Changing `FederationSplit`'s labeling or cut: update the `WvletFormal/Federation` model first and run `FederationPushdownConformanceTest`; push a construct to a dialect only with its `FragmentSqlTest` cases; keep `FederationConformanceTest` passing, with a suite subclass per toggle off |
| L-Store format | [`design/lstore-format.md`](design/lstore-format.md) | Any change to an L-Store codec (the protocol, log batches, operations, roots, partition sets, statistics, branches, the state hash) updates the spec and adds a golden database under `spec/lstore/` in the same PR; never edit an existing one; a change older builds would misread needs a protocol feature |
| OLTP | [`design/oltp.md`](design/oltp.md) | Change the commit, log, replica, index, or mirror protocol in `formal/WvletFormal/Oltp` first, regenerate `oltp-traces.json`, then run the conformance tests and `OltpSimulationTest` |
| Incremental models | [`design/incremental.md`](design/incremental.md) | The `wvlet.incremental.*` table properties are a stored format; a new volatile function goes in `IncrementalSources.perCallFunctions` (or `volatileFunctions`, when it reads the time), one reading the build's time in `ContextWindow.isContext` |
| Releasing | [`design/releasing.md`](design/releasing.md) | A `vX.Y.Z` tag alone sets every artifact's version, the VS Code extension's too (no bump commit); bump `UNI_VERSION` and `SCALA_VERSION` together |
| Jobs | [`design/jobs.md`](design/jobs.md) | A change to the job store's keys, row encoding, or mirrored schemas bumps `JobStore.FormatVersion`; every job state change is fenced by attempt id; admission rules change in `formal/WvletFormal/JobQueue` first |
| Flow state | [`design/flow-state.md`](design/flow-state.md) | A rule every run store keeps goes in `FlowRunStoreSuite`; a change to the paths, operations, or root of `LogFlowRunStore` bumps its `FormatVersion` |
| Access control | [`design/access-control.md`](design/access-control.md) | A new plan node that reads or writes a table, file, or connection needs a case in `AccessCheck`; with no policy the check must stay a no-op, and an admin's SQL must match (`AccessCheckConformanceTest`) |
| SQL semantics | [`design/sql-semantics.md`](design/sql-semantics.md) | When engines disagree on a query's result, apply its rules in order: consensus, then DuckDB, fail closed; flow semantics and unsettled cases go to the maintainer |
| Bundled skill | [`design/agent-docs.md`](design/agent-docs.md) | Syntax and CLI changes update the skill, and `for-ai-agents.md` only for what most queries need; `SkillSnippetTest` and `SkillFreshnessTest` gate them |

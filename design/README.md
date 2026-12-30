# Design references

Area contracts and the gates that guard them. Start with [`ARCHITECTURE.md`](../ARCHITECTURE.md) for the module map and pipelines, and use this index to find the area you need. See [Writing design docs](AGENTS.md) when editing these pages. The language design principles are on the [Design Philosophy](https://wvlet.org/wvlet/docs/development/design/) page; these pages hold area contracts, and [ADRs](../adr/README.md) hold individual decisions.

| Reference | Owns |
| --- | --- |
| [Design principles](principles.md) | How syntax, errors, defaults, the CLI and REPL, activity logs, the UI, and docs should behave for their users |
| [Formal verification](formal-verification.md) | Lean models, conformance fixtures, which code change regenerates which fixture |
| [Scanners and parsers](parser.md) | Strict parsing, scans of text being typed, the wording and look of syntax errors |
| [Engine](engine.md) | Runtime IR, optimizer toggles, conformance against DuckDB, golden plans, coverage ratchets, benchmarks |
| [L-Store format](lstore-format.md) | The on-disk format of L-Store databases, the protocol and features, golden databases |
| [Engine optimizer](engine-optimizer.md) | Binding and expression identity, what a rewrite must preserve, estimates, shared CTE planning |
| [Engine memory and spilling](engine-memory.md) | What operators count, release, and spill; cancellation and failure of a query's tasks |
| [Full-text search](full-text-search.md) | How text becomes terms, the query syntax, the postings interface that scans and indexes share, BM25 |
| [SQL semantics](sql-semantics.md) | What a SQL query means when engines disagree: the order of rules, who decides, settled cases |
| [Stdlib](stdlib.md) | Standard functions, per-engine catalogs, freshness gates |
| [Testing](testing.md) | Spec-driven tests, typer coverage ratchet, DuckDB in CI, test-run pitfalls |
| [Monitoring](monitoring.md) | `scripts/monitor`: the tables of machine load, lock queues, test runs, and GitHub Actions, and who writes them |
| [Platforms](platforms.md) | JVM / Scala.js / Scala Native code split, native builds, libduckdb loading |
| [Embedding](embedding.md) | The in-process `WvletEmbed` API and the result contract of the language bindings |
| [User-defined functions](udf.md) | Host-registered functions: declaration, opacity in the optimizer, `UdfPolicy`, `UDF_ERROR` |
| [Access control](access-control.md) | Principals, grants, the compile-time access check, hiding, the scan assertion |
| [Server](server.md) | The HTTP server and its files, identity, query lifecycle, protocols, monitoring, cluster, projects, limits, and remote access |
| [Jobs](jobs.md) | The job model, fenced state changes, the durable job store and its `wvlet_server` mirror, retention |
| [Flow state](flow-state.md) | The contract of flow run stores, and the layout of the run store on object storage |
| [Connectors](connectors.md) | Connector modules, registration, test dependencies |
| [Distributed execution](distributed.md) | Plan fragments, exchange pages and the pull protocol, durability levels, task commit, leases, re-planning |
| [OLTP engine](oltp.md) | The log-as-database store: commit path, epochs, replicas, the L-Store mirror, the simulator |
| [Incremental models](incremental.md) | Build actions of `incremental` models, their refresh state in table properties, what can't be skipped |
| [Snapshots](snapshots.md) | `snapshot` models: the row history a build adds to, what fails closed, the comparison with dbt |
| [Query fusion](query-fusion.md) | `wvlet model extract`: the query normal form, the fusion rules and their refusals, the DuckDB row gate |
| [Comparison with dbt](dbt-comparison.md) | The shop project that must build dbt's rows over three days, trials of the migration guide, five modeling tasks timed in both tools |
| [Engine choice](dispatch.md) | Query templates, the choice from past runs, which engines return the same rows, moves between connectors |
| [Federation](federation.md) | Where a statement spanning connectors runs, the cut into remote parts, the remote-row limit, correctness rules |
| [Releasing](releasing.md) | Versioning, the tag-driven release, VS Code extension publishing, Scala and uni bumps |
| [Agent docs](agent-docs.md) | `for-ai-agents.md` and the bundled skill, with their snippet and freshness tests |

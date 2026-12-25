# Docs structure for an engine-first Wvlet

The docs sidebar was designed when Wvlet compiled to SQL for a database. Page prose now treats the Wvlet engine as the default, but the sidebar still frames it as one of four engines, and its user tasks (files, tables, databases) sit two levels deep under "Engines → Wvlet Engine".

## Sidebar (PR 1)

Sections follow the reader's tasks. Files stay where they are (doc ids are paths), so URLs don't change, except the engine chooser, which becomes the Connectors overview.

| Section | Pages |
| --- | --- |
| Get Started | Introduction, Install, Quick Start, Playground, Shell, For AI Agents |
| Language | Query Syntax (`/docs/syntax/`, one page, linked from the navbar), window, asof, unnest, graphs, intervals, stdlib, stdlib reference |
| Tables and Databases | Tables and Files, Save Tables in a Database, L-Store, Managing Tables, Table Keys, Sample Data, Tables Reference |
| Pipelines | Data Models, Model Pipelines (incremental), Flows, Tests |
| Connectors | Overview (`connectors/index`, was `engines/index`), DuckDB, Trino, Snowflake, Multiple Connectors, Federated Queries (+ reference), Catalog Import |
| Tools and Integrations | CLI (+ reference), UI, VS Code, Syntax Highlighting, Slack, Remote Server, Language Bindings (+ Embedding) |
| Internals | Wvlet Engine, Compiler, Design Philosophy, Grammar, SQL Grammar, Performance, GPU Executor; Contributing: Build, Benchmarking, Release |

- Redirect `/docs/engines` → `/docs/connectors`.
- `development/benchmark.md` stays a separate contributor page (design pages link to it, and user pages leave out test harness detail); it is retitled for the Wvlet engine and links to Performance.

## Content (PR 2)

- `syntax/index.md`: rewrite DuckDB-first passages (reading files "in DuckDB backend").
- `syntax/stdlib.md`: lead with functions running on the Wvlet engine; dialect selection second.
- `engines/wvlet-engine.md`: now under Internals; move its "Usage" how-tos to Tables and Files, keep how it runs, memory, functions.
- Tables pages: decide one entry page among Tables and Files, Save Tables in a Database, and Managing Tables; trim overlap.
- `development/grammar.md`: check against the current parser or label it a snapshot (warning dates from 2024-09).
- `engines/wvlet-engine-embedding.md`: Python is "planned" but #3026 shipped Python wheels.

# npm CLI without bundled DuckDB

## Goals

- `npm install -g @wvlet/cli` installs about 20 MB, not 86–117 MB, now that queries run on the built-in wvlet engine by default.
- `-t duckdb` keeps working on npm for users who install DuckDB themselves.

## Background

- `@wvlet/cli` declared `@duckdb/node-bindings-<os>-<arch>` as optionalDependencies: 66 MB (darwin-arm64) to 97 MB (linux-x64) unpacked, on top of the package's 20 MB.
- `run`, `repl`, and `build` on npm default to the engine (#2316). Only `-t duckdb` and DuckDB schema inference load libduckdb.
- The JVM pack and Native are already DuckDB-free (#2315, #2768); Native finds a system libduckdb or `WVLET_LIBDUCKDB`.
- The user chose "drop bundled DuckDB" (2026-12-12) over adding an npm `wvlet install duckdb` or keeping the bundle.

## Design

- Lane: Standard (packaging). Direction chosen by the user on the goal's decision card.
- Remove the optionalDependencies, the entry script's lookup, and `WVLET_BUNDLED_LIBDUCKDB`. Node finds libduckdb as Native does: `WVLET_LIBDUCKDB`, then Homebrew and system paths, then the loader's search path.
- When no libduckdb loads, the error matches Native's ("Install DuckDB (e.g. `brew install duckdb`) or set WVLET_LIBDUCKDB") and links the install page's npm section.
- Docs: the npm README, install.md's npm section, the DuckDB engine page, for-ai-agents.md, the skill, and the design pages' pin rules.

## Alternatives and Why Not?

- npm `wvlet install duckdb` downloading the bindings tarball: matches the JVM CLI, but adds download and integrity code for a path few npm users take.
- Keep the bundle: keeps every npm install at 86–117 MB for an opt-in connector.

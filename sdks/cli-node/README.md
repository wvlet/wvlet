# @wvlet/cli

The wvlet command-line tool for Node.js. Compile `.wv` flow-style queries to SQL and run them on the built-in wvlet engine, DuckDB, Trino, or a wvlet server, without a JVM.

## Install

```bash
npm install -g @wvlet/cli
```

Requires Node.js 22+. Queries run on the built-in wvlet engine by default. DuckDB is not bundled: for `-t duckdb`, install DuckDB's shared library (`brew install duckdb`, or `libduckdb` from a DuckDB release) or set `WVLET_LIBDUCKDB` to its absolute path.

## Usage

```bash
wvlet --version
wvlet compile -f query.wv > query.sql
wvlet compile -t trino "from x select a, b"
wvlet convert "select a, b from x where c > 10"
wvlet run "from 'data.parquet' limit 10"
wvlet run -f query.wv --format csv
```

Run `wv` to open the interactive shell. `wvlet` prints the list of commands. `wvlet build` builds materialized models one model at a time (see [Model Pipelines](https://wvlet.org/wvlet/docs/syntax/model-pipelines)). `wvlet flow run` runs [flows](https://wvlet.org/wvlet/docs/syntax/flow) one stage at a time. `wvlet server start`, the flow scheduler, parallel stages and builds, and JDBC connectors such as Snowflake are not in this package; install the JVM CLI for them (see [Installation](https://wvlet.org/wvlet/docs/usage/install)).

## Updating

When a new release is published, the CLI prints a one-line notice after a command finishes. Run `wvlet upgrade` to reinstall the latest release with the package manager you used (npm, pnpm, or bun).

The check runs at most once a day in a background process and caches its result in `~/.wvlet/update-check.json` (or in the folder that `WVLET_HOME` names). It is skipped in CI and when stderr is not a terminal; set `WVLET_NO_UPDATE_CHECK=1` to turn it off.

## Building from source

```bash
# In this folder:
pnpm run build               # produces lib/main.js (production, ~6 MB)
pnpm run build:scalajs:dev   # produces lib/main.js (dev, ~14 MB, faster)
pnpm test                    # unit tests for the Node entry script
```

The build invokes `./sbt cliCoreJS/{fullLinkJS,fastLinkJS}` from the repo root, which links the Scala.js compiler bundle into `lib/`.

## License

Apache-2.0

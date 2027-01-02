---
description: "Install the Wvlet command-line tool with Homebrew (recommended) or a release package, or from npm."
sidebar_label: Installation
sidebar_position: 1
---

# Installation

Install `wvlet` to run queries from a terminal. Choose an option:

- **Homebrew**, on Apple silicon Macs and Linux: the recommended install.
- **A release package**, for example on Windows or Intel Macs.
- **npm**, on machines that have Node.js but no Homebrew. It runs the Wvlet engine, but not `wvlet server start`, the flow scheduler, or the JDBC connectors.

To try Wvlet without installing anything, use the [playground](playground.md) in your browser.

These docs describe the newest code, which can be ahead of the newest release. A note that starts with *Not released yet* names the release that doesn't have a feature. It covers the page or section that it opens, or else the sentence, list item, or table row that it ends. `wvlet --version` shows which release you have.

The Homebrew `wvlet` is the full command-line tool: the [REPL](repl.md), `run`, `build`, [flows](../syntax/flow.md), the [Web UI](ui.md), and the JDBC connectors.

## Homebrew (recommended)

```bash
brew install wvlet/wvlet/wvlet
wvlet --version
```

This installs the `wvlet` command and `wv`, the [interactive shell](repl.md), on Apple silicon Macs and on Linux (x64 and arm64). Homebrew sets up the Java runtime it needs, so there is no JDK to install. To upgrade, run `brew upgrade wvlet` (run `brew update` first if the latest version is not picked up). The formula is at https://github.com/wvlet/homebrew-wvlet.

## Release packages

Without Homebrew, for example on Windows, download a package from the [release page](https://github.com/wvlet/wvlet/releases) and add its `bin` folder to your `PATH`:

- `wvlet-cli-(version)-(platform).tar.gz` for `macos-arm64`, `linux-x64`, and `linux-arm64`: bundles a Java runtime, so no JDK is needed, and a native binary that makes [`run`, `build`, and `init`](cli-reference.md#native-commands) start faster.
- `wvlet-cli-(version).tar.gz`: the same command without a runtime; it needs JDK 24 or later in `JAVA_HOME`, and JDK 25 or later for `wvlet server start`. Use it on Intel Macs, where neither Homebrew nor a package with a bundled runtime is available.

## Container image

`ghcr.io/wvlet/wvlet:<version>` has the `wvlet` command for x64 and arm64 Linux. See [Deploying a Cluster](../engines/wvlet-engine-cluster-deploy.md#container-image).

## npm

`wvlet` is also on npm, for machines that have Node.js 22+ but no Homebrew:

```bash
npm install -g @wvlet/cli
```

It runs the same command lines on the in-process [Wvlet engine](../engines/wvlet-engine.md): the [REPL](repl.md), `run`, `compile`, and `build` and `flow run` (one model or stage at a time; see [Flows on the npm wvlet](../syntax/flow.md#npm-and-native)). The flow scheduler, `catalog import`, `server`, and the JDBC connectors need the Homebrew or release-package `wvlet`. It runs on macOS, Linux, and Windows on x64 and arm64; `pnpm add -g` and `bun add -g` work too.

- **Updates**: once a day it checks for a new release in the background and prints a one-line notice; `wvlet upgrade` reinstalls with the package manager you used. Set `WVLET_NO_UPDATE_CHECK=1` to turn the check off.
- **DuckDB**: the npm `wvlet` bundles no DuckDB. For `-t duckdb`, install DuckDB's shared library (`brew install duckdb`, or `libduckdb` from a [DuckDB release](https://github.com/duckdb/duckdb/releases)), or set `WVLET_LIBDUCKDB` to the absolute path of `libduckdb.dylib`, `libduckdb.so`, or `duckdb.dll`. Without it, a DuckDB query fails with these steps.
- **With Homebrew too**: the first `wvlet` on your `PATH` is the one that runs; check with `which wvlet`.
- **Troubleshooting**: a warning that npm skipped `koffi`'s install script is harmless.

## Add database drivers and the GPU accelerator

Every `wvlet` runs queries on the Wvlet engine as installed. Add a driver only to run queries on DuckDB, Snowflake, or Hive, and the GPU plugin only to run joins and aggregations on an NVIDIA GPU.

### Adding DuckDB, Snowflake, or Hive {#adding-duckdb-or-snowflake}

The [DuckDB](../engines/duckdb.md), [Snowflake](../engines/snowflake.md), and [Hive](../engines/hive.md) connectors need a JDBC driver that `wvlet` does not bundle. The first time a query uses one (`-t duckdb`, a profile connector, or `use connector`), `wvlet` downloads its driver from Maven Central, checks it against the SHA-256 that this `wvlet` version pins, and prints one line:

```
Installing the duckdb JDBC driver 2.0.1.0 (78 MB) into ~/.wvlet/drivers/duckdb_jdbc/2.0.1.0
```

To install a driver ahead of time, for example in a Docker image or on CI, or to see what is installed:

```bash
wvlet plugin install duckdb      # or snowflake, hive
wvlet plugin list             # list the drivers and where they are
```

Drivers are kept per version, so upgrading `wvlet` keeps the ones you have, and a new driver version is downloaded only when `wvlet` moves to it.

| Environment variable | Effect |
| --- | --- |
| `WVLET_NO_DRIVER_INSTALL=1` | Don't download on first use: a query that needs a missing driver fails with how to install it. `wvlet plugin install` still works |
| `WVLET_DRIVER_DIR` | Where drivers are installed (default: `~/.wvlet/drivers`, or `drivers` in [`WVLET_HOME`](cli-reference.md#environment-variables)) |
| `WVLET_MAVEN_REPO` | A Maven Central mirror to download from (default: `https://repo1.maven.org/maven2`) |

Without network access, copy the driver jar of the pinned version (`wvlet plugin install` lists it) into `~/.wvlet/drivers/<artifact>/<version>/`, or into the `lib` folder of the portable package. A wvlet server installs no driver on first use unless started with `--allow-driver-install`, since its queries come from others.

### Adding the GPU accelerator

On Linux with an NVIDIA GPU, the JVM `wvlet` can run the [Wvlet engine](../engines/wvlet-engine.md)'s joins and aggregations on the GPU. The CLI package carries the plugin, and `wvlet plugin install gpu` downloads [cudf](https://github.com/rapidsai/cudf) (300–700 MB) for your CUDA version and CPU; see [GPU Executor](../engines/wvlet-engine-gpu.md#running-it).

## Language SDKs

If you want to integrate Wvlet compilation into your applications, install one of our language SDKs:

### Python
```bash
pip install wvlet
```

### TypeScript/JavaScript
```bash
npm install @wvlet/wvlet
```

See [Language Bindings](../bindings) for more details and usage examples.

## VS Code Extension

For VS Code users, we provide a language extension that adds syntax highlighting and language support for `.wv` files:

### Installation

Install directly from the [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=wvlet.wvlet) or search for "Wvlet" in the Extensions view (`Ctrl+Shift+X` / `Cmd+Shift+X`) within VS Code.

### Features

- Syntax highlighting for all Wvlet keywords, operators, and syntax
- Bracket matching and auto-closing
- Comment toggling support (`--` and `---`)
- String interpolation highlighting
- Number literal support (integers, floats, hex)

The extension supports both stable and pre-release versions. Pre-release versions allow early access to new features.

For troubleshooting and development guides, see the [VS Code Extension documentation](./vscode.md).

## Building From Source

See [Building Wvlet](../development/build.md) for instructions on building it from source.

## Next steps

After installing Wvlet, follow the [Quick Start](../syntax/quick-start.md) to run your first queries. To use Wvlet with DuckDB, Trino, Snowflake, or your own application, see [Run Wvlet Anywhere](../engines/index.md).

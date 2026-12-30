# Building Wvlet


## Building from Source 

To build Wvlet, you will need JDK 24 or later. Testing the server and the Trino connector requires JDK 25 or later.

```bash
# Clone the source code repository
git clone git@github.com:wvlet/wvlet.git
cd wvlet
./sbt
## This will install the wvlet command to your ~/local/bin
sbt:wvlet> cli/packInstall
```

The command is `~/local/bin/wvlet`, and `~/local/bin/wv` starts its REPL. For convenience, you can set `PATH` environment variable like this:
```bash title='~/.bashenv'
export PATH=$HOME/local/bin:$PATH
```

:::info
Mac users can install wvlet with Homebrew: [`brew install wvlet/wvlet/wvlet`](../usage/install.md)
:::


## Building Documentation 

Wvlet Documentation https://wvlet.org/wvlet is built with Docusaurus and GitHub Pages. To edit the documentation, you can start a local server to preview the documentation changes: 

```bash
cd website
```

Then start a documentation server at localhost:3000:
```bash
pnpm --filter website run start
```

(The repository uses [pnpm](https://pnpm.io) workspaces. Install pnpm with
`corepack enable` or `npm install -g pnpm`. Run `pnpm install` once at the
repo root before the first build.)

The server will be reloaded automatically when you update .md files.


`website/docs/` directory contains the markdown files for the documentation. Once your change is merged to the main branch, GitHub Action will update the public website automatically.


## Building Native Libraries


Wvlet can be compiled to a native library using Scala Native, which compiles Scala code to a native binary for the target OS and CPU architecture.

:::info
To build native libraries, you need to install `clang`, `llvm`, and `libstdc++-12-dev` on your system. See also [Scala Native Setup](https://scala-native.org/en/latest/user/setup.html). 
:::

### DuckDB Dependency

Native binaries do not link [libduckdb](https://duckdb.org/docs/installation/), so building them needs neither `duckdb.h` nor the DuckDB library. They load libduckdb at runtime, the first time a DuckDB feature is used (schema inference for Parquet/CSV files, or the `duckdb` connector), and look for it in this order:

1. The path in the `WVLET_LIBDUCKDB` environment variable
2. The OS loader's search path (`DYLD_LIBRARY_PATH` on macOS, `LD_LIBRARY_PATH` on Linux, `PATH` on Windows, and the default directories)
3. `/opt/homebrew/lib` and `/usr/local/lib` (macOS), or `/usr/local/lib`, `/usr/lib`, and `/usr/lib/<arch>-linux-gnu` (Linux)

Installing DuckDB with a package manager (e.g. `brew install duckdb` on macOS) is usually enough. Without libduckdb, everything else keeps working and DuckDB features report that libduckdb is not available.

CI runs the Scala Native tests without libduckdb. Tests that need DuckDB skip themselves when `DuckDB.canExecute` (or `DuckDB.isAvailable`) is false; DuckDB itself is tested on the JVM and Scala.js jobs. After changing the native DuckDB bindings, run `./sbt "langNative/testOnly *DuckDB*"` locally with libduckdb installed.

To build libwvlet.so (Linux) or libwvlet.dylib (macOS), run the following command:

```bash
$ ./sbt
sbt:wvlet> wvcLib/nativeLink 
```

The library files will be generated in `target/out/native0.5/scala-(SCALA_VERSION)/wvc-lib/` directory.

You can use methods defined in this library from C, C++, Rust, etc. 

Test the Rust binding:
```
$ cd wvc-lib
$ make rust
```

Test compiling Wvlet into SQL:
```
$ make rust ARGS='compile "select 1"'
```

## Building Native Compiler (wvc)

Standalone compiler (wvc) can be built with Scala Native.


```bash
$ ./sbt
sbt:wvlet> wvc/nativeLink
```

```bash
$ ./target/out/native0.5/scala-(SCALA_VERSION)/wvc/wvc compile "select 1"
-- wvlet version=2024.9.12, src=01JD5Q1CSBH59S686VS2RGWZE3.wv:1
select 1
```

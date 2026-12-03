# GPU accelerator as an install-on-demand plugin for the JVM CLI

## Goals

- Let a user of the JVM `wvlet` CLI (Homebrew or release package) run engine queries with GPU offload on an NVIDIA machine, without building from the repository.
- Keep cudf (300–700 MB per CUDA version and CPU) out of the CLI package: download it only on machines that ask for it.
- Keep engine and runner main code free of `wvlet-engine-gpu` and cudf classes, as connectors already are.

## Background

- The engine already has the hook: `PlanAccelerator` and `WvletEngine.withAccelerator`. `wvlet-engine-gpu` (`GpuAccelerator`) implements it, and `GpuRuntime.isAvailable` checks for a usable CUDA device. Today it runs only from sbt tests.
- `wvlet-engine-gpu` is `skipPublish`, not in the CLI pack, and compiles against cudf with a classifier (`CUDF_CLASSIFIER`, default `cuda13-arm64`); CI compiles it against a cudf jar stripped of native libraries (`CUDF_JAR`).
- cudf 26.10.2 on Maven Central has four native builds: `cuda12` (also the plain jar), `cuda12-arm64`, `cuda13`, `cuda13-arm64`; 319–693 MB each.
- The JVM CLI already installs optional jars on demand: `wvlet install duckdb|snowflake` downloads a JDBC driver from Maven Central into `~/.wvlet/drivers`, checks a SHA-256 pinned at build time, and loads it with its own `URLClassLoader`. `wvlet install` lists them. The command lives in `WvletMain` (JVM only).
- The sbt-pack launcher puts only `lib/*` on the classpath. cudf's classes must be visible to the GPU module's classes, so both have to come from the same (child) class loader; the GPU jar can't sit in `lib/`.
- The CLI's engine sessions (`run`, `repl`, `server`) are built in the runner's `WvletEngineSession`, which reads connector properties from the profile (e.g. `s3Region`).

## Design

Lane: **Standard** — packaging and a new CLI command are always-gate areas.

User flow:

- A user on a Linux machine with an NVIDIA GPU runs `wvlet install gpu`. It detects the cudf build (CPU from `os.arch`, CUDA major from `nvidia-smi`), downloads that cudf jar from Maven Central into `~/.wvlet/plugins/gpu/`, checks its pinned SHA-256, and prints what it installed. `--classifier cuda12|cuda13|cuda12-arm64|cuda13-arm64` overrides detection; on macOS or without `nvidia-smi` and no `--classifier`, it stops with a message saying why.
- From then on, `wvlet run`, `wv`, and `wvlet server` on the wvlet engine offload joins and aggregations to the GPU. The query output is unchanged; EXPLAIN shows the GPU subtrees, and `-l debug` names why a subtree stays on the CPU.
- `wvlet install` (no arguments) lists `gpu` with the drivers: not installed, or installed with its cudf version and classifier. It doesn't load cudf, so it doesn't check the device; the first query does.
- Turning it on or off in a query file or REPL session: `use gpu` and `use cpu`, like `use duckdb` switches connectors. They apply to the queries after them in the same script or session, and switch the session between its engine with and without the accelerator, so the plugin stays loaded and the column cache stays warm across a switch. They take this meaning only on the wvlet engine, where they come before the connector and schema lookup; a schema named `gpu` stays reachable with `use schema gpu`. On other engines `use gpu` keeps its meaning (a connector or schema).
- Process-wide defaults: `WVLET_GPU=off` for one run, or the connector property `gpu: false` in a profile; either skips loading the plugin (no cudf libraries, no GPU memory pool), and `use gpu` then reports that the GPU is off for this process. Removing `~/.wvlet/plugins/gpu/` uninstalls it.
- `wvlet server` is opt-in: it offloads only with `gpu: true` on its wvlet connector, as it would hold a GPU memory pool for the life of the process. `run` and `repl` offload by default once installed.
- Installed but no usable device (driver missing, wrong classifier, container without the GPU): queries run on the CPU, with one warning per process naming the reason and the opt-out.
- After a CLI upgrade that moves to a newer cudf version, the old jar no longer matches: the CLI warns once and runs on the CPU until `wvlet install gpu` runs again.
- On npm and Native, `wvlet install gpu` (and `install duckdb|snowflake`) explains that it needs the JVM CLI, and exits non-zero.

Decisions:

- **Ship the small GPU module jar inside the CLI package, outside `lib/`** (`plugins/gpu/`, about 0.6 MB), and download only cudf. The module then always matches the CLI's engine version, local and snapshot builds work, and no new Maven artifact is needed. This changes `design/engine.md`'s "not in the CLI pack" line.
- **Packing compiles the GPU module only when `CUDF_JAR` is set**, so a local `cli/pack` without it stays as today (no plugin, no 300–700 MB download). The stripped-jar step of `test.yml` moves to a shared script that `release.yml` also runs before packing; this is the one release workflow change.
- **The jlink runtime of the platform packages gets the JDK modules that the GPU jar and cudf need** (found with jdeps and added to `add-jlink-runtime.sh`, as for the JDBC drivers). The DGX check runs on the `linux-arm64` platform package, the one Homebrew installs.
- **Discovery by ServiceLoader, like connectors:** the engine gets a small `PlanAcceleratorProvider` SPI; the GPU module registers one in `META-INF/services`. On the JVM, a runner `XXXCompat` hook builds one class loader over `${prog.home}/plugins/gpu/` plus the installed cudf jar, under the application loader (which supplies the engine and slf4j-api, already in the pack through the server module), and asks the provider for an accelerator. The provider returns one only when cudf loads and a device is usable. JS and Native return none. Main code never names a GPU class. Without `prog.home` (sbt runs), the hook uses providers on the classpath, so `engineGpu` tests keep working.
- **On by default once installed**, since installing is the opt-in; `WVLET_GPU=off` and `gpu: false` turn it off. The existing `WVLET_GPU_*` settings (scan format, memory fractions, disabled features) keep working, as the module reads them.
- **Move `install` from `WvletMain` into `WvletCliCommands`** with a platform hook, so every CLI accepts the same command line; the JVM implements it, npm and Native explain. `gpu` joins `duckdb` and `snowflake` as an install target rather than adding a new command. Today npm and Native reject `install` through the JVM-only command list (`WvletCli`, `JvmOnlyCommandTest`, `design/platforms.md`); those three move with it.
- **Pin cudf's SHA-256 per classifier at build time**, generated next to the JDBC driver hashes, so a tampered or truncated download is rejected the same way.
- `WVLET_PLUGIN_DIR` overrides `~/.wvlet/plugins`, and `WVLET_MAVEN_REPO` (already used for drivers) points the download at a mirror.
- Tests cover provider discovery and the no-device path (with the stripped cudf jar in CI), classifier detection, and the install command's argument handling. End to end: pack the CLI on a DGX Spark, `wvlet install gpu`, and run a TPC-H SF10 query with offload, comparing timings and EXPLAIN with `WVLET_GPU=off`.
- Syntax docs: `use gpu` / `use cpu` go in the syntax reference, `for-ai-agents.md`, and the bundled skill (`SkillSnippetTest`, `SkillFreshnessTest`), with a parser test and a spec case on the wvlet engine.
- Docs: "Running it" in `website/docs/engines/wvlet-engine-gpu.md` becomes the CLI flow (sbt stays as the developer path), plus the install page, `for-ai-agents.md`, the bundled skill, and `design/engine.md`'s accelerator section; the page drops "not part of the CLI".

## Alternatives and Why Not?

- Publish `wvlet-engine-gpu` to repo.wvlet.org and download it too: adds a POM with a classifier-less cudf dependency and a release step, and local or snapshot CLIs could not install it; the jar is only ~0.6 MB.
- Put the plugin folder on the launcher's classpath (edit the sbt-pack script): the GPU classes would load without cudf on every machine, and the launcher already differs per package; a runtime class loader is what `install duckdb` uses.
- Bundle cudf in a separate per-platform "GPU" CLI package: four more 300–700 MB release assets per version, mostly downloaded by no one.
- A `--gpu/--no-gpu` flag on every command: widens every command's options for an experimental feature; `use gpu`, env, and profile cover per-session, per-run, and per-project.
- `set gpu = off`: a new statement form; `use gpu` reuses the statement users already switch engines with (user's choice).
- A per-query hint instead of a session statement: GPU choice rarely differs between queries of one session, and a hint would need syntax in every query form.

## Preferences learned

- Context: syntax to switch GPU offload. Chose: new `set gpu = on/off` statement. User chose: `use gpu` / `use cpu`, mirroring `use duckdb`. Principle: reuse the syntax users already know for a similar switch.
- Context: `wvlet server` default. Chose: on everywhere once installed. User chose: opt-in for the server (`gpu: true`).

# Releasing

This page owns versioning and the tag-driven release of every artifact. The step-by-step guide for maintainers is [the release guide](../website/docs/development/release.md); `project/release.rb` cuts the tag.

## Versioning

Wvlet uses semi-calendar versioning: `YYYY.(milestone month).(patch)`, e.g. `2026.3.0` is the first release of the 2026 month-3 milestone. The middle segment is the milestone month, not a semver minor; the patch increments within a milestone. The scheme applies to every artifact: Scala artifacts, npm packages, and the VS Code extension.

## Unified release cycle

Pushing a tag `vX.Y.Z` publishes all artifacts, including the npm packages and the VS Code extension, at the tag's version; no commit bumps a version.

- When a job fails, use "Re-run failed jobs". Don't dispatch the workflow again on the tag: that builds the archives again, and the Homebrew formula has the checksums of the first ones.
- sbt takes the version from the tag only in a checkout without changes. Link before anything edits a tracked file, such as `pnpm version`; `npm-publish.yml` checks the version in the bundle of `@wvlet/cli`.
- Each step that takes a token of our GitHub app asks for the permissions that it uses. The app has `contents: write` and `pull-requests: write`, and a step that needs more must ask for it, too.
- `npm-publish.yml` pins the npm that publishes, since that job can publish. Raise it on purpose.

For the extension:

- `vscode-wvlet/scripts/release-version.mjs` sets `package.json`'s version from the tag before packaging, in the CI checkout only. The committed version is not bumped per release and only names local builds.
- No workflow starts for a tag with a suffix, such as `v2026.4.0-rc1`: npm, Homebrew, Maven, and PyPI have no channel for release candidates. Only the extension has pre-releases, from a dispatch of its workflow with a suffixed `version`. The Marketplace takes only `X.Y.Z`, so the pre-release takes the base number, and a later stable tag of the same number is skipped as already published; cut the stable release as the next patch.
- Versions already on the Marketplace are skipped, so re-running a tag pipeline is safe.
- The published vsix is the packaged and smoke-tested one (`vsce publish --packagePath`), not a rebuild.
- Publishing uses Marketplace trusted publishing (`vsce publish --oidc`); no token is stored. The `wvlet` publisher's trusted publishing policy names repository `wvlet/wvlet`, workflow `vscode-extension.yml`, and environment `vscode-marketplace`, which only `v*` tags and `main` can deploy to. Only the separate `publish` job requests `id-token: write`; `test.yml` grants it to its `vscode` call because a called workflow can't request more than its caller grants. If the exchange fails, fix the policy on the Marketplace and re-run the failed job.
- CHANGELOG entries go under `## [Unreleased]`. The release build renames that heading to the version and date in the packaged copy, and drops it when empty. The next PR that edits `vscode-wvlet/CHANGELOG.md` moves the released entries under that dated heading; otherwise the next release relabels them.
- The vsix holds two Scala.js bundles: the language server's compiler (`sdkJs/fastLinkJS`) and the query runner's engine (`vscodeRunner/fullLinkJS`). They are separate so that the language server doesn't load the engine.
- Every build smoke-tests the packaged vsix before it can be published: the language server over LSP stdio (`vscode-wvlet/scripts/lsp-smoke.mjs`), and the query runner by running queries (`vscode-wvlet/scripts/runner-smoke.mjs`). Never bypass these gates.
- Out-of-band extension releases run the "VS Code" workflow dispatch with a `version` (e.g. `2026.12.1`, or `2026.12.1-rc1` for a pre-release) and `publish=true`; `publish=true` without a `version` fails. A dispatch with a `version` and without `publish` is a dry run: it packages, smoke-tests, and prints the release plan.
- The website's structured data (JSON-LD, llms.txt) reads the release version from the latest stable `v*` tag at build time (`website/docusaurus.config.ts`), so it updates on the next site deploy from main after a release.

The Python wheels are built from the tag's libwvlet packages; see [Python wheels](#python-wheels).

## Marks of unreleased features

The site shows the docs of `main`, which is ahead of the newest release. A mark tells readers what that release doesn't have:

```md
*Not released yet: newer than 2026.12.3.*
*Not released yet: newer than 2026.12.3 (`--days`).*
```

- The version is the newest release when the mark is written. The text in parentheses says which part is new, when the rest isn't. Where the mark goes is in [`website/AGENTS.md`](../website/AGENTS.md).
- It is plain text and not a component, so it also stays in `llms.txt` and the `.md` copies of the pages.
- **After each stable release**, run `node website/scripts/unreleased-marks.mjs --fix` on `main` and open a PR to `main`. It removes the marks that the released page has in the same place, and lists the others: remove those by hand if the release has the feature, or else name the new release in them.
- `unreleased-marks.yml` runs the check on every `v*` tag and fails when a stable release made marks old, so a red run is expected after a release with new features. It is a workflow of its own: no job of the release waits for it, and `promote-main.yml` doesn't look at it.
- "Develop check" and `test-doc.yml` run the script's tests and check only the format of the marks, so an old mark never fails a PR.

## JVM CLI packages

Every `v*` tag uploads these packages to the GitHub release (`.github/workflows/release.yml`):

- `wvlet-cli-<version>.tar.gz`: portable, it runs on the user's JDK 24+, which uni requires; `wvlet server start` needs JDK 25+ and checks it at startup (`WvletServer.MinJdkVersion`), since uni's built-in HTTP server runs on virtual threads. It has no DuckDB or Snowflake connector; see [connectors](connectors.md). It ships the GPU plugin jar in `plugins/gpu/`, compiled against cudf's classes without native libraries (`.github/scripts/cudf-classes.sh`, `CUDF_JAR`); `wvlet plugin install gpu` adds cudf. `add-jlink-runtime.sh` checks the plugin jar with jdeps too, and cudf needs only `java.base` and `jdk.unsupported`.
- `wvlet-cli-<version>-<platform>.tar.gz` for `macos-arm64`, `linux-x64`, `linux-arm64`: the portable package plus a jlink'd Java 25 runtime and the [native binary](#native-binary) in `runtime/`. Homebrew installs these, so its formula needs no `openjdk` dependency, whose GUI libraries made up most of the install and upgrade time.
- No Intel macOS package is built, as Intel macOS support is ending. The Homebrew formula (`wvlet.rb.template` in wvlet/homebrew-wvlet) declares `depends_on arch: :arm64` on macOS, so `brew install` on an Intel Mac stops with Homebrew's architecture message; the portable package still runs there on the user's JDK.
- `.github/scripts/add-jlink-runtime.sh` builds a platform package from the portable one. It runs on each target platform's own runner (the `platform_packages` matrix), so every runtime is smoke-tested where it runs. It holds the runtime's JDK module list.
- The script fails when jdeps finds a jar that needs a JDK module outside that list. The Scala.js job of `test.yml` runs it in full CI when the source changes, so a new dependency that needs another module fails CI on `develop`, not on its PR; add the module to the list.
- `project/Launchers.scala` (`useBundledRuntime`) patches the sbt-pack launchers to prefer `$PROG_HOME/runtime` over `JAVA_HOME` and `PATH`. The patch sets `JAVACMD` right before the launcher checks it, because sbt-pack's macOS branch sets `JAVACMD` to the first `java` on `PATH` and ignores `JAVA_HOME`. The script's smoke test checks `java.home`, so a launcher that falls back to another JDK fails the build. With the bundled runtime, the launcher reads the Java version from `runtime/release` instead of starting `java -version`.
- The platform packages carry a JVM AOT cache (`runtime/wvlet.aot`, JEP 483/515), for faster startup and warm-up. `add-jlink-runtime.sh` trains it with the bundled runtime on `.github/scripts/aot-training.wv`, a workload on generated rows and on CSV and JSON Lines files that the script writes, and checks with `-XX:AOTMode=on` that the package extracted elsewhere loads it. The launcher passes the cache, with lib/'s jars listed in byte order since the cache is used only when the class path matches the training run's (the JVM expands `lib/*` in directory order). When the runtime differs, e.g. under `-Xmx` over 32g, the JVM runs without the cache; the launcher turns its `aot` and `cds` log lines off so that this stays quiet.
- The homebrew job waits for every platform package before opening the formula PR in wvlet/homebrew-wvlet.

### Native binary

- `runtime/bin/wvlet-native` is the Scala Native `wvlet`, stripped. The launcher runs `build`, `run`, and `init` on it when [the rule](platforms.md#modeling-commands-on-the-native-binary) allows; every other command, and the portable package, uses the JVM.
- `.github/actions/native-cli` links it on the platform's own runner, from the release's commit with all tags, so both CLIs have the same version; `add-jlink-runtime.sh` fails when they differ. The script also runs `init`, `build`, and `run` on both CLIs, and fails when their rows differ or the launcher didn't choose the binary.
- Linux builds run on Ubuntu 22.04, as for libwvlet: the binary needs glibc 2.35 and the system's `libcurl.so.4` and `libz.so.1`. On a machine without them the launcher uses the JVM, so the package has no new requirement. macOS builds target macOS 14.
- `packaging.yml` builds the three packages as a release does, without publishing them, and checks the launcher's choice on Linux images with and without the libraries (`packaging/test/native-fallback.sh`). Dispatch it on the branch before changing the packages or the launcher.
- The container image leaves the binary out, since it sets `JAVA_OPTS`.

## Container image

- `container_image` in `release.yml` publishes `ghcr.io/wvlet/wvlet:<version>` for x64 and arm64 from the Linux platform packages (`packaging/container/Dockerfile`). No step of the Dockerfile may run on the target platform, since the job has no emulator for arm64. There is no `latest` tag: a server refuses workers of another version, so users name one. GitHub may create the package as private on the first push: make it public in the package's settings. The job ends by reading the image without signing in, so it fails until then.
- `packaging.yml` starts a cluster from the image, from the Kubernetes example (in kind), and from the systemd units (on the runner itself), and stops workers while queries run. It runs weekly, and on pull requests that change `packaging/`, the script or action that builds the packages, or the workflow. It fails if a query fails, a worker is lost instead of draining, or the startup cache doesn't load in the image.
- `packaging/aws/wvlet.yaml` runs the image on ECS, with the files of the settings folder written from environment variables by the container's command. `packaging/test/aws_template.py check` holds its rules, which cfn-lint doesn't know: nothing gets a public address, no parameter holds a secret, no role may use every action or resource, nobody gets a grant on the location of the tables, and for every size of the server, one org gets fewer slots than all orgs, and the limits of the queues add up to those of the server. `run` starts the server's container as the template defines it, twice with an empty disk, against moto. It also lets one org flood the smallest server, with the template's queues and, as a control, without them. `packaging.yml` runs both.
- `website/docs/usage/aws.md` and `website/docs/engines/wvlet-engine-cluster-deploy.md` link to the files in `packaging/` on `main`, so they must keep working with the latest release.

## libwvlet packages

Every `v*` tag uploads `libwvlet-<version>-<platform>.tar.gz` (`.zip` for Windows) for `macos-arm64`, `linux-x64`, `linux-arm64`, `windows-x64`, and `windows-arm64`, plus `libwvlet-<version>-SHA256SUMS.txt`. Each package has `include/wvlet.h`, `lib/`, and `LICENSE`. See [the C bindings page](../website/docs/bindings/c.md) for user requirements.

- `native.yml` builds them, not `release.yml`. A tag runs the full matrix from the tag's commit. Each build job packages its library with `.github/scripts/package-libwvlet.sh`. The `smoke_test` job unpacks every package on a machine without Nix or vcpkg, then compiles and runs `wvc-lib/src/test/c/smoke_engine.c` against it. `upload_release` uploads only the packages that passed. It waits for `release.yml` to create the release and uploads with `--clobber`. It fails when a platform is missing; re-run the failed jobs to add that platform.
- Every full run (nightly, dispatch) packages and smoke-tests too, and only a tag uploads. Before changing packaging, dispatch `native.yml` on the branch. Before tagging a release, dispatch it on `main` and wait for all five packages: a push to `main` builds linux-x64 only, and a tag that fails on one platform can't publish the Python wheels.
- Linux: full runs build on Ubuntu 22.04 with apt's libcurl and zlib and clang 20 from apt.llvm.org (22.04's clang 14 rejects Scala Native's LLVM IR), not in Nix, whose glibc is too new (2.42 when written) for most servers. The released library needs glibc 2.35 and the system's `libcurl.so.4` and `libz.so.1`. The smoke test runs in an `ubuntu:22.04` container with only those installed. PR and main checks keep the Nix build.
- macOS: the Nix build links curl and zlib by `/nix/store` paths; packaging rewrites them to `/usr/lib/libcurl.4.dylib` and `/usr/lib/libz.1.dylib`, which macOS ships, and re-signs ad hoc (no notarization). It requires macOS 14, Nix's deployment target.
- Windows: the package bundles the vcpkg DLLs that `wvlet.dll` loads, found by walking `dumpbin /dependents`, and the import library `wvlet.lib`.
- Packaging strips debug symbols on macOS and Linux; a package is about 10–20 MB. Release assets are hosted by GitHub, not the R2 Maven bucket.

## Rust crate

`sdks/rust` isn't released, and no workflow publishes it. `cargo package` in the folder checks what a release would contain. Before the first release, remove `publish = false`, set the version from the tag, and change the installation steps in `website/docs/bindings/rust.md`.

## Python wheels

`.github/workflows/python-publish.yml` publishes `wvlet` to PyPI (trusted publishing, environment `pypi`).

- It runs when `native.yml` completes (`workflow_run`), not on the tag push, because the wheels are built from the release's [libwvlet packages](#libwvlet-packages). For a `v*` tag, it downloads the 5 packages and checks them against `SHA256SUMS`, then builds and tests the wheels and publishes them. When a package is missing, it fails; re-run `native.yml`'s failed jobs, and its completion runs the Python workflow again. `skip-existing` lets a re-run continue past files PyPI already has; PyPI never overwrites a version.
- Labeled PRs (`test-wheels`), the weekly run, and dispatch build from the `verified-*` artifacts (kept 7 days) of the newest successful full `native.yml` run on main, and fail when there is none. The quick PR test (`python-test.yml`) uses that run's Linux package too.
- `.github/scripts/build-python-wheels.sh` builds the sdist with no native library, then one wheel per platform with only that platform's `lib/` (on Windows, the DLLs too, not `wvlet.lib`): `manylinux_2_35_x86_64`, `manylinux_2_35_aarch64`, `macosx_14_0_arm64`, `win_amd64`, `win_arm64`. The tags follow the packages' requirements above.
- The wheel tests install the wheel pip picks on each platform and run the tests outside the source tree with `WVLET_REQUIRE_NATIVE=1`, so a library that fails to load fails the tests instead of skipping them. Without that variable, the engine tests skip when no library is present (a source checkout).
- `sdks/python/wvlet/libs/` is git-ignored: a tracked file there that the build script deletes would make setuptools_scm add a local version suffix, which PyPI rejects.

## Maven artifacts

Every `v*` tag publishes the JVM library modules to the wvlet Maven repository, `https://repo.wvlet.org/maven2` (Cloudflare R2 bucket `wvlet-maven`, shared with uni and airframe; see uni's `adr/2026-11-18-wvlet-maven-repo.md`). The `publish` job in `.github/workflows/release.yml` stages them with `projectPublish/publishSigned` into `target/sona-staging` and uploads that tree with `.github/scripts/maven_repo.py`.

- Coordinates are `org.wvlet.lang:<module>_3:<version>`, inside the verified `org.wvlet` namespace so a version can later be copied to Maven Central unchanged. Modules: `wvlet-api`, `wvlet-lstore`, `wvlet-lang`, `wvlet-engine`, `wvlet-oltp`, `wvlet-client`, `wvlet-runner`, `wvlet-connector`, `wvlet-jdbc`. Releases up to v2026.12.0 also published `wvlet-connector-duckdb` and `wvlet-connector-snowflake`, now folded into `wvlet-connector`.
- Only the `projectPublish` aggregate in `build.sbt` is published. A new library module joins that list together with every module it depends on in compile scope; apps get `skipPublish`, build-only and test-only projects `noPublish`. A published POM must never depend in compile scope on an unpublished module.
- A version already in the bucket is never overwritten (`maven_repo.py check`); artifacts go up before `maven-metadata.xml`. To redo a broken release, delete its version directories from the bucket first.
- Before changing publish settings or the module list, run the Release workflow by hand with `dry_run` (the default) and check the attached `sona-staging` artifact: module list, POM dependencies, signatures. A dispatch with `dry_run` off is refused unless the ref is a `v*` tag. Its publish job fails for a version that is already in the bucket, as intended, but the CLI release runs again: see [above](#unified-release-cycle) why not to do that.
- Secrets: `PGP_SECRET` and `PGP_PASSPHRASE` (the dry run needs only these), `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ACCOUNT_ID`; the same as uni's.
- `.github/scripts/maven_repo.py` and `central-release.sh` are copies of uni's; change both together.
- Maven Central gets hand-picked versions, because it limits how much an organization publishes each month. Run the Release workflow on `main` with `central_version` to copy one from repo.wvlet.org. Copy the uni version it uses first, with uni's `central_version`; the job refuses a version whose uni dependency is not on Central.
- Uni's weekly cleanup removes a Wvlet version from repo.wvlet.org once Central has all of its files, except the newest one. A removed version leaves a marker under `maven2/.removed/`, and `maven_repo.py check` refuses to publish it again. Tags older than that check don't have it, so never re-dispatch the tag of a removed version.

## Dependency bumps

- `SCALA_VERSION` must be at least the Scala version uni is built with (3.9 since uni 2026.1.22): TASTy compatibility is one-way, so an older compiler cannot read uni's class files. Bump `UNI_VERSION` (in `build.sbt` and `project/plugin.sbt`) and `SCALA_VERSION` together.
- Bumping an engine dependency regenerates the stdlib catalogs; see [stdlib](stdlib.md).

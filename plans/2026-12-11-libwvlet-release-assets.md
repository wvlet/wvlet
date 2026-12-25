# Ship libwvlet and wvlet.h with every release

## Goals

- A C, C++, Rust, or Go user downloads one archive for their platform from a GitHub release and links the Wvlet engine (`wvlet_engine_open` / `query_json` / `close`) without building Wvlet from source.
- The archive works on a plain machine: no Nix, no vcpkg, no Wvlet checkout.
- The library in a release is built from the release tag itself, so it matches the CLI and Maven artifacts of the same release.

## Background

- #3016 and #3020 added the C API, but `website/docs/bindings/c.md` still says to build `libwvlet` from a checkout, which needs sbt, Nix, and a 2 GB Scala Native link.
- `native.yml` builds `libwvlet` for 5 platforms (macOS arm64, Linux x64/arm64, Windows x64/arm64). The full matrix runs only nightly and on dispatch (runner budget: 20 jobs, 5 macOS). Its artifacts expire and are not attached to releases.
- The nightly binaries are not portable today (checked on run 48749701072):
  - macOS: links libcurl and zlib by absolute `/nix/store/...` paths, which don't exist on a user's Mac. Minimum macOS is 14.
  - Linux: built against Nix's glibc 2.42 and needs `GLIBC_2.38`, so it won't load on Ubuntu 22.04, Debian 12, or RHEL 9. It also needs the system `libcurl.so.4` and `libz.so.1`.
  - Windows: needs `libcurl.dll` and `libz.dll` from vcpkg. The build also produces `wvlet.lib`, the import library MSVC needs, but the workflow uploads only the DLL.
- Unix tests run inside `nix develop`, and Windows builds have no test, so nothing has caught these.
- `python-publish.yml` takes the newest nightly `wvc-lib` artifact from `main`, not the tag's build (`python-publish.yml:35-41`), so the wheels have the same portability problems.

## Design

Lane: Standard. It changes release packaging, an always-gate area.

- User flow:
  - The user opens the release page and picks `libwvlet-<version>-<platform>.tar.gz` (`.zip` on Windows) for `macos-arm64`, `linux-x64`, `linux-arm64`, `windows-x64`, or `windows-arm64`.
  - The archive holds `include/wvlet.h`, `lib/` (the shared library; on Windows also `wvlet.lib` and the curl and zlib DLLs it needs), and `LICENSE`.
  - They compile with `-I include -L lib -lwvlet`, as the C bindings page shows, and put `lib/` on the loader path at run time.
  - `SHA256SUMS` lets them check the download.
- Runtime dependencies:
  - macOS: point curl and zlib to the copies macOS ships in `/usr/lib`, then re-sign ad hoc. Requires macOS 14+. No notarization.
  - Linux: needs the distro's libcurl and zlib packages, which are installed almost everywhere. The glibc floor is the open question below.
  - Windows: bundle the vcpkg DLLs next to `wvlet.dll`.
- Builds: `native.yml` also runs the full matrix on `v*` tags. Every full run (nightly, dispatch, tag) packages the archives. Only tag runs upload them to the release.
- Smoke test before upload: on a plain runner without Nix, each archive is unpacked, and a C engine test is compiled against it and run. This covers Windows too. A platform that fails is left out of the release, and the job fails. Re-running the failed jobs fills it in.
- The upload waits until `release.yml` has created the release, and uses `--clobber`, so re-running a tag is safe.
- Docs: `bindings/c.md` points to the download and lists runtime requirements; `design/releasing.md` lists the new assets.
- Size: strip debug symbols before packaging. Nightly libraries are 60–98 MB unpacked, 12–22 MB gzipped; stripped macOS is 44 MB unpacked, 9.5 MB gzipped. Expect about 10–15 MB per archive and 60–75 MB per release. Release assets are stored on GitHub, which doesn't charge for public repositories, not on our R2 bucket (R2 holds only the Maven jars). For comparison, the CLI packages in v2026.12.0 total about 400 MB.
- Cost: a tag adds the 5 native jobs (1 macOS, 2 macOS jobs at once with `release.yml`) and 5 short smoke jobs, within the runner budget.
- Before merging, a dispatch on the branch checks the packaging and smoke tests on every platform.

## Open question

- Which Linux systems should the archive support?
  - A (recommended): in full runs, build Linux on an `ubuntu-22.04` runner with apt's clang, libcurl, and zlib instead of Nix. That gives a glibc 2.35 floor (Ubuntu 22.04+, Debian 12+). PR checks keep Nix.
  - B: keep the Nix build and document glibc 2.38+ (Ubuntu 24.04+, Fedora 39+). Less work, but excludes many servers.

## Alternatives and Why Not?

- **Attach the newest nightly artifact (as the Python wheels do).** It may come from an older commit than the tag, and it isn't portable.
- **Build in `release.yml`.** That would duplicate the 5-platform build setup (Nix, LLVM, vcpkg) already in `native.yml`.
- **Bundle libcurl and zlib on macOS and Linux too.** The system copies are always present on macOS and nearly always on Linux. Bundling adds TLS libraries that we would then have to patch for security fixes.
- **Package managers (Homebrew, vcpkg, a Rust `-sys` crate) and switching the Python wheels to these archives.** They need these archives first, so they are follow-ups.

# Run Wvlet queries from Python, with working wheels

## Goals

- `pip install wvlet` installs a working native library on every supported platform, and a release can't publish a wheel without one.
- Each wheel carries only its own platform's library, built from the release tag.
- Python users run Wvlet queries in-process on the Wvlet engine, not only compile them to SQL, like the JVM and C APIs (#3016, #3020).

## Background

- PyPI's newest version is 2026.3.0, with only a 10 KB macOS wheel: an empty placeholder instead of the library. v2026.12.0 published nothing, because its wheel tests failed on Python 3.9 (since dropped).
- `python-publish.yml`:
  - takes the newest nightly `wvc-lib` artifact from main, not the tag's build.
  - writes an empty placeholder file when a library is missing.
  - builds one wheel holding all 5 libraries and copies it under 5 platform tags. The sdist carries them too (`MANIFEST.in`).
- Libraries from before #3025 don't load outside Nix (Linux needs glibc 2.38; macOS links `/nix/store` paths). The raw macOS library in `wvc-lib` still links `/nix/store` paths; only the release package fixes them.
- The SDK's loader swallows load errors, the tests skip when the library is missing, and CI runs them from the source tree, which has no library. So a broken wheel passes CI.
- #3025 attaches smoke-tested `libwvlet-<version>-<platform>` packages and `SHA256SUMS` to every release (from `native.yml` on the tag), and keeps them as `verified-<platform>` artifacts (7 days) on every full run.

## Design

Lane: Standard. It changes release packaging and PyPI publishing, an always-gate area.

- User flow: `pip install wvlet` picks the wheel for the user's platform, and `wvlet.compile(...)` works with no other setup.
  - On a platform without a wheel (glibc < 2.35, musl, Intel macOS, macOS < 14), pip falls back to the sdist, which has no library. It reports that the native library is unavailable for this platform.
  - When a library is present but can't load (for example, libcurl is missing), the error says why.
- One wheel per platform with only that platform's library. On Windows the wheel also includes every DLL in the package's `lib/`.
  - `manylinux_2_35_x86_64` and `manylinux_2_35_aarch64` (needs the system's libcurl and zlib).
  - `macosx_14_0_arm64`.
  - `win_amd64` and `win_arm64`.
- The sdist is built from a clean tree, with no libraries.
- Trigger: `python-publish.yml` runs when `native.yml` completes (`workflow_run`), not on the tag push.
  - For a tag run, it publishes only when the release has all 5 packages and `SHA256SUMS`, and the checksums match.
  - Recovery is one step: re-run `native.yml`'s failed jobs. Its completion starts the Python publish again. PyPI never overwrites a version, and `skip-existing` lets a repeat run continue.
- Other runs (labeled PRs, weekly, dispatch) take the `verified-*` artifacts of the newest full `native.yml` run on main that has them. If there are none (for example, after a week without a passing nightly), the run fails. That's intended.
- Wheel tests install each platform's wheel on a plain runner and run outside the source tree. Loading the library is required, not skipped. Windows ARM64 joins the test matrix.
- Engine API, a thin `ctypes` wrapper over `wvlet_engine_open` / `query_json` / `close`. Like the other bindings, it has no table-registration call: data is managed with Wvlet statements.

  ```python
  with wvlet.connect(base_dir="data") as conn:
      conn.query("model nation = { from 'nation.parquet' }")
      r = conn.query("from nation | agg _.count as n")
      r.columns  # [('n', 'long')]; r.rows == [(25,)]; r.to_dicts() == [{'n': 25}]
  ```

  - A connection is one engine session: its definitions stay visible to later queries. Close it, or use `with`.
  - Values come back as the JSON response carries them: ints, floats, `str`, and `None`. Decimals, dates, and timestamps are strings, so no precision is lost.
  - A failed query raises `wvlet.QueryError` with the status code, message, and line and column.
  - The engine handle is guarded by a lock, so threads can share a connection; calls run one at a time.
  - DB-API 2.0, pandas, and Arrow output are follow-ups.
  - Wheel tests run engine queries over the TPC-H Parquet files, so every published wheel is checked end to end.
- Cleanup: nothing else uses the merged `wvc-lib` artifact (97 MB per nightly, kept 90 days) or its per-platform pieces, so drop them.
- Docs: the Python bindings page lists platforms and requirements; `design/releasing.md` drops the "dispatch native.yml before tagging" step and documents the new flow and recovery.

## Alternatives and Why Not?

- **Poll for the release packages from a tag-triggered run.** Needs a timeout, and a re-run of `native.yml` wouldn't restart it.
- **Call the Python workflow from `native.yml` (reusable workflow).** PyPI trusted publishing doesn't support reusable workflows well; `workflow_run` keeps `python-publish.yml` top-level.
- **Keep one wheel with every library.** About 70 MB compressed, so every user downloads 5 platforms' libraries, and it's close to PyPI's 100 MB file limit.
- **Repair the wheels with auditwheel and delocate.** That would bundle libcurl and OpenSSL into every wheel, and we'd then have to ship their security fixes ourselves.

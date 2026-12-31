# Release

Wvlet follows `(year).(milestone month).(patch)` versioning scheme, e.g., 2024.9.0, 2024.12.0, ...
See [#170](https://github.com/wvlet/wvlet/issues/170) for the rationale. 

To create a new release, build the native libraries of `main` once, and tag that commit when all five packages passed. A tag whose native build fails can't publish the Python wheels.

```bash
git switch main
git pull --ff-only
gh workflow run native.yml --ref main
# After the run has passed:
./project/release.rb
```

The script pushes only a new git tag, and GitHub Actions creates the release note and the archives. It stops if your `main` has commits that `origin/main` lacks. If `origin/main` has moved on meanwhile, it asks before it releases the older commit that you checked.

After the release, remove the notes that call its features unreleased. Run this on a branch of `main`, check the marks that it lists, and open a pull request to `main`:

```bash
git fetch --tags
node website/scripts/unreleased-marks.mjs --fix
```

The tag sets the version of every artifact: the npm packages and the VS Code extension take it from the tag, so a release needs no version-bump commit. A tag with a suffix, such as `v2026.12.1-rc1`, starts no release. To publish a pre-release of the VS Code extension, run the VS Code workflow by hand from the Actions tab with `version` set to `2026.12.1-rc1` and `publish` on. See [releasing](https://github.com/wvlet/wvlet/blob/main/design/releasing.md#unified-release-cycle) for the extension's CHANGELOG and the out-of-band publish.

The same tag also publishes the Scala library modules (`org.wvlet.lang:wvlet-runner_3` and its dependencies) to https://repo.wvlet.org/maven2. To check the Maven artifacts without uploading them, run the Release workflow by hand from the Actions tab with `dry_run` (the default) and download the attached `sona-staging` artifact. See [releasing](https://github.com/wvlet/wvlet/blob/main/design/releasing.md#maven-artifacts) for the rules.

The release workflow also opens a pull request that updates the Homebrew formula in https://github.com/wvlet/homebrew-wvlet

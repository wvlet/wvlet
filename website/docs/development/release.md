# Release

Wvlet follows `(year).(milestone month).(patch)` versioning scheme, e.g., 2024.9.0, 2024.12.0, ...
See [#170](https://github.com/wvlet/wvlet/issues/170) for the rationale. 

To create a new release, run `./project/release.rb` script at the main branch:
```bash
$ git checkout main
$ ./project/release.rb
```

This will add a new git tag, and GitHub Action will create a new release note and tar.gz archive automatically.

The tag sets the version of every artifact: the npm packages and the VS Code extension take it from the tag, so a release needs no version-bump commit. A suffixed tag such as `v2026.12.1-rc1` publishes the VS Code extension as a Marketplace pre-release. See [releasing](https://github.com/wvlet/wvlet/blob/main/design/releasing.md#unified-release-cycle) for the extension's CHANGELOG and the out-of-band publish.

The same tag also publishes the Scala library modules (`org.wvlet.lang:wvlet-runner_3` and its dependencies) to https://repo.wvlet.org/maven2. To check the Maven artifacts without uploading them, run the Release workflow by hand from the Actions tab with `dry_run` (the default) and download the attached `sona-staging` artifact. See [releasing](https://github.com/wvlet/wvlet/blob/main/design/releasing.md#maven-artifacts) for the rules.

After releasing a new version and if it's stable enough, you can also distribute the release for Homebrew: https://github.com/wvlet/homebrew-wvlet

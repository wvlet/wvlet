# VS Code extension version from the release tag

## Goals

- A `vX.Y.Z` tag alone publishes the VS Code extension at `X.Y.Z`, with no version-bump PR (v2026.12.0 needed #2775 just to bump `vscode-wvlet/package.json` and the CHANGELOG).
- Keep the existing release rules: suffixed tags publish Marketplace pre-releases, versions already on the Marketplace are skipped, the vsix smoke tests gate publishing, and an out-of-band dispatch can still publish.

## Background

- `.github/workflows/vscode-extension.yml` reads the version from `vscode-wvlet/package.json` and fails when the tag differs. The check stops a stale package.json from being published under a new tag.
- The npm packages already take their version from the tag (`pnpm version $VERSION --no-git-tag-version` in `npm-publish.yml`); their dispatch takes a required `version` input. Scala artifacts take it from the git tag via sbt.
- `vsce publish` today repackages the extension, so the published vsix is a fresh build, not the one the smoke tests ran on. vsce refuses `publish --pre-release --packagePath` unless the vsix was packaged with `--pre-release`.
- The website reads the current Wvlet release from `vscode-wvlet/package.json` (`website/docusaurus.config.ts:9`, JSON-LD `softwareVersion` and llms.txt), relying on the bump commit. GitHub Pages deploys only from main.
- The Marketplace accepts only `major.minor.patch`, so a `-rc1` tag already publishes the base number as a pre-release.
- The dispatch path decides pre-release by `patch != 0`, a rule from the old independent extension cycle (`vscode-wvlet/BUILD.md`). It conflicts with tags, where `2026.12.1` is a stable patch release.
- `vscode-wvlet/CHANGELOG.md` ships inside the vsix and shows on the Marketplace page; it already has an `## [Unreleased]` section.

## Design

Lane: **Standard** — changes the release/packaging workflow (always-gate area).

User flow (maintainer):

- Run `./project/release.rb` on main as today; it pushes the tag. No PR beforehand.
- The VS Code workflow sets the extension version from the tag, packages, smoke-tests, and publishes that same vsix. The run log prints the release plan (version, stable or pre-release, publish or skip).
- Re-running the tag pipeline is still safe (already-published versions are skipped).

Decisions:

- One version step, before packaging, sets `package.json`'s version in the CI checkout (not committed): tag `vX.Y.Z[-suffix]` → `X.Y.Z`; a suffix → pre-release. A malformed tag fails the job.
- The same step decides stable or pre-release before packaging; pre-releases are packaged with `--pre-release`, and the smoke-tested vsix is published with `vsce publish --packagePath`, so the gated artifact is exactly what ships.
- Dispatch: add a `version` input, like `npm-publish.yml`. `publish=true` with an empty `version` fails the job; otherwise it uses the tag rules (suffix → pre-release); drop the `patch != 0` rule. Without `version`, a dispatch builds package.json's version and cannot publish.
- A dispatch with `version` and `publish=false` prints the full release plan, including the Marketplace check, without publishing — this is the dry run used to validate this PR.
- CHANGELOG: not gated. Contributors add entries under `## [Unreleased]`; the version step renames that heading to `## [X.Y.Z] - <date>` in the packaged copy (and drops it when empty). Released entries then need moving under a dated heading in the repo, or the next release relabels them; see the open question on the card.
- `vscode-wvlet/package.json`'s committed version stays as the last release and only matters for local builds; docs say CI overrides it.
- Website: read the release version from the latest stable `v*` tag at build time (the website job already checks out full history), falling back to package.json; drop package.json from the website's path trigger. The site picks up a new release on its next main deploy.
- Docs: `design/releasing.md` (Unified release cycle), `website/docs/development/release.md`, the AGENTS.md Releasing row, and the stale Versioning section of `vscode-wvlet/BUILD.md`. `project/release.rb` needs no change.
- Validation: run the version step locally against sample tags, and dispatch dry runs on the branch with a stable and an `-rc` version.

## Alternatives and Why Not?

- Keep the check but have `release.rb` commit the bump: still a commit on main per release, and main requires PRs.
- Derive the version from `git describe` instead of the tag ref: same result on tags, but surprising on branch dispatches.
- Map `-rcN` to a distinct Marketplace number (e.g. odd patch): changes the numbering scheme; out of scope. Known limitation stays: after `vX.Y.Z-rc1` publishes `X.Y.Z` as a pre-release, the stable `vX.Y.Z` is skipped as already published.

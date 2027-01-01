# VS Code Extension for Wvlet

This directory contains the VS Code extension for Wvlet language support.

## Features

- Syntax highlighting for `.wv` files
- Language configuration with bracket matching and auto-closing
- Comment toggling support
- Support for all Wvlet keywords, operators, and syntax

## Development

1. Install dependencies from the repo root: `pnpm install`
2. Make changes to language files
3. Check the types: `pnpm --filter wvlet run lint`, after `./sbt "sdkJs/fastLinkJS; vscodeRunner/fastLinkJS"` has built the bundles that the sources import
4. Test: Press `F5` in VS Code to launch a new window with the extension
5. Package: `pnpm --filter wvlet run package`

## Files

- `package.json` - Extension manifest and metadata
- `language-configuration.json` - Language configuration (brackets, comments, etc.)
- `syntaxes/wvlet.tmLanguage.json` - TextMate grammar for syntax highlighting

The files of `spec/basic/` are valid queries to try the highlighting on.

## Keeping highlighting in sync

The TextMate grammar was converted from the playground's former Monaco grammar. The web editors now color Wvlet with `wvlet-ui/src/main/scala/wvlet/lang/ui/component/editor/WvletSyntax.scala`; add new keywords to both.

## Versioning and releases

The extension shares Wvlet's `YYYY.(milestone month).(patch)` version and is released with it: pushing a release tag `vX.Y.Z` publishes the extension at `X.Y.Z`. A tag with a suffix starts nothing: a pre-release comes from running the "VS Code" workflow by hand with a suffixed version such as `X.Y.Z-rc1` and `publish`. CI sets the version from the tag, so `package.json`'s `version` is not bumped per release and only names local builds. Add changelog entries under `## [Unreleased]` in `CHANGELOG.md`. See [releasing](../design/releasing.md#unified-release-cycle) for the rules and the out-of-band dispatch.

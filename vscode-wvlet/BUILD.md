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
3. Test: Press `F5` in VS Code to launch a new window with the extension
4. Package: `pnpm --filter wvlet run package`

## Files

- `package.json` - Extension manifest and metadata
- `language-configuration.json` - Language configuration (brackets, comments, etc.)
- `syntaxes/wvlet.tmLanguage.json` - TextMate grammar for syntax highlighting
- `test.wv` - Sample Wvlet file for testing

## Building from Monaco Editor

This extension was created by converting the Monaco Editor language definition from:
- `wvlet-ui/src/main/scala/wvlet/lang/ui/component/monaco/WvletLanguage.ts`

The conversion process involved:
1. Converting Monaco's IMonarchLanguage to TextMate grammar format
2. Adapting language configuration for VS Code
3. Setting up proper file associations and scope names

## Versioning and releases

The extension shares Wvlet's `YYYY.(milestone month).(patch)` version and is released with it: pushing a release tag `vX.Y.Z` publishes the extension at `X.Y.Z`, and a suffixed tag such as `vX.Y.Z-rc1` publishes `X.Y.Z` as a Marketplace pre-release. CI sets the version from the tag, so `package.json`'s `version` is not bumped per release and only names local builds. Add changelog entries under `## [Unreleased]` in `CHANGELOG.md`. See [releasing](../design/releasing.md#unified-release-cycle) for the rules and the out-of-band dispatch.

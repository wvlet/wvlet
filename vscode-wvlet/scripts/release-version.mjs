// Sets the extension's release version from a release tag or version string before packaging, so
// that a release needs no version-bump commit. Writes package.json's version and stamps the
// CHANGELOG's [Unreleased] heading with the version, in the working copy only.
//
// The Marketplace accepts only major.minor.patch: a suffixed version (v2026.4.0-rc1) is
// published as the base number (2026.4.0) and marked as a pre-release.
//
// Usage: node scripts/release-version.mjs <vX.Y.Z[-suffix] | X.Y.Z[-suffix]> [extension dir]
// Prints version and type (stable or pre-release), and appends them to $GITHUB_OUTPUT when set.

import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const input = (process.argv[2] ?? '').trim();
const dir = process.argv[3] ?? join(import.meta.dirname, '..');

const m = /^v?(\d+\.\d+\.\d+)(-[0-9A-Za-z][0-9A-Za-z.-]*)?$/.exec(input);
if (!m) {
  console.error(`::error::'${input}' is not a release version: use vX.Y.Z or vX.Y.Z-<suffix>`);
  process.exit(1);
}
const version = m[1];
const type = m[2] ? 'pre-release' : 'stable';

const packagePath = join(dir, 'package.json');
const pkg = JSON.parse(readFileSync(packagePath, 'utf8'));
pkg.version = version;
writeFileSync(packagePath, `${JSON.stringify(pkg, null, 2)}\n`);

// Entries added under [Unreleased] ship under this version's heading; an empty section is dropped
// so that the Marketplace doesn't show an empty heading.
const changelogPath = join(dir, 'CHANGELOG.md');
const changelog = readFileSync(changelogPath, 'utf8');
const unreleased = /^## \[Unreleased\][^\n]*\n([\s\S]*?)(?=^## |(?![\s\S]))/m;
const section = unreleased.exec(changelog);
if (section) {
  const date = new Date().toISOString().slice(0, 10);
  const stamped =
    section[1].trim() === ''
      ? ''
      : `## [${version}] - ${date}\n${section[1]}`;
  writeFileSync(changelogPath, changelog.replace(unreleased, () => stamped));
}

console.log(`version=${version}`);
console.log(`type=${type}`);
if (process.env.GITHUB_OUTPUT) {
  appendFileSync(process.env.GITHUB_OUTPUT, `version=${version}\ntype=${type}\n`);
}

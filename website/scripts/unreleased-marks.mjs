#!/usr/bin/env node
// Finds the "Not released yet" marks of the docs that a release has made old.
// See design/releasing.md#marks-of-unreleased-features
//
//   node website/scripts/unreleased-marks.mjs            list the marks, and fail on old or broken ones
//   node website/scripts/unreleased-marks.mjs --fix      remove the marks of what is released
//   node website/scripts/unreleased-marks.mjs --format   fail only on broken marks
import {execFileSync} from 'node:child_process';
import {readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

const MARK = /\*Not released yet: newer than (\d+\.\d+\.\d+)(?: \((?:(?!Not released yet).)*?\))?\.\*/g;
const PAGES = ['README.md', 'website/docs'];

/** Compares two versions such as 2026.12.3 by their numbers. */
export function compareVersions(a, b) {
  const [x, y] = [a, b].map((v) => v.split('.').map(Number));
  const i = x.findIndex((n, k) => n !== y[k]);
  return i < 0 ? 0 : x[i] - y[i];
}

/**
 * The marks of a page, and the places that look like a mark but can't be read as one. `place` is
 * what a mark belongs to: its line, with the text above if the line has nothing else, since the
 * marks of two sections are the same.
 */
export function marksOf(text) {
  const marks = [];
  const broken = [];
  let above = '';
  text.split('\n').forEach((line, i) => {
    const place = line.replace(MARK, '').trim() === '' ? `${above}\n${line}` : line;
    if (line.trim() !== '') above = line;
    const found = [...line.matchAll(MARK)];
    found.forEach((m) => marks.push({line: i + 1, text: m[0], version: m[1], place}));
    // The explanation on the installation page has the words without the colon
    if (/not released yet\s*:/i.test(line.replace(MARK, ''))) broken.push({line: i + 1, source: line});
  });
  return {marks, broken};
}

/** The line without a mark, or null if the mark was all of it. */
function withoutMark(line, mark) {
  const at = line.indexOf(mark);
  const rest = line.slice(0, at).replace(/ $/, '') + line.slice(at + mark.length);
  return rest.trim() === '' ? null : rest;
}

/** Removes the given marks from a page, with the empty line after a mark that was a paragraph. */
export function removeMarks(text, marks) {
  const lines = text.split('\n');
  for (const {line, text: mark} of [...marks].reverse()) {
    const rest = withoutMark(lines[line - 1], mark);
    if (rest === null) lines.splice(line - 1, lines[line]?.trim() === '' ? 2 : 1);
    else lines[line - 1] = rest;
  }
  return lines.join('\n');
}

/**
 * What to do about a mark when `latest` is the newest release: `current` marks name it, `released`
 * ones are in the same place of the page that was released, and the others were added or edited
 * after it, so only a person can tell.
 */
export function stateOf(mark, latest, releasedPage) {
  const order = compareVersions(mark.version, latest);
  if (order === 0) return 'current';
  if (order > 0) return 'unknown';
  return marksOf(releasedPage).marks.some((m) => m.place === mark.place) ? 'released' : 'check';
}

function main(args) {
  const unknown = args.filter((a) => !['--fix', '--format'].includes(a));
  if (unknown.length > 0) throw new Error(`Unknown option: ${unknown.join(' ')}`);
  const git = (...a) => execFileSync('git', a, {encoding: 'utf8', maxBuffer: 1 << 28, stdio: ['ignore', 'pipe', 'ignore']});
  const root = git('rev-parse', '--show-toplevel').trim();
  const inRoot = (...a) => git('-C', root, ...a);
  const pages = inRoot('ls-files', '-z', '--', ...PAGES).split('\0').filter((f) => /\.mdx?$/.test(f));
  const read = pages.map((file) => ({file, text: readFileSync(join(root, file), 'utf8')}));
  const problems = [];
  const say = (file, line, message) => problems.push(`${file}:${line}: ${message}`);

  for (const {file, text} of read) {
    for (const b of marksOf(text).broken) {
      say(file, b.line, 'write the mark as *Not released yet: newer than <version>.* or *Not released yet: newer than <version> (<what>).*');
    }
  }
  if (!args.includes('--format')) {
    const releases = inRoot('tag', '--list', 'v*').split('\n').filter((t) => /^v\d+\.\d+\.\d+$/.test(t)).map((t) => t.slice(1));
    if (releases.length === 0) throw new Error('No release tag found. Run git fetch --tags');
    const latest = releases.sort(compareVersions).at(-1);
    let current = 0;
    for (const {file, text} of read) {
      const {marks} = marksOf(text);
      if (marks.length === 0) continue;
      let releasedPage = '';
      try {
        releasedPage = inRoot('show', `v${latest}:${file}`);
      } catch {
        // The release doesn't have the page
      }
      const by = Object.groupBy(marks, (m) => stateOf(m, latest, releasedPage));
      current += by.current?.length ?? 0;
      if (by.released && args.includes('--fix')) {
        writeFileSync(join(root, file), removeMarks(text, by.released));
        console.log(`${file}: removed ${by.released.length}`);
      } else {
        by.released?.forEach((m) => say(file, m.line, `${latest} has this: remove the mark`));
      }
      by.check?.forEach((m) => say(file, m.line, `added or edited after ${latest}: remove the mark if ${latest} has the feature, or else name ${latest} in it`));
      by.unknown?.forEach((m) => say(file, m.line, `there is no release ${m.version}. The newest is ${latest}`));
    }
    console.log(`${current} mark(s) name the newest release, ${latest}`);
  }
  problems.forEach((p) => console.error(p));
  return problems.length > 0 ? 1 : 0;
}

if (process.argv[1] === import.meta.filename) process.exitCode = main(process.argv.slice(2));

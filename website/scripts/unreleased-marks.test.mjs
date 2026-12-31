import assert from 'node:assert/strict';
import {execFileSync, spawnSync} from 'node:child_process';
import {mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {test} from 'node:test';
import {compareVersions, marksOf} from './unreleased-marks.mjs';

const script = join(import.meta.dirname, 'unreleased-marks.mjs');
const mark = (version, what) => `*Not released yet: newer than ${version}${what ? ` (${what})` : ''}.*`;

/** Runs the body with a git repository that has one page and commands to change, tag, and check it. */
function withPage(body) {
  const dir = mkdtempSync(join(tmpdir(), 'unreleased-marks-'));
  const page = join(dir, 'website/docs/page.md');
  const git = (...args) =>
    execFileSync('git', ['-C', dir, '-c', 'user.name=t', '-c', 'user.email=t@example.com', '-c', 'commit.gpgsign=false', '-c', 'tag.gpgsign=false', '-c', 'core.hooksPath=/dev/null', ...args]);
  try {
    mkdirSync(join(dir, 'website/docs'), {recursive: true});
    git('init', '-q');
    body({
      write: (...lines) => {
        writeFileSync(page, lines.join('\n'));
        git('add', '-A');
        git('commit', '-q', '--allow-empty', '-m', 'edit');
      },
      release: (tag) => git('tag', tag),
      read: () => readFileSync(page, 'utf8').split('\n'),
      check: (...args) => {
        const r = spawnSync(process.execPath, [script, ...args], {cwd: dir, encoding: 'utf8'});
        return {status: r.status, errors: r.stderr.trim().split('\n').filter(Boolean)};
      },
    });
  } finally {
    rmSync(dir, {recursive: true, force: true});
  }
}

test('versions compare by number', () => {
  assert.ok(compareVersions('2026.12.10', '2026.12.9') > 0);
  assert.ok(compareVersions('2027.1.0', '2026.12.9') > 0);
  assert.equal(compareVersions('2026.12.3', '2026.12.3'), 0);
});

test('a line can have several marks, with parentheses and code in them', () => {
  const what = '`f(x)` (preview); in 1.0.0, `a.*`';
  const {marks, broken} = marksOf(`a ${mark('1.0.0', what)} b ${mark('1.0.0')} c`);
  assert.deepEqual(marks.map((m) => m.text), [mark('1.0.0', what), mark('1.0.0')]);
  assert.deepEqual(broken, []);
});

test('marks of the newest release pass', () => {
  withPage(({write, release, check}) => {
    write('# Page');
    release('v1.0.0');
    write('# Page', '', mark('1.0.0'));
    // Neither a pre-release nor another tag is a release
    release('v1.1.0-rc1');
    release('other');
    assert.deepEqual(check(), {status: 0, errors: []});
  });
});

test('a release makes the marks that it contains old, and --fix removes only them', () => {
  withPage(({write, release, read, check}) => {
    write('# Page');
    release('v1.0.0');
    const table = ['| Option | Meaning |', '| --- | --- |'];
    write('# Page', '', mark('1.0.0'), '', 'Text.', '', ...table, `| a | A ${mark('1.0.0', '`a`')} |`, '', `- One. ${mark('1.0.0')} Two.`);
    release('v1.0.10');
    write(...read(), '', `Later. ${mark('1.0.0')}`, '', `New. ${mark('1.0.10')}`);

    const {status, errors} = check();
    assert.equal(status, 1);
    assert.equal(errors.length, 4);
    assert.deepEqual(errors.filter((e) => e.includes('has this')).map((e) => e.split(':')[1]), ['3', '9', '11']);
    assert.match(errors[3], /page\.md:13: added or edited after 1\.0\.10/);

    // The mark added after the release stays for a person to decide, so --fix still fails
    assert.equal(check('--fix').status, 1);
    assert.deepEqual(read(), [
      '# Page', '', 'Text.', '', ...table, '| a | A |', '', '- One. Two.', '', `Later. ${mark('1.0.0')}`, '', `New. ${mark('1.0.10')}`,
    ]);
  });
});

test('the mark of a section added after the release stays, though another section has the same one', () => {
  withPage(({write, release, read, check}) => {
    const old = ['# Page', '', '## Old', '', mark('1.0.0'), '', 'Text.'];
    write(...old);
    release('v1.0.0');
    release('v1.0.1');
    write(...old, '', '## New', '', mark('1.0.0'), '', 'More.');
    assert.equal(check('--fix').status, 1);
    assert.deepEqual(read(), ['# Page', '', '## Old', '', 'Text.', '', '## New', '', mark('1.0.0'), '', 'More.']);
  });
});

test('a broken mark or an unknown release fails, and an old mark passes --format', () => {
  withPage(({write, release, check}) => {
    write(mark('1.0.0'));
    release('v1.1.0');
    assert.equal(check('--format').status, 0);
    write('*Not released yet: after 1.1.0.*', mark('1.1.1'), 'A note that starts with *Not released yet* names it.');
    assert.equal(check('--format').errors.length, 1);
    assert.equal(check().errors.length, 2);
  });
});

test('no release tag is an error, not a pass', () => {
  withPage(({write, check}) => {
    write(mark('1.0.0'));
    assert.notEqual(check().status, 0);
  });
});

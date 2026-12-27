// Installs the packed @wvlet/wvlet in an empty folder, as users do, and compiles a query with it in
// Node.js and in browser bundles.
//
// The tests in tests/ can't find a missing dependency: there, Node.js also resolves the packages
// installed for the rest of this repository.
//
// Run it after the Scala.js bundle and dist/ are built: pnpm run test:package

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';
import * as esbuild from 'esbuild';
import * as vite from 'vite';

const pkgDir = join(dirname(fileURLToPath(import.meta.url)), '..');
const dir = mkdtempSync(join(tmpdir(), 'wvlet-sdk-'));

// npm is a .cmd file on Windows, which needs a shell
const npm = (args, cwd) =>
  execFileSync('npm', args, { cwd, encoding: 'utf8', shell: process.platform === 'win32' });

function check(name, sql) {
  if (!/select a, b/i.test(sql)) {
    throw new Error(`${name}: unexpected SQL: ${sql}`);
  }
  console.log(`${name}: ok`);
}

// A browser has no process, require, or Buffer
function runInBrowserLikeContext(code) {
  const globals = { console, crypto, TextDecoder, TextEncoder, URL, setTimeout, clearTimeout };
  return runInNewContext(`${code};\nglobalThis.sql`, globals);
}

try {
  npm(['pack', '--silent', '--ignore-scripts', '--pack-destination', dir], pkgDir);
  const tarball = readdirSync(dir).find((f) => f.endsWith('.tgz'));
  writeFileSync(join(dir, 'package.json'), '{"private": true, "type": "module"}');
  npm(['install', '--no-audit', '--no-fund', `./${tarball}`], dir);

  const query = `import { compile } from '@wvlet/wvlet';\nconst sql = compile('from x select a, b');\n`;
  writeFileSync(join(dir, 'node.js'), `${query}console.log(sql);`);
  check('Node.js', execFileSync(process.execPath, ['node.js'], { cwd: dir, encoding: 'utf8' }));

  const entry = join(dir, 'browser.js');
  writeFileSync(entry, `${query}globalThis.sql = sql;`);

  const esbuildOut = join(dir, 'esbuild.js');
  await esbuild.build({
    entryPoints: [entry],
    outfile: esbuildOut,
    bundle: true,
    platform: 'browser',
    format: 'iife',
    logLevel: 'error',
  });
  check('esbuild bundle', runInBrowserLikeContext(readFileSync(esbuildOut, 'utf8')));

  await vite.build({
    root: dir,
    configFile: false,
    logLevel: 'error',
    build: {
      // As the playground does: Vite's default minifier breaks java.time.Instant
      minify: 'esbuild',
      outDir: 'vite',
      rollupOptions: { input: entry, output: { format: 'iife', entryFileNames: 'main.js' } },
    },
  });
  check('Vite bundle', runInBrowserLikeContext(readFileSync(join(dir, 'vite/main.js'), 'utf8')));
} finally {
  rmSync(dir, { recursive: true, force: true });
}

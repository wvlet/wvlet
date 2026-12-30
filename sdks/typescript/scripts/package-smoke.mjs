// Installs the packed @wvlet/wvlet in an empty folder, as users do, compiles a query with it in
// Node.js and in browser bundles, and runs a typed program on its engine.
//
// The tests in tests/ can't find a missing dependency: there, Node.js also resolves the packages
// installed for the rest of this repository.
//
// Run it after the Scala.js bundles and dist/ are built: pnpm run test:package

import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';
import * as esbuild from 'esbuild';
import * as vite from 'vite';

const require = createRequire(import.meta.url);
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

// The name of a class that only the engine has. Strings survive minifiers
const engineMarker = 'wvlet.lang.embedded.WvletEmbed';

function checkWithoutEngine(name, code) {
  if (code.includes(engineMarker)) {
    throw new Error(`${name} contains the engine`);
  }
}

// Saves a table in a database folder, and reads it back
const engineProgram = `import { open, type QueryResult } from '@wvlet/wvlet/engine';

const db = await open({ baseDir: 'data' });
await db.query("create database 'mydb' if not exists");
await db.query('use mydb');
if (process.argv[2] === 'save') {
  await db.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits");
}
const r: QueryResult<{ id: number; name: string }> = await db.query('from fruits where id > 1');
const name: string = r.rows[0].name;
for await (const row of db.query<{ id: number }>('from fruits where id > 1')) {
  const id: number = row.id;
  if (id !== 2) throw new Error('unexpected id: ' + id);
}
console.log(name);
await db.close();
`;

// A browser has no process, require, or Buffer
function runInBrowserLikeContext(code) {
  const globals = { console, crypto, TextDecoder, TextEncoder, URL, setTimeout, clearTimeout };
  return runInNewContext(`${code};\nglobalThis.sql`, globals);
}

try {
  npm(['pack', '--silent', '--ignore-scripts', '--pack-destination', dir], pkgDir);
  const tarball = readdirSync(dir).find((f) => f.endsWith('.tgz'));
  console.log(`package size: ${(statSync(join(dir, tarball)).size / 1e6).toFixed(1)} MB`);
  writeFileSync(join(dir, 'package.json'), '{"private": true, "type": "module"}');
  npm(['install', '--no-audit', '--no-fund', `./${tarball}`], dir);

  const query = `import { compile } from '@wvlet/wvlet';\nconst sql = compile('from x select a, b');\n`;
  writeFileSync(join(dir, 'node.js'), `${query}console.log(sql);`);
  check('Node.js', execFileSync(process.execPath, ['node.js'], { cwd: dir, encoding: 'utf8' }));

  const installed = join(dir, 'node_modules/@wvlet/wvlet');
  if (!readFileSync(join(installed, 'dist/worker.js'), 'utf8').includes(engineMarker)) {
    throw new Error(`dist/worker.js does not contain ${engineMarker}`);
  }
  checkWithoutEngine('lib/main.js', readFileSync(join(installed, 'lib/main.js'), 'utf8'));
  mkdirSync(join(dir, 'data'));
  writeFileSync(join(dir, 'engine.ts'), engineProgram);
  const nodeTypes = dirname(require.resolve('@types/node/package.json'));
  for (const [module, moduleResolution] of [['nodenext', 'nodenext'], ['esnext', 'bundler']]) {
    execFileSync(
      process.execPath,
      [
        join(dirname(require.resolve('typescript/package.json')), 'bin/tsc'),
        ...['--strict', '--target', 'es2022', '--outDir', 'out', '--rootDir', '.'],
        ...['--module', module, '--moduleResolution', moduleResolution],
        ...['--typeRoots', dirname(nodeTypes), '--types', 'node', 'engine.ts'],
      ],
      { cwd: dir, stdio: ['ignore', 'inherit', 'inherit'] }
    );
  }
  // The second process reads the table that the first one saved
  for (const step of ['save', 'read']) {
    const out = execFileSync(process.execPath, ['out/engine.js', step], { cwd: dir, encoding: 'utf8' });
    if (out !== 'banana\n') {
      throw new Error(`engine (${step}): unexpected output: ${out}`);
    }
    console.log(`engine (${step}): ok`);
  }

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
  checkWithoutEngine('esbuild bundle', readFileSync(esbuildOut, 'utf8'));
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
  checkWithoutEngine('Vite bundle', readFileSync(join(dir, 'vite/main.js'), 'utf8'));
  check('Vite bundle', runInBrowserLikeContext(readFileSync(join(dir, 'vite/main.js'), 'utf8')));
} finally {
  rmSync(dir, { recursive: true, force: true });
}

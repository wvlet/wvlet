// Bundles the worker thread and the Scala.js engine into one minified file, dist/worker.js, over the
// one tsc wrote. The linked bundle is about three times larger, and isn't published.

import { existsSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as esbuild from 'esbuild';

const pkgDir = join(dirname(fileURLToPath(import.meta.url)), '..');
if (!existsSync(join(pkgDir, 'lib-engine/main.js'))) {
  console.error('lib-engine/main.js is missing. Build it first: pnpm run build:scalajs');
  process.exit(1);
}
await esbuild.build({
  entryPoints: [join(pkgDir, 'src/worker.ts')],
  outfile: join(pkgDir, 'dist/worker.js'),
  allowOverwrite: true,
  bundle: true,
  minify: true,
  platform: 'node',
  format: 'esm',
  target: 'node22',
  logLevel: 'error',
});
for (const f of ['worker.js.map', 'worker.d.ts', 'worker.d.ts.map']) {
  rmSync(join(pkgDir, 'dist', f), { force: true });
}

// Smoke test for the packaged extension's query runner: forks the packaged process as the extension
// does, and runs queries on the engine, so that a bundle that can't load or read files fails the
// build instead of shipping.
//
// Usage: node scripts/runner-smoke.mjs <path/to/out/runner.js>

import { fork } from 'node:child_process';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const runnerPath = process.argv[2];
if (!runnerPath) {
  console.error('usage: node scripts/runner-smoke.mjs <path/to/runner.js>');
  process.exit(2);
}

const dir = mkdtempSync(join(tmpdir(), 'wvlet-runner-smoke-'));
writeFileSync(join(dir, 'data.csv'), 'id,name\n1,apple\n2,banana\n');
writeFileSync(join(dir, 'models.wv'), 'model m = {\n  select 41 + 1 as answer\n}\n');

const runner = fork(runnerPath, [], { execArgv: [] });
let finished = false;
runner.on('exit', (code) => {
  if (!finished) {
    console.error(`the runner exited unexpectedly (code ${code})`);
    process.exit(1);
  }
});
const timeout = setTimeout(() => {
  console.error('runner smoke test timed out after 60s');
  finished = true;
  runner.kill('SIGKILL');
  process.exit(1);
}, 60_000);

let nextId = 1;
function run(text, line = 0) {
  const id = nextId++;
  return new Promise((resolve) => {
    const listener = (m) => {
      if (m.id === id) {
        runner.off('message', listener);
        resolve(m.response);
      }
    };
    runner.on('message', listener);
    runner.send({
      type: 'run',
      id,
      text,
      path: join(dir, 'query.wv'),
      baseDir: dir,
      hasWorkspace: true,
      line,
      column: 1,
      maxRows: 10,
    });
  });
}

const failures = [];
function check(name, condition, detail) {
  if (condition) {
    console.log(`ok: ${name}`);
  } else {
    failures.push(name);
    console.error(`FAIL: ${name} — ${JSON.stringify(detail)}`);
  }
}
const cell = (r) => r.outputs[0]?.rows?.[0]?.[0];

const csv = await run("from 'data.csv'\nwhere id = 2\nselect name");
check('a query reads a file of the workspace', cell(csv) === 'banana', csv);

const model = await run('from m');
check('a query uses a model of another file', cell(model) === '42', model);

await run('select 7 as a\nsave to saved');
const saved = await run('from saved');
check('a saved table stays for the next run', cell(saved) === '7', saved);

const parquet = await run("from 'data.csv'\nsave to 'out.parquet'");
const read = await run("from 'out.parquet'\nselect _.count as n");
check('a query writes and reads Parquet', cell(read) === '2', [parquet, read]);

const one = await run('from [[1]] as t(a)\n\nfrom [[2]] as t(a)\n', 3);
check('only the statement at the cursor runs', one.outputs.length === 1 && cell(one) === '2', one);

const none = await run('-- comment\n\nfrom [[1]] as t(a)\n', 1);
check('a cursor on no statement runs nothing', none.status === 'empty', none);

const bad = await run('from nowhere');
check('an error is reported', bad.status === 'error' && bad.outputs.length === 1, bad);

const values = Array.from({ length: 1000 }, (_, i) => `[${i}]`).join(', ');
const long = run(
  `from [${values}] as a(x)\ncross join [${values}] as b(y)\ncross join [${values}] as c(z)\n` +
    'cross join [[1], [2], [3]] as d(w)\nagg sum(x * y + z * w) as s'
);
const longId = nextId - 1;
setTimeout(() => runner.send({ type: 'cancel', id: longId }), 2000);
const cancelled = await long;
check('a running query is cancelled', cancelled.status === 'cancelled', cancelled);
check('the session survives a cancel', cell(await run('from saved')) === '7', saved);

// A cancel that arrives after its run ended
runner.send({ type: 'cancel', id: longId });
const next = await run('from saved');
check('a late cancel leaves the next run alone', next.status === 'done', next);

clearTimeout(timeout);
finished = true;
runner.kill('SIGKILL');
if (failures.length > 0) {
  console.error(`runner smoke test failed: ${failures.length} check(s)`);
  process.exit(1);
}
console.log('runner smoke test passed');

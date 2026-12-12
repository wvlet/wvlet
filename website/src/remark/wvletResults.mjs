import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath, pathToFileURL} from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../..');

// The docs runner as Scala.js links it for Node (`./sbt docsRunner/fullLinkJS`). The browser
// bundle in static/runner can't run here: Vite stubs out the Node modules it reads.
function runnerPath() {
  const scalaVersion = fs.readFileSync(path.join(root, 'SCALA_VERSION'), 'utf8').trim();
  return path.join(
    root,
    `target/out/sjs1/scala-${scalaVersion}/wvlet-ui-docs-runner/wvlet-ui-docs-runner-opt/main.js`,
  );
}

let runner;
function loadRunner() {
  if (runner === undefined) {
    const p = runnerPath();
    runner = fs.existsSync(p)
      ? import(pathToFileURL(p).href)
      : Promise.resolve(null);
  }
  return runner;
}

function visit(node, f) {
  f(node);
  for (const child of node.children ?? []) visit(child, f);
}

/**
 * Runs each ```wvlet run block when the site builds and passes its result to the CodeBlock
 * wrapper in the block's metastring (`wvlet-result=<base64 JSON>`), so pages show the result
 * before a reader clicks Run. Without a linked runner (a docs-only build), blocks show no result
 * until Run.
 */
export default function wvletResults() {
  return async (tree) => {
    const blocks = [];
    visit(tree, (node) => {
      if (node.type === 'code' && node.lang === 'wvlet' && /(^|\s)run(\s|$)/.test(node.meta ?? '')) {
        blocks.push(node);
      }
    });
    if (blocks.length === 0) return;
    const r = await loadRunner();
    if (!r) return;
    for (const node of blocks) {
      const result = r.runWvlet(node.value);
      if (result.error !== undefined) continue;
      const {elapsedMillis, ...rest} = result;
      const encoded = Buffer.from(JSON.stringify(rest)).toString('base64url');
      node.meta = `${node.meta} wvlet-result=${encoded}`;
    }
  };
}

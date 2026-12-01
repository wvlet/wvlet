// The worker thread that runs queries. A query blocks it until it ends, so the runner process
// cancels one through the shared flag
import { parentPort } from 'node:worker_threads';
import { errorResponse, RunReply, RunRequest } from './protocol';

// The Scala.js bundle has no type declarations
// @ts-ignore
import { QueryRunner } from '../lib/main.js';

const port = parentPort!;
port.postMessage({ cancelBuffer: QueryRunner.cancelBuffer });

port.on('message', (r: RunRequest) => {
  let reply: RunReply;
  try {
    const json: string = QueryRunner.run(
      r.text,
      r.path,
      r.baseDir,
      r.hasWorkspace,
      r.line,
      r.column,
      r.maxRows
    );
    reply = { id: r.id, response: JSON.parse(json) };
  } catch (e) {
    reply = { id: r.id, response: errorResponse(e instanceof Error ? e.message : String(e)) };
  }
  port.postMessage(reply);
});

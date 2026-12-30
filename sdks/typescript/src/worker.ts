// The worker thread of an engine (see engine.ts)
import { parentPort } from 'node:worker_threads';
import { EngineRunner } from '../lib-engine/main.js';
import type { Cancellable, WorkerRequest } from './protocol.js';

const port = parentPort!;

// The engine logs with console.log. Standard output belongs to the program that uses it
console.log = console.error;

port.on('message', (m: WorkerRequest) => {
  port.postMessage(run(m));
});

function run(m: WorkerRequest): object {
  switch (m.type) {
    case 'open':
      return { ...EngineRunner.open(m.baseDir), cancelBuffer: EngineRunner.cancelBuffer };
    case 'query':
      return EngineRunner.query(m.text, m.language, cancelCheck(m));
    case 'openCursor':
      return EngineRunner.openCursor(m.text, m.language, cancelCheck(m));
    case 'read':
      return EngineRunner.read(m.cursor, cancelCheck(m));
    case 'closeCursor':
      return EngineRunner.closeCursor(m.cursor);
    case 'close':
      return EngineRunner.close();
  }
}

function cancelCheck(m: Cancellable): () => boolean {
  const cancelled = new Int32Array(m.cancelled);
  return () => Atomics.load(cancelled, 0) === 1;
}

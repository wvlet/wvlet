// The worker thread of an engine (see engine.ts)
import { parentPort } from 'node:worker_threads';
import { EngineRunner } from '../lib-engine/main.js';
import type { WorkerRequest } from './protocol.js';

const port = parentPort!;

// The engine logs with console.log. Standard output belongs to the program that uses it
console.log = console.error;

port.on('message', (m: WorkerRequest) => {
  switch (m.type) {
    case 'open':
      port.postMessage({ ...EngineRunner.open(m.baseDir), cancelBuffer: EngineRunner.cancelBuffer });
      break;
    case 'query': {
      const cancelled = new Int32Array(m.cancelled);
      port.postMessage(
        EngineRunner.query(m.text, m.language, () => Atomics.load(cancelled, 0) === 1)
      );
      break;
    }
    case 'close':
      port.postMessage(EngineRunner.close());
      break;
  }
});

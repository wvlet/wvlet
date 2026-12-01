// The process that runs queries, forked by the extension, so that a query that crashes or runs out
// of memory takes neither the extension host nor the language server down. The engine runs in a
// worker thread, which leaves this thread free to receive a cancel request
import * as path from 'node:path';
import { Worker } from 'node:worker_threads';
import { RunnerRequest } from './protocol';

// The slot of QueryCancel (wvlet-lang) that asks the running query to stop
const REQUESTED_SLOT = 0;

const worker = new Worker(path.join(__dirname, 'worker.js'), {
  resourceLimits: { maxOldGenerationSizeMb: 4096 },
});
let cancelFlag: Int32Array | undefined;
// Raises the flag until the run ends: a run clears it when it starts, so a request that arrives
// while the worker is still loading would be lost
let cancelTimer: NodeJS.Timeout | undefined;
// The run in the worker
let runningId: number | undefined;

worker.on('message', (m) => {
  if (m.cancelBuffer) {
    cancelFlag = new Int32Array(m.cancelBuffer);
  } else {
    clearInterval(cancelTimer);
    cancelTimer = undefined;
    runningId = undefined;
    process.send!(m);
  }
});
worker.on('error', (e) => {
  console.error(e);
  // The exit code makes the extension report the failure of the running query
  process.exit(1);
});

process.on('message', (m: RunnerRequest) => {
  if (m.type === 'cancel') {
    // The run can end while its cancel is on the way, and the next one must not be cancelled
    if (m.id !== runningId) {
      return;
    }
    cancelTimer ??= setInterval(() => {
      if (cancelFlag) {
        Atomics.store(cancelFlag, REQUESTED_SLOT, 1);
      }
    }, 20);
  } else {
    runningId = m.id;
    worker.postMessage(m);
  }
});
// The extension host is gone
process.on('disconnect', () => process.exit(0));

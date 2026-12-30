import type { CompileError } from './types.js';

/** A request to the worker thread, which answers each with one {@link WorkerResponse}, in order */
export type WorkerRequest =
  | { type: 'open'; baseDir: string }
  | {
      type: 'query';
      text: string;
      language: string;
      /** Int32 slot 0 is 1 once this query is cancelled */
      cancelled: SharedArrayBuffer;
    }
  | { type: 'close' };

export interface WorkerResponse {
  result?: unknown;
  error?: CompileError;
  /** Int32 slot 0 asks the running query to stop. Sent when the engine opens */
  cancelBuffer?: SharedArrayBuffer;
}

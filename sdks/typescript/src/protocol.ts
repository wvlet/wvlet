import type { CompileError } from './types.js';

/** A request to the worker thread, which answers each with one {@link WorkerResponse}, in order */
export type WorkerRequest = { type: 'open'; /** JSON */ config: string } | { type: 'close' } | CursorClose | Cancellable;

interface CursorClose {
  type: 'closeCursor';
  cursor: number;
}

/** What can take long */
export type Cancellable = (
  | { /** `openCursor` returns only the first rows */ type: 'query' | 'openCursor'; text: string; /** JSON */ options: string }
  | { type: 'read'; cursor: number }
) & {
  /** Int32 slot 0 is 1 once this request is cancelled */
  cancelled: SharedArrayBuffer;
};

/** The result of a {@link Cancellable} */
export interface Rows {
  columns: { name: string; type: string }[];
  values: unknown[][];
  /** Set when a cursor has more rows */
  cursor?: number;
}

export interface WorkerResponse {
  result?: unknown;
  error?: CompileError;
  /** Int32 slot 0 asks the running query to stop. Sent when the engine opens */
  cancelBuffer?: SharedArrayBuffer;
}

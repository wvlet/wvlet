/**
 * Run Wvlet queries in this process, on the Wvlet engine. Node.js only.
 *
 * ```ts
 * import { open } from '@wvlet/wvlet/engine';
 *
 * const db = await open({ baseDir: 'data' });
 * const { rows } = await db.query("from 'orders.csv' limit 10");
 * await db.close();
 * ```
 *
 * @packageDocumentation
 */

import { resolve } from 'node:path';
import { Worker } from 'node:worker_threads';
import type { WorkerRequest, WorkerResponse } from './protocol.js';
import type { CompileError, ErrorLocation } from './types.js';

export type { ErrorLocation } from './types.js';

export interface OpenOptions {
  /**
   * The folder that relative paths in queries resolve against
   * @default the current folder
   */
  baseDir?: string;
}

export interface QueryOptions {
  /**
   * The language of the text. `auto` detects it
   * @default 'wvlet'
   */
  language?: 'wvlet' | 'sql' | 'auto';

  /** Aborting it stops the query, which then rejects with the status code `QUERY_CANCELLED` */
  signal?: AbortSignal;
}

export interface Column {
  name: string;
  /** The Wvlet type, such as `long`, `string`, or `decimal[15,2]` */
  type: string;
}

/**
 * A value of a row. A `long` is a number, or a bigint when it is not a safe integer. Decimals,
 * dates, and timestamps are strings. Maps and structs are objects
 */
export type Value = number | bigint | string | boolean | null | Value[] | { [key: string]: Value };

/** A query that failed to compile or run */
export class QueryError extends Error {
  /** The error code, such as `SYNTAX_ERROR` or `TABLE_NOT_FOUND` */
  readonly statusCode: string;
  /** Where the error is in the query, when known */
  readonly location?: ErrorLocation;

  constructor(statusCode: string, message: string, location?: ErrorLocation, cause?: unknown) {
    super(message, cause === undefined ? undefined : { cause });
    this.name = 'QueryError';
    this.statusCode = statusCode;
    this.location = location;
  }
}

/** The rows of a query. `Row` is the type of a row, which is not checked */
export class QueryResult<Row = Record<string, Value>> {
  private objects?: Row[];

  constructor(
    readonly columns: Column[],
    /** The rows as arrays of values in the order of the columns */
    readonly values: Value[][]
  ) {}

  /**
   * The rows as objects by column name. When two columns have the same name, the last one is kept:
   * read `values` then
   */
  get rows(): Row[] {
    return (this.objects ??= this.values.map((row) => {
      const object: Record<string, Value> = {};
      this.columns.forEach(({ name }, i) => {
        if (name === '__proto__') {
          // An assignment would set the prototype
          Object.defineProperty(object, name, { value: row[i], enumerable: true });
        } else {
          object[name] = row[i];
        }
      });
      return object as Row;
    }));
  }
}

interface Call {
  request: WorkerRequest;
  resolve: (response: WorkerResponse) => void;
  reject: (error: QueryError) => void;
}

const cancelledError = (cause?: unknown) =>
  new QueryError('QUERY_CANCELLED', 'The query was cancelled', undefined, cause);

const closedError = () => new QueryError('INVALID_ARGUMENT', 'The engine is closed');

/**
 * One engine session, as opened by {@link open}. Tables, the database chosen by `use`, and
 * definitions (`model`, `val`, `def`) stay visible to later queries.
 *
 * Its queries run one at a time, on a thread of the engine's own. Open several engines to run
 * queries in parallel
 */
export class WvletEngine {
  private readonly worker: Worker;
  private stopRunning?: Int32Array;
  // The first call is the one in the worker. The others wait here, where they can still be removed
  private readonly calls: Call[] = [];
  private closing?: Promise<void>;
  private failure?: QueryError;

  private constructor() {
    this.worker = new Worker(new URL('./worker.js', import.meta.url), {
      // Without the options of this process: a worker refuses some, such as --input-type
      execArgv: [],
    });
    this.worker.on('message', (m: WorkerResponse) => this.onResponse(m));
    this.worker.on('error', (e) => this.onExit(e as Error));
    this.worker.on('exit', () => this.onExit());
  }

  /** @internal */
  static async open(options: OpenOptions): Promise<WvletEngine> {
    const engine = new WvletEngine();
    try {
      // The worker would resolve a relative path later, when the current folder may have changed
      const r = await engine.call({ type: 'open', baseDir: resolve(options.baseDir ?? '.') });
      engine.stopRunning = new Int32Array(r.cancelBuffer!);
      return engine;
    } catch (e) {
      await engine.worker.terminate();
      throw e;
    }
  }

  /**
   * Run Wvlet statements, and return the rows of the last query. Text without a query, such as only
   * `save to`, returns no rows
   *
   * @throws {QueryError} if a statement fails to compile or run. The engine stays usable
   */
  async query<Row = Record<string, Value>>(
    text: string,
    options: QueryOptions = {}
  ): Promise<QueryResult<Row>> {
    if (this.closing || this.failure) {
      throw this.failure ?? closedError();
    }
    const { language = 'wvlet', signal } = options;
    // A value that can't be sent to the worker would block the queue
    if (typeof text !== 'string') {
      throw new QueryError('INVALID_ARGUMENT', 'The query text must be a string');
    }
    if (!['wvlet', 'sql', 'auto'].includes(language)) {
      throw new QueryError('INVALID_ARGUMENT', `Unknown query language: ${language}`);
    }
    if (signal?.aborted) {
      throw cancelledError(signal.reason);
    }
    const cancelled = new SharedArrayBuffer(4);
    const request: WorkerRequest = { type: 'query', text, language, cancelled };
    const onAbort = () => this.cancel(request, signal!.reason);
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      const { columns, values } = (await this.call(request)).result as QueryResult;
      return new QueryResult<Row>(columns, values);
    } catch (e) {
      if (signal?.aborted && e instanceof QueryError && e.statusCode === 'QUERY_CANCELLED') {
        throw new QueryError(e.statusCode, e.message, e.location, signal.reason);
      }
      throw e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
  }

  /**
   * Release the engine. The running query is cancelled, and those waiting are rejected. Tables in a
   * database folder stay, and tables in memory are gone
   */
  close(): Promise<void> {
    return (this.closing ??= this.shutdown());
  }

  private async shutdown(): Promise<void> {
    if (this.failure) {
      return;
    }
    for (const waiting of this.calls.splice(1)) {
      waiting.reject(closedError());
    }
    if (this.calls.length > 0) {
      this.cancel(this.calls[0].request);
    }
    try {
      await this.call({ type: 'close' });
    } catch (e) {
      // An engine that died meanwhile is released, too
      if (e !== this.failure) {
        throw e;
      }
    } finally {
      await this.worker.terminate();
    }
  }

  private cancel(request: WorkerRequest, reason?: unknown): void {
    const i = this.calls.findIndex((c) => c.request === request);
    if (i > 0) {
      this.calls.splice(i, 1)[0].reject(cancelledError(reason));
    } else if (i === 0 && request.type === 'query') {
      // The query clears stopRunning when it starts and checks its own flag after that, so set the
      // own flag first
      Atomics.store(new Int32Array(request.cancelled), 0, 1);
      Atomics.store(this.stopRunning!, 0, 1);
    }
  }

  private call(request: WorkerRequest): Promise<WorkerResponse> {
    return new Promise((resolve, reject) => {
      if (this.failure) {
        reject(this.failure);
        return;
      }
      this.calls.push({ request, resolve, reject });
      if (this.calls.length === 1) {
        this.sendNext();
      }
    });
  }

  private sendNext(): void {
    if (this.calls.length > 0) {
      this.worker.ref();
      this.worker.postMessage(this.calls[0].request);
    } else {
      // An idle engine doesn't keep the process running
      this.worker.unref();
    }
  }

  private onResponse(m: WorkerResponse): void {
    const { resolve, reject } = this.calls.shift()!;
    this.sendNext();
    if (m.error) {
      reject(toQueryError(m.error));
    } else {
      resolve(m);
    }
  }

  // The worker ended: out of memory, or terminated by close()
  private onExit(cause?: Error): void {
    this.failure ??= cause
      ? new QueryError(
          (cause as NodeJS.ErrnoException).code === 'ERR_WORKER_OUT_OF_MEMORY'
            ? 'RESOURCE_EXHAUSTED'
            : 'INTERNAL_ERROR',
          `The engine stopped: ${cause.message}`,
          undefined,
          cause
        )
      : closedError();
    for (const c of this.calls.splice(0)) {
      c.reject(this.failure);
    }
  }
}

function toQueryError(e: CompileError): QueryError {
  return new QueryError(e.statusCode, e.message, e.location ?? undefined);
}

/**
 * Open an engine in this process
 *
 * @throws {QueryError} if the engine can't start
 */
export function open(options: OpenOptions = {}): Promise<WvletEngine> {
  return WvletEngine.open(options);
}

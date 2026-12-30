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
import type { Cancellable, Rows, WorkerRequest, WorkerResponse } from './protocol.js';
import type { CompileError, ErrorLocation } from './types.js';

export type { ErrorLocation } from './types.js';

export interface OpenOptions {
  /**
   * The folder that relative paths in queries resolve against
   * @default the current folder
   */
  baseDir?: string;

  /**
   * The L-Store database that keeps the tables: a folder, relative to `baseDir`, or an `s3://`,
   * `gs://`, or `az://` URI. It is created if missing. Without it, tables live in memory
   */
  database?: string;

  /** The name of a profile in `~/.wvlet/profiles.json`, whose connectors queries can reach */
  profile?: string;

  /**
   * Whether queries are recorded in the query history, `~/.wvlet/history`
   * @default true
   */
  history?: boolean;
}

/** A parameter whose type JavaScript has no value for, such as `{ type: 'date', value: '2026-01-31' }` */
export interface TypedParameter {
  type: 'decimal' | 'double' | 'date' | 'time' | 'timestamp' | 'timestamptz';
  value: string;
}

/**
 * A value for a `?`. A number is an integer when it is a safe integer, and a `double` otherwise. A
 * bigint is an integer, or a `decimal` beyond 64 bits. A `Date` is a `timestamptz`
 */
export type Parameter = string | number | bigint | boolean | null | Date | TypedParameter;

export interface QueryOptions {
  /** The values of the `?` in the text, in order. A value is never read as query text */
  params?: readonly Parameter[];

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
    return (this.objects ??= toObjects<Row>(this.columns, this.values));
  }
}

function toObjects<Row>(columns: Column[], values: Value[][]): Row[] {
  return values.map((row) => {
    const object: Record<string, Value> = {};
    columns.forEach(({ name }, i) => {
      if (name === '__proto__') {
        // An assignment would set the prototype
        Object.defineProperty(object, name, { value: row[i], enumerable: true });
      } else {
        object[name] = row[i];
      }
    });
    return object as Row;
  });
}

/**
 * A query that {@link WvletEngine.query} started. `await` it for the whole result, or read its rows
 * one by one with `for await`, which holds only some of them in memory
 */
export class Query<Row = Record<string, Value>>
  implements Promise<QueryResult<Row>>, AsyncIterable<Row>
{
  readonly [Symbol.toStringTag] = 'Query';
  private readonly result: Promise<QueryResult<Row>>;
  private mode?: 'whole' | 'stream';

  /** @internal */
  constructor(
    run: () => Promise<QueryResult<Row>>,
    private readonly stream: () => AsyncGenerator<Row, void, undefined>
  ) {
    // `for await` asks for the iterator before this runs. Only this starts a query for its whole
    // result, also one that nobody awaits, so that queries run in the order of their calls
    this.result = new Promise((resolve) => {
      queueMicrotask(() => {
        this.mode ??= 'whole';
        if (this.mode === 'whole') {
          resolve(run());
        }
      });
    });
  }

  private whole(): Promise<QueryResult<Row>> {
    this.mode ??= 'whole';
    return this.mode === 'whole'
      ? this.result
      : Promise.reject(new QueryError('INVALID_ARGUMENT', 'The rows are read with for await'));
  }

  then<A = QueryResult<Row>, B = never>(
    onFulfilled?: ((result: QueryResult<Row>) => A | PromiseLike<A>) | null,
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null
  ): Promise<A | B> {
    return this.whole().then(onFulfilled, onRejected);
  }

  catch<B = never>(
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null
  ): Promise<QueryResult<Row> | B> {
    return this.whole().catch(onRejected);
  }

  finally(onFinally?: (() => void) | null): Promise<QueryResult<Row>> {
    return this.whole().finally(onFinally);
  }

  /** Leaving the loop early stops the query */
  [Symbol.asyncIterator](): AsyncGenerator<Row, void, undefined> {
    if (this.mode) {
      return this.rowsOfResult();
    }
    this.mode = 'stream';
    return this.stream();
  }

  private async *rowsOfResult(): AsyncGenerator<Row, void, undefined> {
    yield* (await this.whole()).rows;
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
      const config = JSON.stringify({
        client: 'node',
        ...options,
        baseDir: resolve(options.baseDir ?? '.'),
      });
      const r = await engine.call({ type: 'open', config });
      engine.stopRunning = new Int32Array(r.cancelBuffer!);
      return engine;
    } catch (e) {
      await engine.worker.terminate();
      throw e;
    }
  }

  /**
   * Run Wvlet statements, and return the rows of the last query. Text without a query, such as only
   * `save to`, returns no rows.
   *
   * `await` gives the whole result. `for await (const row of db.query(text))` reads the rows while
   * the query runs, for results that don't fit in memory
   *
   * @throws {QueryError} (as a rejection) if a statement fails to compile or run. The engine stays
   * usable
   */
  query<Row = Record<string, Value>>(text: string, options: QueryOptions = {}): Query<Row> {
    const { signal, ...rest } = options;
    // Now, since the caller can change the values before the query starts
    const json = jsonOf(rest);
    return new Query<Row>(
      async () => {
        const { columns, values } = await this.start('query', text, json, signal);
        return new QueryResult<Row>(columns, values as Value[][]);
      },
      () => this.streamRows<Row>(text, json, signal)
    );
  }

  private async *streamRows<Row>(
    text: string,
    options: string | QueryError,
    signal?: AbortSignal
  ): AsyncGenerator<Row, void, undefined> {
    // Queries start in the order of their calls, and those that are not streamed start in a microtask
    await Promise.resolve();
    let r = await this.start('openCursor', text, options, signal);
    try {
      while (true) {
        yield* toObjects<Row>(r.columns, r.values as Value[][]);
        if (r.cursor === undefined) {
          return;
        }
        const { cursor } = r;
        r = await this.send((cancelled) => ({ type: 'read', cursor, cancelled }), signal);
      }
    } finally {
      if (r.cursor !== undefined && !this.closing && !this.failure) {
        await this.call({ type: 'closeCursor', cursor: r.cursor }).catch((e) => {
          // Closing the engine meanwhile releases the cursor, too
          if (!this.closing && !this.failure) {
            throw e;
          }
        });
      }
    }
  }

  private async start(
    type: 'query' | 'openCursor',
    text: string,
    options: string | QueryError,
    signal?: AbortSignal
  ): Promise<Rows> {
    if (options instanceof QueryError) {
      throw options;
    }
    // A value that can't be sent to the worker would block the queue
    if (typeof text !== 'string') {
      throw new QueryError('INVALID_ARGUMENT', 'The query text must be a string');
    }
    return this.send((cancelled) => ({ type, text, options, cancelled }), signal);
  }

  /** Send a request that `signal` cancels */
  private async send(
    requestOf: (cancelled: SharedArrayBuffer) => Cancellable,
    signal?: AbortSignal
  ): Promise<Rows> {
    if (this.closing || this.failure) {
      throw this.failure ?? closedError();
    }
    if (signal?.aborted) {
      throw cancelledError(signal.reason);
    }
    const request = requestOf(new SharedArrayBuffer(4));
    const onAbort = () => this.cancel(request, signal!.reason);
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      return (await this.call(request)).result as Rows;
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
    } else if (i === 0 && 'cancelled' in request) {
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

/** The options as the engine reads them, or the error to reject the query with */
function jsonOf({ params, ...others }: QueryOptions): string | QueryError {
  try {
    const fields = Object.entries(others)
      .filter(([, v]) => v !== undefined)
      .map(([k, v]) => `${JSON.stringify(k)}:${JSON.stringify(v)}`);
    if (params !== undefined && params !== null) {
      if (!Array.isArray(params)) {
        throw new QueryError('INVALID_ARGUMENT', 'params must be an array');
      }
      fields.push(`"params":[${Array.from(params, parameterJson).join(',')}]`);
    }
    return `{${fields.join(',')}}`;
  } catch (e) {
    return e instanceof QueryError ? e : new QueryError('INVALID_ARGUMENT', String(e));
  }
}

// JSON.stringify would round or refuse some values
function parameterJson(v: Parameter, index: number): string {
  const typed = (type: TypedParameter['type'], value: string) => JSON.stringify({ type, value });
  const invalid = (why: string) =>
    new QueryError('INVALID_ARGUMENT', `Parameter ${index + 1} ${why}`);
  switch (typeof v) {
    case 'string':
    case 'boolean':
      return JSON.stringify(v);
    case 'number':
      // The digits of a larger whole number would be read as a long
      return Number.isInteger(v) && !Number.isSafeInteger(v) || !Number.isFinite(v)
        ? typed('double', String(v))
        : JSON.stringify(v);
    case 'bigint':
      return BigInt.asIntN(64, v) === v ? String(v) : typed('decimal', String(v));
    case 'undefined':
      throw invalid('is undefined: use null for a missing value');
  }
  if (v === null) {
    return 'null';
  }
  if (v instanceof Date) {
    if (Number.isNaN(v.getTime())) {
      throw invalid('is an invalid Date');
    }
    return typed('timestamptz', v.toISOString());
  }
  if (typeof v?.type === 'string' && typeof v?.value === 'string') {
    return typed(v.type, v.value);
  }
  throw invalid(
    `must be a string, a number, a boolean, a Date, null, or { type: 'date', value: '2026-01-31' }`
  );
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

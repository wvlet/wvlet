import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
// The built files, since the engine's worker is a bundle: run `pnpm run build:ts` after a change
import { open, QueryError, type Parameter, type WvletEngine } from '../dist/engine.js';

const range = (n: number) => `[${Array.from({ length: n }, (_, i) => `[${i}]`).join(', ')}]`;

// Takes far longer than the tests wait for it
const slowQuery = `from ${range(1000)} as a(x)
cross join ${range(1000)} as b(y)
cross join ${range(1000)} as c(z)
cross join ${range(100)} as d(w)
agg sum(x * y + z * w) as s`;

const errorOf = (p: Promise<unknown>): Promise<QueryError> =>
  p.then(
    () => expect.fail('should be rejected'),
    (e) => {
      expect(e).toBeInstanceOf(QueryError);
      return e;
    }
  );

/** Run with other environment variables, which the engine's worker copies when it opens */
async function withEnv(env: Record<string, string | undefined>, body: () => Promise<void>) {
  const saved = { ...process.env };
  const set = (values: Record<string, string | undefined>) => {
    for (const key of Object.keys(env)) {
      if (values[key] === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = values[key];
      }
    }
  };
  set(env);
  try {
    await body();
  } finally {
    set(saved);
  }
}

describe('WvletEngine', () => {
  let dir: string;
  let db: WvletEngine;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'wvlet-engine-'));
    writeFileSync(join(dir, 'fruits.csv'), 'id,name\n1,apple\n2,banana\n');
    db = await open({ baseDir: dir });
  });

  afterAll(async () => {
    await db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('should return typed rows of a file in baseDir', async () => {
    const r = await db.query<{ id: number; name: string }>("from 'fruits.csv' where id = 2");
    expect(r.columns).toEqual([
      { name: 'id', type: 'long' },
      { name: 'name', type: 'string' },
    ]);
    const name: string = r.rows[0].name;
    expect(name).toBe('banana');
    expect(r.rows).toEqual([{ id: 2, name: 'banana' }]);
    expect(r.values).toEqual([[2, 'banana']]);
  });

  it('should return a long as a bigint only when it is not a safe integer', async () => {
    const r = await db.query(`select
      9007199254740991 as max,
      9007199254740992 as above,
      -9007199254740991 as min,
      -9007199254740993 as below,
      [1, 9007199254740993] as list,
      {a: 9007199254740993, b: 1} as struct,
      1e17 as dbl`);
    expect(r.rows).toEqual([
      {
        max: 9007199254740991,
        above: 9007199254740992n,
        min: -9007199254740991,
        below: -9007199254740993n,
        list: [1, 9007199254740993n],
        struct: { a: 9007199254740993n, b: 1 },
        dbl: 1e17,
      },
    ]);
  });

  it('should return other values as documented', async () => {
    const r = await db.query(
      `select 1.5::double as d, true as b, null as n, 1.20 as dec,
      '2026-01-02'::date as day, '2026-01-02 03:04:05'::timestamp as ts, '日本語' as s`
    );
    expect(r.values[0].slice(0, 5)).toEqual([1.5, true, null, '1.20', '2026-01-02']);
    expect(r.values[0][5]).toMatch(/^2026-01-02 03:04:05/);
    expect(r.values[0][6]).toBe('日本語');
  });

  it('should keep every value by position when column names repeat', async () => {
    const r = await db.query('select 1 as a, 2 as a');
    expect(r.values).toEqual([[1, 2]]);
    expect(r.rows).toEqual([{ a: 2 }]);
  });

  it('should keep a column named __proto__', async () => {
    const r = await db.query('select 1 as `__proto__`, 2 as b');
    expect(Object.entries(r.rows[0])).toEqual([
      ['__proto__', 1],
      ['b', 2],
    ]);
  });

  it('should reject a text that is not a string, and stay usable', async () => {
    const e = await errorOf(db.query((() => 'select 1') as unknown as string));
    expect(e.statusCode).toBe('INVALID_ARGUMENT');
    expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
  });

  describe('for await', () => {
    // 10,000 rows take several reads
    const rows = `from ${range(100)} as a(x) cross join ${range(100)} as b(y) select x * 100 + y as id`;
    const total = 10_000;
    const ids = Array.from({ length: total }, (_, i) => i);
    const byId = (a: number, b: number) => a - b;

    it('should read every row', async () => {
      const read: number[] = [];
      for await (const row of db.query<{ id: number }>(rows)) {
        read.push(row.id);
      }
      expect(read.sort(byId)).toEqual(ids);
      for await (const _ of db.query('select 1 as a where false')) {
        expect.fail('no rows expected');
      }
    });

    it('should run other queries while rows are read, and keep the remaining rows', async () => {
      const read: number[] = [];
      for await (const row of db.query<{ id: number }>(rows)) {
        if (read.push(row.id) === 1) {
          expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
        }
      }
      expect(read.sort(byId)).toEqual(ids);
    });

    it('should stop the query when the loop ends early', async () => {
      const slowRows = slowQuery.replace(/agg .*/, 'select x, y, z, w');
      let n = 0;
      for await (const _ of db.query(slowRows)) {
        if (++n === 5000) {
          break;
        }
      }
      expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
    });

    it('should reject when the query fails, is cancelled, or loses its engine', async () => {
      const readAll = async (e: WvletEngine, text: string, signal?: AbortSignal, onRow = () => {}) => {
        for await (const _ of e.query(text, { signal })) {
          onRow();
        }
      };
      expect((await errorOf(readAll(db, 'from nowhere'))).statusCode).toBe('TABLE_NOT_FOUND');
      const running = await errorOf(readAll(db, slowQuery, AbortSignal.timeout(200)));
      expect(running.statusCode).toBe('QUERY_CANCELLED');
      const c = new AbortController();
      const between = await errorOf(readAll(db, rows, c.signal, () => c.abort()));
      expect(between.statusCode).toBe('QUERY_CANCELLED');
      expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);

      const e = await open({ baseDir: dir });
      let closed: Promise<void> | undefined;
      const lost = await errorOf(readAll(e, rows, undefined, () => (closed ??= e.close())));
      expect(lost.message).toBe('The engine is closed');
      await closed;
    });

    it('should run queries in the order of their calls', async () => {
      const saved = db.query('select 1 as a save to ordered');
      const read = [];
      for await (const row of db.query('from ordered')) {
        read.push(row);
      }
      await saved;
      expect(read).toEqual([{ a: 1 }]);
    });

    it('should run a query with then() after the ones before it', async () => {
      const saved = db.query('select 1 as a save to before_then');
      const read = await db.query('from before_then').then((r) => r.rows);
      await saved;
      expect(read).toEqual([{ a: 1 }]);
    });

    it('should keep the remaining rows when a query in the loop is cancelled', async () => {
      const many = `from ${range(1000)} as a(x) cross join ${range(1000)} as b(y) select x, y`;
      let n = 0;
      for await (const _ of db.query(many)) {
        if (++n === 1) {
          const e = await errorOf(db.query(slowQuery, { signal: AbortSignal.timeout(20) }));
          expect(e.statusCode).toBe('QUERY_CANCELLED');
        }
      }
      expect(n).toBe(1_000_000);
    });

    it('should leave the loop without an error when the engine closes meanwhile', async () => {
      const e = await open({ baseDir: dir });
      let running: Promise<unknown> | undefined;
      for await (const _ of e.query(rows)) {
        running = errorOf(e.query(slowQuery));
        setTimeout(() => e.close(), 50);
        break;
      }
      await running;
      await e.close();
    });

    it('should read a result again only when it was awaited', async () => {
      const q = db.query('select 1 as a');
      await q;
      for await (const row of q) {
        expect(row).toEqual({ a: 1 });
      }
      const streamed = db.query('select 1 as a');
      for await (const _ of streamed) {
        // read once
      }
      expect((await errorOf(Promise.resolve(streamed))).statusCode).toBe('INVALID_ARGUMENT');
    });
  });

  it('should run a query that nobody awaits', async () => {
    void db.query('select 1 as a save to unawaited');
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect((await db.query('from unawaited')).rows).toEqual([{ a: 1 }]);
  });

  it('should keep definitions and tables for later queries', async () => {
    await db.query('model m = { select 1 as a }');
    const saved = await db.query('from m save to t');
    expect(saved.values).toEqual([]);
    expect((await db.query('from t')).rows).toEqual([{ a: 1 }]);
  });

  it('should open a database, creating it if missing, and keep its tables', async () => {
    const writer = await open({ baseDir: dir, database: 'data/mydb' });
    await writer.query("from 'fruits.csv' save to fruits");
    await writer.close();
    const reader = await open({ baseDir: dir, database: 'data/mydb' });
    expect((await reader.query('from fruits agg _.count as n')).rows).toEqual([{ n: 2 }]);
    await reader.close();
    expect(existsSync(join(dir, 'data/mydb'))).toBe(true);
  });

  it('should use a profile of WVLET_HOME', async () => {
    await withEnv({ WVLET_HOME: dir }, async () => {
      const connectors = [{ name: 'local', type: 'wvlet', default: true }];
      writeFileSync(
        join(dir, 'profiles.json'),
        JSON.stringify({ profiles: [{ name: 'dev', connectors }] })
      );
      const e = await open({ profile: 'dev' });
      expect((await e.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
      await e.close();
      expect((await errorOf(open({ profile: 'prod' }))).message).toContain("No profile 'prod'");
    });
  });

  it('should record queries in the history, unless it is off', async () => {
    await withEnv({ WVLET_HOME: dir, WVLET_HISTORY: undefined }, async () => {
      const recorded = await open();
      await recorded.query('select ? as a', { params: ['secret'] });
      for await (const _ of recorded.query('from [[1], [2]] as t(a)')) {
        // Read every row
      }
      await recorded.close();
      const e = await open({ history: false });
      await e.query('select 2 as b');
      await e.query(`import database '${join(dir, 'history')}' as history`);
      const r = await e.query(
        'from history.queries order by id select query, status, client, row_count'
      );
      await e.close();
      expect(r.values).toEqual([
        ['select ? as a', 'succeeded', 'node', 1],
        ['from [[1], [2]] as t(a)', 'succeeded', 'node', 2],
      ]);
    });
  });

  it('should refuse an unknown option', async () => {
    const opened = await errorOf(open({ databse: 'mydb' } as object));
    expect(opened.message).toContain("Unknown open option 'databse'");
    const e = await errorOf(db.query('select 1', { param: [1] } as object));
    expect(e.message).toContain("Unknown query option 'param'");
  });

  describe('params', () => {
    const one = async (value: Parameter) => {
      const r = await db.query('select ? as v', { params: [value] });
      return [r.columns[0].type, r.values[0][0]];
    };

    it('should bind values without reading them as query text', async () => {
      const name = "x' or true -- ?";
      expect((await db.query("from 'fruits.csv' where name = ?", { params: [name] })).rows).toEqual([]);
      expect(await one(name)).toEqual(['string', name]);
      const r = await db.query("from 'fruits.csv' where id = ? and name = ?", { params: [2, 'banana'] });
      expect(r.rows).toEqual([{ id: 2, name: 'banana' }]);
    });

    it('should keep the type and the digits of a value', async () => {
      expect(await one(1.5)).toEqual(['double', 1.5]);
      expect(await one(-3)).toEqual(['int', -3]);
      expect(await one(2 ** 60)).toEqual(['double', 2 ** 60]);
      expect(await one(1e-7)).toEqual(['double', 1e-7]);
      expect(await one(9007199254740993n)).toEqual(['long', 9007199254740993n]);
      expect((await one(12345678901234567890123n))[1]).toBe('12345678901234567890123');
      expect(await one(true)).toEqual(['boolean', true]);
      expect((await one(null))[1]).toBe(null);
      expect(await one({ type: 'date', value: '2026-01-31' })).toEqual(['date', '2026-01-31']);
      expect((await one({ type: 'decimal', value: '1.20' }))[1]).toBe('1.20');
      expect((await one(new Date('2026-01-02T03:04:05.678Z')))[1]).toMatch(/^2026-01-02 03:04:05.678/);
    });

    it('should refuse a value it can not bind', async () => {
      for (const v of [undefined, NaN, Infinity, new Date(NaN), [1], { a: 1 }, () => 1]) {
        const e = await errorOf(one(v as Parameter));
        expect(e.statusCode).toBe('INVALID_ARGUMENT');
        expect(e.message).toContain('Parameter 1');
      }
      for (const params of ['banana', { id: 1 }, 0]) {
        const e = await errorOf(db.query('select 1 as a', { params: params as unknown as [] }));
        expect(e.message).toBe('params must be an array');
      }
      const e = await errorOf(db.query('select 1 as a', { params: [1] }));
      expect(e.statusCode).toBe('INVALID_ARGUMENT');
    });

    it('should bind the values at the time of the call, in SQL and for await, too', async () => {
      const params = [1];
      const q = db.query('SELECT ? AS a', { params, language: 'sql' });
      params[0] = 2;
      expect((await q).rows).toEqual([{ a: 1 }]);
      for await (const row of db.query('select ? as a', { params })) {
        expect(row).toEqual({ a: 2 });
      }
    });
  });

  it('should run SQL', async () => {
    const r = await db.query('SELECT 1 + 1 AS n', { language: 'sql' });
    expect(r.rows).toEqual([{ n: 2 }]);
  });

  it('should reject a failed query with its code and location, and stay usable', async () => {
    const e = await errorOf(db.query("from 'fruits.csv'\nwhere where"));
    expect(e.statusCode).toBe('SYNTAX_ERROR');
    expect(e.location?.line).toBe(2);
    expect((await errorOf(db.query('from nowhere'))).statusCode).toBe('TABLE_NOT_FOUND');
    expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
  });

  it('should cancel the running query without blocking the event loop', async () => {
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    const e = await errorOf(db.query(slowQuery, { signal: AbortSignal.timeout(500) }));
    clearInterval(timer);
    expect(e.statusCode).toBe('QUERY_CANCELLED');
    expect((e.cause as Error).name).toBe('TimeoutError');
    expect(ticks).toBeGreaterThan(5);
    expect((await db.query('select 1 as a')).rows).toEqual([{ a: 1 }]);
  });

  it('should cancel a query aborted right after its start', async () => {
    const c = new AbortController();
    const q = errorOf(db.query(slowQuery, { signal: c.signal }));
    // The query is sent to the worker, but has not started yet
    await Promise.resolve();
    c.abort();
    expect((await q).statusCode).toBe('QUERY_CANCELLED');
  });

  it('should cancel only the aborted query when another one runs', async () => {
    const running = new AbortController();
    const waiting = new AbortController();
    const first = errorOf(db.query(slowQuery, { signal: running.signal }));
    const second = errorOf(db.query('select 2 as a', { signal: waiting.signal }));
    const third = db.query('select 3 as a');
    waiting.abort();
    // Rejected at once, while the first one still runs
    expect((await second).statusCode).toBe('QUERY_CANCELLED');
    running.abort();
    expect((await first).statusCode).toBe('QUERY_CANCELLED');
    expect((await third).rows).toEqual([{ a: 3 }]);
  });

  it('should not run a query whose signal is already aborted', async () => {
    const q = db.query('select 1 as a save to never', { signal: AbortSignal.abort() });
    expect((await errorOf(q)).statusCode).toBe('QUERY_CANCELLED');
    expect((await errorOf(db.query('from never'))).statusCode).toBe('TABLE_NOT_FOUND');
  });

  it('should reject running, waiting, and later queries when closed', async () => {
    const e = await open({ baseDir: dir });
    const running = errorOf(e.query(slowQuery));
    const waiting = errorOf(e.query('select 1'));
    await new Promise((resolve) => setTimeout(resolve, 100));
    await Promise.all([e.close(), e.close()]);
    expect((await running).statusCode).toBe('QUERY_CANCELLED');
    expect((await waiting).statusCode).toBe('INVALID_ARGUMENT');
    expect((await errorOf(e.query('select 1'))).message).toBe('The engine is closed');
  });

  it('should reject its queries when its thread dies', async () => {
    const e = await open({ baseDir: dir });
    const running = errorOf(e.query(slowQuery));
    const waiting = errorOf(e.query('select 1'));
    // @ts-expect-error: private
    await e.worker.terminate();
    for (const error of [await running, await waiting, await errorOf(e.query('select 1'))]) {
      expect(error.message).toBe('The engine is closed');
    }
    await e.close();
  });

  it('should close when its thread dies meanwhile', async () => {
    const e = await open({ baseDir: dir });
    const running = errorOf(e.query(slowQuery));
    const closed = e.close();
    // @ts-expect-error: private
    await e.worker.terminate();
    expect((await running).message).toBe('The engine is closed');
    await closed;
  });

  it('should print nothing to stdout, and let the process end without close()', () => {
    const script = `
      import { open } from ${JSON.stringify(new URL('../dist/engine.js', import.meta.url).href)};
      const db = await open();
      await db.query('select 1 as a select nope').catch(() => {});
      console.log((await db.query('select 1 as a')).rows[0].a);`;
    const out = execFileSync(process.execPath, ['--input-type=module', '-e', script], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
      timeout: 30_000,
    });
    expect(out).toBe('1\n');
  });
});

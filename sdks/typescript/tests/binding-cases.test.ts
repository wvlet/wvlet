import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open, QueryError, type Parameter, type WvletEngine } from '../dist/engine.js';

interface Case {
  name: string;
  query: string;
  params?: Parameter[];
  language?: 'wvlet' | 'sql' | 'auto';
  columns?: [string, string][];
  rows?: unknown[][];
  error?: { statusCode: string; line?: number | null; column?: number };
}

// A long that a number can't hold is a bigint, as in the results
function exactInteger(_key: string, value: unknown, context?: { source?: string }): unknown {
  const source = context?.source;
  return typeof value === 'number' && !Number.isSafeInteger(value) && /^-?\d+$/.test(source ?? '')
    ? BigInt(source!)
    : value;
}

const cases: Case[] = JSON.parse(
  readFileSync(new URL('../../../spec/bindings/cases.json', import.meta.url), 'utf8'),
  exactInteger
);

// The cases that every language binding runs, in one engine
describe('spec/bindings/cases.json', () => {
  let dir: string;
  let db: WvletEngine;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'wvlet-bindings-'));
    vi.stubEnv('WVLET_HISTORY', 'on');
    vi.stubEnv('WVLET_HOME', dir);
    db = await open({ baseDir: dir, database: 'mydb' });
    vi.unstubAllEnvs();
  });

  afterAll(async () => {
    await db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it.each(cases)('$name', async ({ query, params, language, columns, rows, error }) => {
    const run = db.query(query, { params, language });
    if (error) {
      const e = await run.then(
        () => expect.fail('should be rejected'),
        (e) => e
      );
      expect(e).toBeInstanceOf(QueryError);
      const { line = null, column } = e.location ?? {};
      expect({ statusCode: e.statusCode, line, column }).toMatchObject(error);
    } else {
      const result = await run;
      expect(result.columns.map((c) => [c.name, c.type])).toEqual(columns);
      // JSON has no NaN and infinity, so the cases have their names
      const values = result.values.map((row) =>
        row.map((v) => (typeof v === 'number' && !Number.isFinite(v) ? String(v) : v))
      );
      expect(values).toEqual(rows);
    }
  });

  it('should have every case in the query history', async () => {
    await db.close();
    const reader = await open({ baseDir: dir });
    await reader.query("import database 'history' as history");
    const { values } = await reader.query(
      'from history.queries order by id select query, error_code'
    );
    await reader.close();
    expect(values).toEqual(cases.map((c) => [c.query, c.error?.statusCode ?? null]));
  });
});

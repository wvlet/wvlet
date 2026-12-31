import { describe, it, expect } from 'vitest';
import { WvletCompiler, CompilationError } from '../src/index.js';

describe('WvletCompiler', () => {
  it('should compile a simple query', () => {
    const compiler = new WvletCompiler();
    const sql = compiler.compile('from users select name, email');
    
    expect(sql).toContain('select name, email');
    expect(sql).toContain('from users');
  });

  it('should compile with select all', () => {
    const compiler = new WvletCompiler();
    const sql = compiler.compile('from users select *');
    
    expect(sql).toContain('select *');
    expect(sql).toContain('from users');
  });

  it('should support different targets', () => {
    const compiler = new WvletCompiler({ target: 'trino' });
    const query = 'select [1, 2] as a';

    expect(compiler.compile(query)).toContain('ARRAY[1, 2]');
    expect(compiler.compile(query, { target: 'duckdb' })).not.toContain('ARRAY');
  });

  it('should refuse a target that it cannot compile for', () => {
    const compiler = new WvletCompiler({ target: 'snowflake' as 'trino' });

    expect(() => compiler.compile('select 1')).toThrow("Unknown target 'snowflake'. Use one of duckdb, trino");
  });

  it('should handle compilation errors', () => {
    const compiler = new WvletCompiler();
    
    expect(() => compiler.compile('invalid query syntax')).toThrow(CompilationError);
  });

  it('should compile a text with only definitions to no SQL', () => {
    const compiler = new WvletCompiler();

    expect(compiler.compile('model m = { from [[1]] as t(a) }')).toBe('');
    expect(compiler.compile('')).toBe('');
  });

  it('should get compiler version', () => {
    const version = WvletCompiler.getVersion();
    expect(version).toBeTruthy();
    expect(typeof version).toBe('string');
  });

  it('should compile with limit clause', () => {
    const compiler = new WvletCompiler();
    const sql = compiler.compile('from users select * limit 10');
    
    expect(sql).toContain('limit 10');
  });

  it('should compile with where clause', () => {
    const compiler = new WvletCompiler();
    const sql = compiler.compile('from users where age > 18 select name');
    
    expect(sql).toContain('where age > 18');
  });
});
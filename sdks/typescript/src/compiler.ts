import { WvletJS } from '../lib/main.js';
import { 
  CompileOptions, 
  CompileResponse, 
  CompilationError 
} from './types.js';

/**
 * Wvlet compiler for TypeScript/JavaScript
 */
export class WvletCompiler {
  private options: CompileOptions;

  /**
   * Create a new Wvlet compiler instance
   * @param options Default compilation options
   */
  constructor(options: CompileOptions = {}) {
    this.options = {
      target: 'duckdb',
      ...options
    };
  }

  /**
   * Compile a Wvlet query to SQL
   * @param query The Wvlet query string
   * @param options Override compilation options for this query
   * @returns The compiled SQL string, empty if the text has only definitions such as a model
   * @throws {CompilationError} If compilation fails
   */
  compile(query: string, options?: CompileOptions): string {
    const compileOptions = { ...this.options, ...options };
    const optionsJson = JSON.stringify(compileOptions);
    
    const response: CompileResponse = JSON.parse(WvletJS.compile(query, optionsJson));
    if (response.success) {
      return response.sql ?? '';
    }
    if (!response.error) {
      throw new Error('Invalid response from compiler');
    }
    // The compiler writes a missing location as null
    const { message, statusCode, location } = response.error;
    throw new CompilationError(message, statusCode, location ?? undefined);
  }

  /**
   * Get the version of the Wvlet compiler
   * @returns The version string
   */
  static getVersion(): string {
    return WvletJS.getVersion();
  }
}
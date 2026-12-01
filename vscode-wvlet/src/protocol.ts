// Messages between the extension, the runner process, and its worker thread

export interface RunRequest {
  type: 'run';
  id: number;
  text: string;
  /** The document's path, with forward slashes */
  path: string;
  /** The folder that relative paths resolve against */
  baseDir: string;
  /** Whether baseDir is a workspace folder, whose other .wv files the query can use */
  hasWorkspace: boolean;
  /** 1-origin position of the statement to run. Line 0 runs the whole text */
  line: number;
  column: number;
  maxRows: number;
}

export interface CancelRequest {
  type: 'cancel';
  /** The run to cancel. A run that has ended is left alone */
  id: number;
}

export type RunnerRequest = RunRequest | CancelRequest;

export interface RunReply {
  id: number;
  /** EditorResponse of wvlet-runner */
  response: EditorResponse;
}

/** Mirrors EditorResponse in wvlet-runner's EditorSession.scala */
export interface EditorResponse {
  status: 'done' | 'error' | 'cancelled' | 'empty';
  outputs: EditorOutput[];
}

export interface EditorOutput {
  kind: 'table' | 'test' | 'text' | 'warning' | 'error';
  columns?: { name: string; typeName: string; numeric: boolean }[];
  rows?: (string | null)[][];
  rowCount?: string;
  truncated?: boolean;
  passed?: boolean;
  message?: string | null;
  path?: string | null;
  line?: number;
  column?: number;
}

export function errorResponse(message: string): EditorResponse {
  return { status: 'error', outputs: [{ kind: 'error', message }] };
}

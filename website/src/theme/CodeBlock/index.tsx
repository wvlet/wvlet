import React, {useEffect, useLayoutEffect, useRef, useState, type ReactNode} from 'react';
import CodeBlock from '@theme-original/CodeBlock';
import type CodeBlockType from '@theme/CodeBlock';
import type {WrapperProps} from '@docusaurus/types';
import useBaseUrl from '@docusaurus/useBaseUrl';
import styles from './styles.module.css';

type Props = WrapperProps<typeof CodeBlockType>;

/** What wvlet-runner.js's runWvlet returns: a result table or an error */
type RunResult = {
  columns?: {name: string; typeName: string; numeric: boolean}[];
  rows?: (string | null)[][];
  totalRows?: number;
  error?: string;
  // Absent from results computed when the site was built
  elapsedMillis?: number;
};

/** An editor that wvlet-runner.js's mountEditor put into an element */
type MountedEditor = {focus(offset?: number): void; unmount(): void};

type Runner = {
  runWvlet(query: string): RunResult;
  mountEditor(
    element: HTMLElement,
    text: string,
    options: {onChange(text: string): void; onRun(): void; minHeight?: number; maxHeight?: number},
  ): MountedEditor;
};

// The engine module, loaded once per page session on the first click of Run or into the code
let runner: Promise<Runner> | undefined;

function loadRunner(url: string): Promise<Runner> {
  if (!runner) {
    runner = import(/* webpackIgnore: true */ url) as Promise<Runner>;
    // Let a later click try again after a failed download
    runner.catch(() => {
      runner = undefined;
    });
  }
  return runner;
}

/** The result the site build computed for a block (see src/remark/wvletResults.mjs) */
function builtResult(metastring: string | undefined): RunResult | undefined {
  const m = /(?:^|\s)wvlet-result=(\S+)/.exec(metastring ?? '');
  if (!m) return undefined;
  try {
    const base64 = m[1].replace(/-/g, '+').replace(/_/g, '/');
    const bytes = Uint8Array.from(atob(base64), (c) => c.charCodeAt(0));
    return JSON.parse(new TextDecoder().decode(bytes)) as RunResult;
  } catch {
    return undefined;
  }
}

/**
 * The 0-origin offset in `text` of a click on a highlighted code block, which renders each line as a
 * .token-line element; undefined when the point isn't in the code
 */
function clickOffset(code: HTMLElement, text: string, x: number, y: number): number | undefined {
  const doc = code.ownerDocument as Document & {
    caretPositionFromPoint?(x: number, y: number): {offsetNode: Node; offset: number} | null;
  };
  let node: Node | undefined;
  let offset = 0;
  if (doc.caretPositionFromPoint) {
    const p = doc.caretPositionFromPoint(x, y);
    if (p) [node, offset] = [p.offsetNode, p.offset];
  } else if (doc.caretRangeFromPoint) {
    const r = doc.caretRangeFromPoint(x, y);
    if (r) [node, offset] = [r.startContainer, r.startOffset];
  }
  const line = (node instanceof Element ? node : node?.parentElement)?.closest('.token-line');
  if (!node || !line || !code.contains(line)) return undefined;
  const lines = Array.from(code.querySelectorAll('.token-line'));
  const index = lines.indexOf(line);
  const range = doc.createRange();
  range.setStart(line, 0);
  range.setEnd(node, offset);
  const textLines = text.split('\n');
  const before = textLines.slice(0, index).reduce((n, l) => n + l.length + 1, 0);
  return Math.min(before + Math.min(range.toString().length, textLines[index]?.length ?? 0), text.length);
}

/**
 * A ```wvlet run block: the code, a Run button, and the result below it. A click into the code swaps
 * in the Playground's editor, loaded with the engine on that first click.
 */
function RunnableWvlet(props: Props & {query: string}): ReactNode {
  const {query, ...codeProps} = props;
  const built = builtResult(props.metastring);
  const runnerUrl = useBaseUrl('/runner/wvlet-runner.js');
  const original = query.replace(/\n$/, '');
  const [text, setText] = useState(original);
  // static: the highlighted code; opening: loading the editor over it; editing: the editor
  const [mode, setMode] = useState<'static' | 'opening' | 'editing'>('static');
  const playgroundUrl = `${useBaseUrl('/playground/')}#wvlet=${encodeURIComponent(text.trim())}`;
  const [state, setState] = useState<'idle' | 'loading' | 'running'>('idle');
  const [result, setResult] = useState<RunResult | undefined>(built);
  const [loadError, setLoadError] = useState(false);
  const [editorError, setEditorError] = useState(false);
  const staticRef = useRef<HTMLDivElement>(null);
  const hostRef = useRef<HTMLDivElement>(null);
  const editor = useRef<MountedEditor | undefined>(undefined);
  // What mounting the editor needs: the loaded runner and where the reader clicked
  const pending = useRef<{runner: Runner; offset?: number} | undefined>(undefined);

  async function run() {
    setLoadError(false);
    setState(runner ? 'running' : 'loading');
    try {
      const r = await loadRunner(runnerUrl);
      setState('running');
      // Let the button repaint before the engine takes the main thread
      await new Promise((resolve) => setTimeout(resolve, 20));
      try {
        setResult(r.runWvlet(textRef.current));
      } catch (e) {
        setResult({error: String(e)});
      }
    } catch (e) {
      console.error('Failed to load the Wvlet engine', e);
      setLoadError(true);
    } finally {
      setState('idle');
    }
  }

  // The editor's callbacks outlive this render: read the latest text and run through refs
  const textRef = useRef(text);
  textRef.current = text;
  const runRef = useRef(run);
  runRef.current = run;
  const stateRef = useRef(state);
  stateRef.current = state;

  async function openEditor(offset?: number) {
    if (mode !== 'static') return;
    setMode('opening');
    setLoadError(false);
    setEditorError(false);
    let r: Runner;
    try {
      r = await loadRunner(runnerUrl);
    } catch (e) {
      console.error('Failed to load the Wvlet editor', e);
      setLoadError(true);
      setMode('static');
      return;
    }
    // A runner cached from before the editor shipped has no mountEditor
    if (typeof r.mountEditor !== 'function') {
      setEditorError(true);
      setMode('static');
      return;
    }
    pending.current = {runner: r, offset};
    setMode('editing');
  }

  // Mount before paint, so the editor replaces the code without a blank frame
  useLayoutEffect(() => {
    const p = pending.current;
    if (mode !== 'editing' || !p || !hostRef.current || editor.current) return;
    pending.current = undefined;
    try {
      editor.current = p.runner.mountEditor(hostRef.current, textRef.current, {
        onChange: setText,
        onRun: () => {
          if (stateRef.current === 'idle') runRef.current();
        },
      });
      editor.current.focus(p.offset);
    } catch (e) {
      console.error('Failed to open the Wvlet editor', e);
      editor.current?.unmount();
      editor.current = undefined;
      hostRef.current.replaceChildren();
      setEditorError(true);
      setMode('static');
    }
  }, [mode]);

  useEffect(
    () => () => {
      editor.current?.unmount();
      editor.current = undefined;
    },
    [],
  );

  function reset() {
    editor.current?.unmount();
    editor.current = undefined;
    setMode('static');
    setText(original);
    setResult(built);
  }

  function onCodeClick(e: React.MouseEvent<HTMLDivElement>) {
    const target = e.target as Element;
    // Leave the copy button and text selections to the code block
    if (target.closest('button') || !(window.getSelection()?.isCollapsed ?? true)) return;
    const code = staticRef.current?.querySelector('code');
    openEditor(code ? clickOffset(code, text, e.clientX, e.clientY) : undefined);
  }

  const label = state === 'loading' ? 'Loading engine…' : state === 'running' ? 'Running…' : 'Run';
  return (
    <div className={styles.runnable}>
      <div className={styles.code}>
        {/* Hidden, not unmounted, while editing: Docusaurus's word-wrap hook reads it on resize */}
        <div
          ref={staticRef}
          hidden={mode === 'editing'}
          className={mode === 'opening' ? `${styles.staticCode} ${styles.opening}` : styles.staticCode}
          title="Click to edit"
          onClick={onCodeClick}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && e.target instanceof HTMLPreElement) {
              e.preventDefault();
              openEditor();
            }
          }}>
          <CodeBlock {...codeProps}>{original}</CodeBlock>
        </div>
        <div ref={hostRef} className={styles.editorHost} hidden={mode !== 'editing'} />
      </div>
      <div className={styles.toolbar}>
        <button type="button" className={styles.runButton} onClick={run} disabled={state !== 'idle'}>
          <span aria-hidden="true">▶</span> {label}
        </button>
        {mode === 'static' && (
          <button type="button" className={styles.textButton} onClick={() => openEditor()}>
            Edit
          </button>
        )}
        {mode === 'opening' && <span className={styles.hint}>Loading editor…</span>}
        {mode === 'editing' && (
          <span className={styles.hint}>
            <kbd>⌘/Ctrl</kbd>+<kbd>Enter</kbd> to run
          </span>
        )}
        {(text !== original || mode === 'editing') && (
          <button type="button" className={styles.textButton} onClick={reset}>
            Reset
          </button>
        )}
        <a className={styles.playgroundLink} href={playgroundUrl} target="_blank" rel="noopener">
          Open in Playground ↗
        </a>
        {result && state === 'idle' && (
          <button type="button" className={styles.clearButton} onClick={() => setResult(undefined)}>
            Clear
          </button>
        )}
      </div>
      {loadError && (
        <div className={styles.error}>
          Couldn't load the Wvlet engine. Check your connection and try again, or open the query in the
          Playground.
        </div>
      )}
      {editorError && (
        <div className={styles.error}>
          Couldn't open the editor. Reload the page to get the latest version, or open the query in the
          Playground.
        </div>
      )}
      {result && !loadError && <ResultView result={result} />}
    </div>
  );
}

function ResultView({result}: {result: RunResult}): ReactNode {
  const elapsed = result.elapsedMillis === undefined ? '' : ` · ${result.elapsedMillis.toFixed(0)} ms`;
  if (result.error !== undefined) {
    return (
      <div className={styles.result}>
        <pre className={styles.error}>{result.error}</pre>
      </div>
    );
  }
  const columns = result.columns ?? [];
  const rows = result.rows ?? [];
  const total = result.totalRows ?? rows.length;
  const count =
    total > rows.length
      ? `${total.toLocaleString()} rows, showing the first ${rows.length}`
      : `${total.toLocaleString()} ${total === 1 ? 'row' : 'rows'}`;
  return (
    <div className={styles.result}>
      {columns.length > 0 && (
        <div className={styles.tableScroll}>
          <table className={styles.table}>
            <thead>
              <tr>
                {columns.map((c, i) => (
                  <th key={i}>
                    {c.name}
                    <span className={styles.typeName}>{c.typeName}</span>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, i) => (
                <tr key={i}>
                  {row.map((v, j) => (
                    <td
                      key={j}
                      className={columns[j]?.numeric ? styles.numeric : undefined}
                      title={v !== null && v.length > 40 ? v : undefined}>
                      {v === null ? <span className={styles.null}>null</span> : v}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <div className={styles.footer}>
        {count}
        {elapsed}
      </div>
    </div>
  );
}

/**
 * Adds Run, an in-place editor, and Open in Playground to ```wvlet run code blocks; every other block
 * renders as before. The engine loads only when a reader clicks Run or into the code.
 */
export default function CodeBlockWrapper(props: Props): ReactNode {
  const runnable =
    (props.className ?? '').split(/\s+/).includes('language-wvlet') &&
    /(^|\s)run(\s|$)/.test(props.metastring ?? '') &&
    typeof props.children === 'string';
  if (!runnable) {
    return <CodeBlock {...props} />;
  }
  return <RunnableWvlet {...props} query={props.children as string} />;
}

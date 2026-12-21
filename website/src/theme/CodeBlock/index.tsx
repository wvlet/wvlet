import React, {useState, type ReactNode} from 'react';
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

type Runner = {runWvlet(query: string): RunResult};

// The engine module, loaded once per page session on the first click of Run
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

/** A ```wvlet run block: the code, a Run button, and the result below it */
function RunnableWvlet(props: Props & {query: string}): ReactNode {
  const {query, ...codeProps} = props;
  const built = builtResult(props.metastring);
  const runnerUrl = useBaseUrl('/runner/wvlet-runner.js');
  const original = query.replace(/\n$/, '');
  const [text, setText] = useState(original);
  const [editing, setEditing] = useState(false);
  const playgroundUrl = `${useBaseUrl('/playground/')}#wvlet=${encodeURIComponent(text.trim())}`;
  const [state, setState] = useState<'idle' | 'loading' | 'running'>('idle');
  const [result, setResult] = useState<RunResult | undefined>(built);
  const [loadError, setLoadError] = useState(false);

  async function run() {
    setLoadError(false);
    setState(runner ? 'running' : 'loading');
    try {
      const r = await loadRunner(runnerUrl);
      setState('running');
      // Let the button repaint before the engine takes the main thread
      await new Promise((resolve) => setTimeout(resolve, 20));
      try {
        setResult(r.runWvlet(text));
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

  const label = state === 'loading' ? 'Loading engine…' : state === 'running' ? 'Running…' : 'Run';
  return (
    <div className={styles.runnable}>
      {editing ? (
        <textarea
          className={styles.editor}
          value={text}
          spellCheck={false}
          autoFocus
          aria-label="Wvlet query"
          rows={Math.max(text.split('\n').length, 3)}
          onChange={(e) => setText(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) {
              e.preventDefault();
              if (state === 'idle') run();
            }
          }}
        />
      ) : (
        <CodeBlock {...codeProps}>{text}</CodeBlock>
      )}
      <div className={styles.toolbar}>
        <button type="button" className={styles.runButton} onClick={run} disabled={state !== 'idle'}>
          <span aria-hidden="true">▶</span> {label}
        </button>
        {!editing && (
          <button type="button" className={styles.textButton} onClick={() => setEditing(true)}>
            Edit
          </button>
        )}
        {text !== original && (
          <button
            type="button"
            className={styles.textButton}
            onClick={() => {
              setText(original);
              setEditing(false);
              setResult(built);
            }}>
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
 * Adds Run, Edit, and Open in Playground to ```wvlet run code blocks; every other block renders as before.
 * The engine loads only when a reader clicks Run.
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

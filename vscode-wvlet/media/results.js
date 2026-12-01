// Renders the messages of src/query.ts. Every value is set as text, never as HTML
(function () {
  const vscode = acquireVsCodeApi();
  const status = document.getElementById('status');
  const outputs = document.getElementById('outputs');
  let timer;

  function element(tag, className, text) {
    const e = document.createElement(tag);
    if (className) e.className = className;
    if (text !== undefined) e.textContent = text;
    return e;
  }

  function button(label, type) {
    const b = element('button', '', label);
    b.addEventListener('click', () => vscode.postMessage({ type }));
    return b;
  }

  function setStatus(...children) {
    status.replaceChildren(...children);
  }

  const seconds = (ms) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);

  function location(o) {
    if (!o.path || !o.line) return undefined;
    const name = o.path.split(/[\\/]/).pop();
    const a = element('a', 'location', `${name}:${o.line}:${o.column}`);
    a.href = '#';
    a.addEventListener('click', (e) => {
      e.preventDefault();
      vscode.postMessage({ type: 'open', path: o.path, line: o.line, column: o.column });
    });
    return a;
  }

  function message(o, label, className) {
    const div = element('div', `message ${className}`);
    div.append(element('span', 'label', label), element('span', 'text', o.message ?? ''));
    const link = location(o);
    if (link) div.append(link);
    return div;
  }

  function table(o) {
    const section = element('section', 'table');
    const scroll = element('div', 'scroll');
    const t = element('table');
    const head = element('tr');
    head.append(element('th', 'index', ''));
    for (const c of o.columns ?? []) {
      const th = element('th', c.numeric ? 'numeric' : '');
      th.append(element('div', 'name', c.name), element('div', 'type', c.typeName));
      head.append(th);
    }
    const thead = element('thead');
    thead.append(head);
    const body = element('tbody');
    (o.rows ?? []).forEach((row, i) => {
      const tr = element('tr');
      tr.append(element('td', 'index', String(i + 1)));
      row.forEach((v, j) => {
        const numeric = o.columns?.[j]?.numeric ? 'numeric' : '';
        const isNull = v === null || v === undefined;
        const td = element('td', isNull ? `${numeric} null` : numeric, isNull ? 'NULL' : v);
        if (!isNull) td.title = v;
        tr.append(td);
      });
      body.append(tr);
    });
    t.append(thead, body);
    scroll.append(t);
    const shown = (o.rows ?? []).length.toLocaleString('en-US');
    const footer = o.truncated
      ? `Showing the first ${shown} of ${o.rowCount} (setting: wvlet.maxRows)`
      : o.rowCount;
    section.append(scroll, element('div', 'footer', footer));
    return section;
  }

  function output(o) {
    switch (o.kind) {
      case 'table':
        return table(o);
      case 'test':
        return message(o, o.passed ? '✓ Passed' : '✗ Failed', o.passed ? 'passed' : 'failed');
      case 'warning':
        return message(o, 'Warning', 'warning');
      case 'error':
        return message(o, 'Error', 'failed error');
      default:
        return element('pre', '', o.message ?? '');
    }
  }

  function result(m) {
    const r = m.response;
    const tests = r.outputs.filter((o) => o.kind === 'test');
    const failed = tests.filter((o) => !o.passed).length;
    const state =
      r.status === 'done'
        ? failed > 0
          ? 'Tests failed'
          : 'Done'
        : { error: 'Failed', cancelled: 'Cancelled', empty: 'Nothing to run' }[r.status];
    const bad = r.status === 'error' || failed > 0;
    const parts = [
      element('span', bad ? 'state failed' : 'state', state),
      element('span', 'title', m.title),
      element('span', 'detail', seconds(m.elapsedMs)),
    ];
    if (tests.length > 0) {
      parts.push(element('span', 'detail', `${tests.length - failed}/${tests.length} tests passed`));
    }
    setStatus(...parts);
    const children = r.outputs.map(output);
    if (r.status === 'empty') {
      children.push(
        element('p', '', 'No query is at the cursor. Put it in a query, or choose Run All.')
      );
    } else if (r.status === 'done' && children.length === 0) {
      children.push(element('p', '', 'The statements ran, with no rows to show.'));
    }
    outputs.replaceChildren(...children);
    // An error after other results would be out of sight
    const error = r.status === 'error' ? outputs.querySelector('.message.error') : null;
    if (error) {
      error.scrollIntoView({ block: 'center' });
    } else {
      window.scrollTo(0, 0);
    }
  }

  window.addEventListener('message', (event) => {
    const m = event.data;
    if (m.type !== 'cancelling') clearInterval(timer);
    switch (m.type) {
      case 'idle':
        setStatus();
        outputs.replaceChildren(element('p', '', m.message));
        break;
      case 'running': {
        const elapsed = element('span', 'detail', '');
        const tick = () => (elapsed.textContent = seconds(Date.now() - m.startedAt));
        timer = setInterval(tick, 100);
        setStatus(
          element('span', 'state', 'Running'),
          element('span', 'title', m.title),
          elapsed,
          button('Cancel', 'cancel')
        );
        outputs.replaceChildren();
        break;
      }
      case 'cancelling':
        setStatus(
          element('span', 'state', 'Cancelling'),
          element(
            'span',
            'detail',
            m.canForceStop
              ? 'The query has not stopped yet. Force Stop ends it and drops the tables saved in memory.'
              : 'Waiting for the query to stop'
          ),
          ...(m.canForceStop ? [button('Force Stop', 'forceStop')] : [])
        );
        break;
      case 'result':
        result(m);
        break;
    }
  });

  vscode.postMessage({ type: 'ready' });
})();

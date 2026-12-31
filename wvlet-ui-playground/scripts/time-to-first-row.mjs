// Measures the playground's time to first row in headless Chrome: from navigation to the frame that
// shows the first result row. Build it first (`./sbt playground/fullLinkJS`, then
// `pnpm run build-playground`), and run from the root of the repository:
//
//   node wvlet-ui-playground/scripts/time-to-first-row.mjs [runs]
//
// Each run starts Chrome with an empty profile and loads the page twice: the first visit fetches and
// compiles the bundle, and the second has it in the HTTP cache. Set CHROME to use another binary.
import { spawn } from 'node:child_process'
import fs from 'node:fs'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import zlib from 'node:zlib'

const dist = path.resolve('wvlet-ui-playground/dist')
const tpch = path.resolve('spec/tpch/data')
const chrome =
  process.env.CHROME ?? '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
const runs = Number(process.argv[2] ?? 9)
const textTypes = {
  '.html': 'text/html',
  '.js': 'text/javascript',
  '.css': 'text/css',
  '.json': 'application/json'
}
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

// Compressed before the first visit, so that no visit waits for it
const gzipped = new Map(
  fs
    .readdirSync(dist, { recursive: true })
    .map(name => path.join(dist, name))
    .filter(file => textTypes[path.extname(file)] && fs.statSync(file).isFile())
    .map(file => [file, zlib.gzipSync(fs.readFileSync(file), { level: 9 })])
)
let sentBytes = 0
const server = http
  .createServer((request, response) => {
    const url = decodeURIComponent(new URL(request.url, 'http://localhost').pathname)
    const [folder, name] = url.startsWith('/tpch/')
      ? [tpch, url.slice('/tpch/'.length)]
      : [dist, url === '/' ? 'index.html' : url]
    const file = path.join(folder, name)
    if (!file.startsWith(path.join(folder, path.sep)) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) {
      response.writeHead(404).end()
      return
    }
    const type = textTypes[path.extname(file)]
    const headers = {
      'content-type': type ?? 'application/octet-stream',
      'cache-control': 'max-age=3600'
    }
    const body = gzipped.get(file) ?? fs.readFileSync(file)
    if (gzipped.has(file)) headers['content-encoding'] = 'gzip'
    sentBytes += body.length
    response.writeHead(200, { ...headers, 'content-length': body.length }).end(body)
  })
  .listen(0, '127.0.0.1')
const base = `http://127.0.0.1:${server.address().port}/`

const queries = {
  'generated TPC-H lineitem':
    'from lineitem group by l_returnflag agg _.count as c, l_quantity.sum as q order by l_returnflag',
  'Parquet file': `from '${base}tpch/orders.parquet' group by o_orderpriority agg _.count as c order by o_orderpriority`,
  'Iceberg table': `from '${base}data/repairs' group by bike_type agg _.count as c order by bike_type`
}

// Runs in the page before its own scripts
const watchFirstRow = `(() => {
  window.firstRow = null
  const check = () => {
    const error = document.querySelector('.pg-result__error')
    const row = document.querySelector('.pg-result__table [role=row]:not(.uni-table__header-row)')
    if (error || row) {
      window.firstRow = { ms: performance.now(), error: error?.innerText, row: row?.innerText }
    } else requestAnimationFrame(check)
  }
  requestAnimationFrame(check)
})()`

async function visitTwice(query) {
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'playground-'))
  const browser = spawn(
    chrome,
    [
      '--headless=new',
      '--remote-debugging-port=0',
      `--user-data-dir=${profile}`,
      '--window-size=1400,900',
      '--no-first-run',
      // Only the local server: no analytics, and no other network time
      '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1',
      'about:blank'
    ],
    { stdio: 'ignore' }
  )
  const exited = new Promise(resolve => {
    browser.on('exit', resolve)
    browser.on('error', resolve)
  })
  const failed = exited.then(() => {
    throw new Error(`The browser stopped: ${chrome}`)
  })
  failed.catch(() => {})
  try {
    return await Promise.race([failed, visit(profile, query)])
  } finally {
    browser.kill()
    await exited
    fs.rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 })
  }
}

async function visit(profile, query) {
  const portFile = path.join(profile, 'DevToolsActivePort')
  const startBy = Date.now() + 20000
  while (!fs.existsSync(portFile) || !fs.readFileSync(portFile, 'utf8').includes('\n')) {
    if (Date.now() > startBy) throw new Error('The browser gave no DevTools port in 20 s')
    await sleep(50)
  }
  const devTools = `http://127.0.0.1:${fs.readFileSync(portFile, 'utf8').split('\n')[0]}/json`
  const page = (await (await fetch(devTools)).json()).find(t => t.type === 'page')
  const version = (await (await fetch(`${devTools}/version`)).json()).Browser
  const socket = new WebSocket(page.webSocketDebuggerUrl)
  await new Promise(resolve => (socket.onopen = resolve))
  const replies = new Map()
  socket.onmessage = m => {
    const message = JSON.parse(m.data)
    const reply = replies.get(message.id)
    if (typeof reply === 'function') reply(message.result)
  }
  let id = 0
  const send = (method, params = {}) =>
    new Promise(resolve => {
      replies.set(++id, resolve)
      socket.send(JSON.stringify({ id, method, params }))
    })
  await send('Page.enable')
  await send('Page.addScriptToEvaluateOnNewDocument', { source: watchFirstRow })
  const visits = []
  for (const visit of ['first', 'second']) {
    await send('Page.navigate', { url: 'about:blank' })
    await sleep(300)
    sentBytes = 0
    await send('Page.navigate', { url: `${base}#wvlet=${encodeURIComponent(query)}` })
    const deadline = Date.now() + 60000
    let result = null
    while (!result && Date.now() < deadline) {
      await sleep(100)
      const reply = await send('Runtime.evaluate', {
        expression: 'window.firstRow',
        returnByValue: true
      })
      result = reply?.result?.value
    }
    if (!result || result.error) throw new Error(`${visit} visit: ${result?.error ?? 'no row in 60 s'}`)
    visits.push({ ...result, sentBytes })
  }
  socket.close()
  return { version, visits }
}

function summary(times) {
  const sorted = times.toSorted((a, b) => a - b).map(Math.round)
  return `${sorted[Math.floor(sorted.length / 2)]} (${sorted[0]}-${sorted.at(-1)})`
}

console.log('query\tfirst_visit_ms\tsecond_visit_ms\tfirst_visit_bytes\tbrowser\tfirst_row')
try {
  for (const [name, query] of Object.entries(queries)) {
    const results = []
    for (let i = 0; i < runs; i++) results.push(await visitTwice(query))
    const [first, second] = [0, 1].map(v => summary(results.map(r => r.visits[v].ms)))
    const last = results.at(-1)
    const row = last.visits[0].row.replaceAll('\n', ' ')
    console.log([name, first, second, last.visits[0].sentBytes, last.version, row].join('\t'))
  }
} finally {
  server.close()
}

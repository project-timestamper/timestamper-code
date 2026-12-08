import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import minimist from 'minimist'
import esMain from 'es-main'
import { ProxyAgent, fetch as proxyFetch } from 'undici'
import {
  appendHash,
  appendLine,
  formatDuration,
  log,
  logError,
  sidecarPath,
  USER_AGENT,
  withRetries
} from './util.js'

/**
 * SHA-1 of original files on items other than web, collection, and account.
 *
 * The digest is the one in item metadata. Derivatives are omitted, as are
 * IA housekeeping files: __ia_thumb.jpg, *_itemimage.*, *_meta.xml,
 * *_meta.sqlite, *_files.xml, and anything under logs/. Forum posts, whose
 * identifiers are ..{id}.., are omitted. They are not items.
 *
 * Advanced search lists identifiers in order, --page-size at a time.
 * Requests go through every port from lowPort through highPort on the host
 * in ../proxy.json, which also supplies username and password.
 * --concurrency is how many requests each port keeps in flight.
 * A request uses one port. Retries use that same port. The next identifier
 * page is fetched while the current page's metadata is in flight. The run
 * first fetches https://example.com through every port and stops if one fails.
 * Hashes are written in identifier order. Resume is the last identifier written.
 *
 * Output: identifier/filename \t sha1
 *
 * The stamp is the SHA-1 column, after unique digests are taken:
 *   cut -f2 internet_archive_hashes.txt | sort -u > internet_archive_sha1.txt
 *   node partition-column.js internet_archive_sha1.txt -n 0 -s 4 -c internet_archive
 *
 *   node internet_archive.js
 *   node internet_archive.js --output internet_archive_hashes.txt --limit 20
 *   node internet_archive.js --retry-skipped
 *   node internet_archive.js --retry-skipped --limit 20
 *
 * Sidecars: internet_archive_resume.json, internet_archive_skipped.txt.
 * Delete internet_archive_resume.json to start over.
 *
 * --retry-skipped reads internet_archive_skipped.txt, fetches those items
 * again, and appends recovered hashes. The main resume cursor is not moved.
 * Progress is internet_archive_retry.json. Keep that file until the cleanup
 * finishes; deleting it early can duplicate hashes. Recovered rows are
 * appended after the main list, so they are not in identifier order.
 */

const SEARCH = 'https://archive.org/advancedsearch.php'
const METADATA = 'https://archive.org/metadata'
const DEFAULT_OUTPUT = 'internet_archive_hashes.txt'
const BASE_QUERY = '* AND NOT mediatype:web AND NOT mediatype:collection AND NOT mediatype:account AND NOT identifier:..*'
const PAGE_SIZE = 1000
const CONCURRENCY = 8
const SEARCH_RETRIES = 8
const METADATA_RETRIES = 5
const RETRY_DELAY_MS = 5000
/** Cap hung metadata fetches so they cannot hold a concurrency slot forever. */
const METADATA_TIMEOUT_MS = 10000
/** Advanced search (1000 rows + range query) is slower; keep a higher ceiling. */
const SEARCH_TIMEOUT_MS = 60000
const LOG_EVERY = 100
const SHA1_RE = /^[0-9a-f]{40}$/
const PROXY_PATH = path.join(path.dirname(fileURLToPath(import.meta.url)), '../proxy.json')

const portNumber = (value, name) => {
  if (!Number.isInteger(value) || value < 1 || value > 65535) {
    throw new Error(`proxy.json ${name} must be a port number`)
  }
  return value
}

const loadProxyAuth = () => {
  let data
  try {
    data = JSON.parse(fs.readFileSync(PROXY_PATH, 'utf8'))
  } catch (e) {
    throw new Error(`could not read ${PROXY_PATH}: ${e.message}`)
  }
  const host = data && data.host
  const username = data && data.username
  const password = data && data.password
  if (typeof host !== 'string' || host === '' ||
    typeof username !== 'string' || username === '' ||
    typeof password !== 'string' || password === '') {
    throw new Error('proxy.json needs host, username, and password')
  }
  const lowPort = portNumber(data && data.lowPort, 'lowPort')
  const highPort = portNumber(data && data.highPort, 'highPort')
  if (highPort < lowPort) throw new Error('proxy.json highPort is below lowPort')
  const ports = Array.from({ length: highPort - lowPort + 1 }, (_, i) => lowPort + i)
  const user = username.startsWith('user-') ? username : `user-${username}`
  const token = `Basic ${Buffer.from(`${user}:${password}`, 'utf8').toString('base64')}`
  return { host, token, ports }
}

let proxySession
const getProxySession = () => {
  if (proxySession) return proxySession
  const { host, token, ports } = loadProxyAuth()
  proxySession = {
    host,
    token,
    ports,
    agents: ports.map((port) => new ProxyAgent({
      uri: `https://${host}:${port}`,
      token,
      // This proxy picks HTTP/2 when it is offered, then never completes CONNECT.
      proxyTls: { allowH2: false }
    }))
  }
  return proxySession
}

const logProxyPlan = (concurrency) => {
  const { host, ports } = getProxySession()
  log(
    'proxies:', `${host}:${ports[0]}-${ports[ports.length - 1]}`,
    'per port:', concurrency,
    'in flight:', ports.length * concurrency
  )
}

const PROXY_CHECK_URL = 'https://example.com/'
const PROXY_CHECK_TIMEOUT_MS = 15000

const describeError = (err, secret) => {
  const parts = []
  const seen = new Set()
  const visit = (current) => {
    if (!current || (typeof current !== 'object' && typeof current !== 'string') || seen.has(current)) return
    if (typeof current === 'string') {
      parts.push(current)
      return
    }
    seen.add(current)
    if (Array.isArray(current.errors)) {
      for (const item of current.errors) visit(item)
    }
    const code = current.code ? ` ${current.code}` : ''
    const message = current.message ? ` ${current.message}` : ''
    if (code || message) parts.push(`${current.name || 'Error'}${code}${message}`.trim())
    visit(current.cause)
  }
  visit(err)
  const text = parts.join(' <- ') || String(err)
  return secret ? text.replaceAll(secret, '[redacted]') : text
}

/** Confirm each port can fetch a known page before any archive.org request. */
const checkProxy = async () => {
  const session = getProxySession()
  const { host, agents, ports } = session
  const secret = session.token
  log('proxy check:', PROXY_CHECK_URL, `${ports.length} ports`)
  const failures = []
  await Promise.all(ports.map(async (port, i) => {
    const started = Date.now()
    const where = `${host}:${port}`
    try {
      const response = await proxyFetch(PROXY_CHECK_URL, {
        dispatcher: agents[i],
        headers: { 'User-Agent': USER_AGENT, Accept: 'text/html' },
        signal: AbortSignal.timeout(PROXY_CHECK_TIMEOUT_MS)
      })
      const body = await response.text()
      const ms = Date.now() - started
      const ok = response.ok && body.includes('Example Domain')
      const preview = body.replace(/\s+/g, ' ').slice(0, 120)
      log('proxy check:', where, response.status, `${ms}ms`, ok ? 'ok' : preview)
      if (!ok) failures.push(`${where} status ${response.status}`)
    } catch (e) {
      const ms = Date.now() - started
      logError('proxy check:', where, `${ms}ms`, describeError(e, secret))
      failures.push(where)
    }
  }))
  if (failures.length) {
    await Promise.all(agents.map((agent) => agent.close().catch(() => {})))
    proxySession = null
    throw new Error(`proxy check failed (${failures.length}/${ports.length}): ${failures.join(', ')}`)
  }
  log('proxy check:', `${host}:${ports[0]}-${ports[ports.length - 1]}`, 'ok')
}

/**
 * Run items through one proxy port each. Item i uses port lowPort + (i % port count).
 * Each port has at most `perProxy` requests in flight. Results are yielded
 * in input order so the resume cursor stays sequential.
 */
const mapInProxyOrder = async function * (items, perProxy, worker) {
  const { agents } = getProxySession()
  const inflight = new Array(agents.length).fill(0)
  const started = new Array(items.length).fill(false)
  const results = new Array(items.length)
  let nextYield = 0
  let waiting = null
  let signaled = false

  const signal = () => {
    if (waiting) {
      const resolve = waiting
      waiting = null
      resolve()
    } else {
      signaled = true
    }
  }
  const wait = () => {
    if (signaled) {
      signaled = false
      return Promise.resolve()
    }
    return new Promise((resolve) => { waiting = resolve })
  }

  const launch = () => {
    for (let i = 0; i < items.length; i++) {
      if (started[i]) continue
      const proxy = i % agents.length
      if (inflight[proxy] >= perProxy) continue
      started[i] = true
      inflight[proxy]++
      const dispatcher = agents[proxy]
      Promise.resolve().then(() => worker(items[i], dispatcher)).then(
        (value) => { results[i] = { value } },
        (error) => { results[i] = { error } }
      ).finally(() => {
        inflight[proxy]--
        signal()
        launch()
      })
    }
  }

  launch()
  while (nextYield < items.length) {
    const slot = results[nextYield]
    if (slot) {
      results[nextYield] = undefined
      nextYield++
      if (slot.error) throw slot.error
      yield slot.value
      continue
    }
    await wait()
  }
}

const isTimeoutError = (e) =>
  e && (e.name === 'TimeoutError' ||
    (e.name === 'AbortError' && /timeout/i.test(String(e.message || ''))))

const escapeIdentifier = (id) => id.replace(/\\/g, '\\\\').replace(/"/g, '\\"')

// Archive.org sorts identifiers case-insensitively. JavaScript does not,
// so "ACC…" sorts before "acb…" here and after it in search results.
const identifierFollows = (id, after) => {
  const folded = id.toLowerCase()
  const foldedAfter = after.toLowerCase()
  if (folded !== foldedAfter) return folded > foldedAfter
  return id !== after
}

const pageQuery = (after) => {
  if (!after) return BASE_QUERY
  const id = escapeIdentifier(after)
  return `${BASE_QUERY} AND identifier:["${id}" TO *] AND NOT identifier:"${id}"`
}

/** Recent latency samples for p50/p95 (ring buffer; avoids unbounded memory). */
const LATENCY_WINDOW = 10000

const createMetaStats = () => ({
  attempts: 0,
  httpOk: 0,
  httpErrors: 0,
  timeouts: 0,
  loggedTimeouts: 0,
  badMetadata: 0,
  totalMs: 0,
  byStatus: Object.create(null),
  itemsOk: 0,
  itemsFailed: 0,
  latencies: [],
  latencyIdx: 0
})

const isTimeoutMessage = (message) => /timeout after\b/.test(String(message || ''))

const bump = (map, key) => {
  map[key] = (map[key] || 0) + 1
}

const recordLatency = (stats, ms) => {
  const buf = stats.latencies
  if (buf.length < LATENCY_WINDOW) {
    buf.push(ms)
    return
  }
  buf[stats.latencyIdx] = ms
  stats.latencyIdx = (stats.latencyIdx + 1) % LATENCY_WINDOW
}

const recordMetaAttempt = (stats, { ms, status, httpOk, kind }) => {
  stats.attempts++
  stats.totalMs += ms
  recordLatency(stats, ms)
  if (status) bump(stats.byStatus, String(status))
  if (httpOk) stats.httpOk++
  else {
    stats.httpErrors++
    if (kind) bump(stats.byStatus, kind)
  }
}

/** Nearest-rank percentile on a sorted ascending array. */
const percentileMs = (sorted, p) => {
  if (sorted.length === 0) return 0
  const rank = Math.ceil((p / 100) * sorted.length) - 1
  return sorted[Math.max(0, Math.min(sorted.length - 1, rank))]
}

const formatMetaStats = (stats) => {
  const avgMs = stats.attempts > 0 ? Math.round(stats.totalMs / stats.attempts) : 0
  const sorted = stats.latencies.slice().sort((a, b) => a - b)
  const p50 = percentileMs(sorted, 50)
  const p95 = percentileMs(sorted, 95)
  const httpErrPct = stats.attempts > 0
    ? ((100 * stats.httpErrors) / stats.attempts).toFixed(1)
    : '0.0'
  const items = stats.itemsOk + stats.itemsFailed
  const itemFailPct = items > 0
    ? ((100 * stats.itemsFailed) / items).toFixed(1)
    : '0.0'
  const statuses = Object.entries(stats.byStatus)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 5)
    .map(([k, n]) => `${k}:${n}`)
    .join(' ')
  const timeoutDelta = stats.timeouts - stats.loggedTimeouts
  stats.loggedTimeouts = stats.timeouts
  return (
    `http err ${httpErrPct}% (${stats.httpErrors}/${stats.attempts}), ` +
    `avg ${avgMs}ms p50 ${p50}ms p95 ${p95}ms, ` +
    `timeouts +${timeoutDelta} (${stats.timeouts} total), ` +
    `item fail ${itemFailPct}% (${stats.itemsFailed}/${items || 0}), ` +
    `bad meta ${stats.badMetadata}` +
    (statuses ? `, statuses ${statuses}` : '')
  )
}

const fetchJson = async (url, stats = null, timeoutMs = METADATA_TIMEOUT_MS, dispatcher) => {
  const started = Date.now()
  let status = 0
  try {
    const response = await proxyFetch(url, {
      headers: { 'User-Agent': USER_AGENT, Accept: 'application/json' },
      signal: AbortSignal.timeout(timeoutMs),
      dispatcher
    })
    status = response.status
    if (response.status === 429 || response.status === 503) {
      const err = new Error(`status: ${response.status} ${url}`)
      const retryAfter = Number(response.headers.get('retry-after'))
      if (Number.isFinite(retryAfter) && retryAfter > 0) err.retryAfterMs = retryAfter * 1000
      throw err
    }
    if (!response.ok) throw new Error(`status: ${response.status} ${url}`)
    const data = await response.json()
    if (stats) recordMetaAttempt(stats, { ms: Date.now() - started, status, httpOk: true })
    return data
  } catch (e) {
    if (stats) {
      const timedOut = isTimeoutError(e)
      if (timedOut) stats.timeouts++
      const kind = status ? null : (timedOut ? 'timeout' : 'network')
      recordMetaAttempt(stats, { ms: Date.now() - started, status, httpOk: false, kind })
    }
    if (isTimeoutError(e)) {
      const err = new Error(`timeout after ${timeoutMs}ms ${url}`)
      err.cause = e
      throw err
    }
    throw e
  }
}

const searchPage = async (after, rows) => {
  const params = new URLSearchParams()
  params.set('q', pageQuery(after))
  params.append('fl[]', 'identifier')
  params.append('sort[]', 'identifier asc')
  params.set('rows', String(rows))
  params.set('page', '1')
  params.set('output', 'json')
  const url = `${SEARCH}?${params}`
  const dispatcher = getProxySession().agents[0]
  const data = await withRetries(
    `search ${after || '(start)'}`,
    () => fetchJson(url, null, SEARCH_TIMEOUT_MS, dispatcher),
    {
      retries: SEARCH_RETRIES,
      delayMs: RETRY_DELAY_MS,
      isNonRetryable: (e) => /status: (?:400|401|404)\b/.test(e.message)
    }
  )
  if (data.error) throw new Error(String(data.error))
  const docs = data.response && data.response.docs
  if (!Array.isArray(docs) || typeof data.response.numFound !== 'number') {
    throw new Error(`bad search response ${url}`)
  }
  return {
    total: data.response.numFound,
    ids: docs.map((doc) => doc.identifier).filter((id) => typeof id === 'string' && id !== '')
  }
}

/** IA sidecars and generated extras. The work itself stays. */
const isHousekeeping = (name) => {
  const segments = name.split('/')
  const base = segments[segments.length - 1]
  const lowerBase = base.toLowerCase()
  if (lowerBase === '__ia_thumb.jpg') return true
  if (segments.slice(0, -1).some((segment) => segment.toLowerCase() === 'logs')) return true
  if (lowerBase.endsWith('_meta.xml')) return true
  if (lowerBase.endsWith('_meta.sqlite')) return true
  if (lowerBase.endsWith('_files.xml')) return true
  if (/_itemimage\.[^.]+$/i.test(base)) return true
  return false
}

/**
 * Original content files for one item. Derivatives and housekeeping are
 * skipped. An original with no usable SHA-1 is logged and skipped.
 */
const contentRows = (identifier, files) => {
  const rows = []
  if (/[\t\r\n]/.test(identifier)) {
    logError('bad identifier', identifier)
    return rows
  }
  for (const file of files) {
    const name = file && file.name
    if (!name || file.source !== 'original' || isHousekeeping(name)) continue
    if (/[\t\r\n]/.test(name)) {
      logError('bad name', identifier, name)
      continue
    }
    const sha1 = String(file.sha1 || '').trim().toLowerCase()
    if (!SHA1_RE.test(sha1)) {
      logError('no sha1', identifier, name)
      continue
    }
    rows.push({ path: `${identifier}/${name}`, sha1 })
  }
  return rows
}

const metadataNonRetryable = (e) =>
  e.nonRetryable ||
  /bad metadata\b/.test(e.message) ||
  /status: (?:40[134]|410|451)\b/.test(e.message)

const fetchMetadata = (id, stats, dispatcher) => withRetries(
  id,
  () => metadataRows(id, stats, dispatcher),
  {
    retries: METADATA_RETRIES,
    delayMs: RETRY_DELAY_MS,
    isNonRetryable: metadataNonRetryable,
    shouldLogRetry: (e) => !isTimeoutMessage(e.message)
  }
)

const eachItem = (ids, concurrency, load) => mapInProxyOrder(
  ids,
  concurrency,
  async (id, dispatcher) => {
    try {
      return { id, rows: await load(id, dispatcher) }
    } catch (error) {
      return { id, rows: [], error }
    }
  }
)

const metadataRows = async (identifier, stats, dispatcher) => {
  const url = `${METADATA}/${encodeURIComponent(identifier)}/files`
  const data = await fetchJson(url, stats, METADATA_TIMEOUT_MS, dispatcher)
  if (data && data.error) {
    const err = new Error(`no item ${identifier}: ${data.error}`)
    err.nonRetryable = true
    throw err
  }
  if (!data || !Array.isArray(data.result)) {
    if (stats) stats.badMetadata++
    throw new Error(`bad metadata ${url}`)
  }
  return contentRows(identifier, data.result)
}

const resumePathFor = (outputPath) => sidecarPath(outputPath, 'resume.json')

const loadResume = (path) => {
  if (!fs.existsSync(path)) {
    return { after: '', itemsDone: 0, hashesWritten: 0, total: 0, done: false }
  }
  return JSON.parse(fs.readFileSync(path, 'utf8'))
}

const saveResume = (path, state) => {
  const tmp = `${path}.tmp`
  fs.writeFileSync(tmp, `${JSON.stringify(state)}\n`)
  fs.renameSync(tmp, path)
}

const logProgress = (state, runItems, started, stats) => {
  const elapsed = Date.now() - started
  const remaining = Math.max(0, state.total - state.itemsDone)
  const eta = runItems > 0 ? remaining * (elapsed / runItems) : 0
  log(
    `progress: ${state.itemsDone}/${state.total || '?'} items, ` +
    `${state.hashesWritten} hashes, ` +
    `elapsed ${formatDuration(elapsed)}, eta ${formatDuration(eta)}`
  )
  if (stats && stats.attempts > 0) log(`stats: ${formatMetaStats(stats)}`)
}

export const collectInternetArchiveHashes = async ({
  outputPath = DEFAULT_OUTPUT,
  limit = Infinity,
  pageSize = PAGE_SIZE,
  concurrency = CONCURRENCY
} = {}) => {
  const resumePath = resumePathFor(outputPath)
  const skipPath = sidecarPath(outputPath, 'skipped.txt')
  const state = loadResume(resumePath)

  log('output:', outputPath)
  log('query:', BASE_QUERY)
  logProxyPlan(concurrency)
  log('page size:', pageSize)
  if (state.done && state.itemsDone >= state.total) {
    log('already complete:', state.itemsDone, 'items,', state.hashesWritten, 'hashes')
    return { itemsDone: state.itemsDone, hashesWritten: state.hashesWritten, complete: true }
  }
  if (state.done) {
    state.done = false
    saveResume(resumePath, state)
  }
  if (state.after) log('resume after', state.after)
  if (state.total) log('total items:', state.total)

  const started = Date.now()
  let runItems = 0
  const stats = createMetaStats()

  const commit = (id, rows, failed = false) => {
    for (const row of rows) appendHash(outputPath, row.path, row.sha1)
    state.hashesWritten += rows.length
    state.after = id
    state.itemsDone++
    runItems++
    if (failed) stats.itemsFailed++
    else stats.itemsOk++
    saveResume(resumePath, state)
    if (runItems % LOG_EVERY === 0) logProgress(state, runItems, started, stats)
  }

  let nextPage = null
  const abandonNextPage = () => {
    if (nextPage) nextPage.catch(() => {})
    nextPage = null
  }

  for (;;) {
    if (runItems >= limit) {
      abandonNextPage()
      break
    }
    const page = nextPage ? await nextPage : await searchPage(state.after, pageSize)
    nextPage = null
    if (!state.after && !state.total) {
      state.total = page.total
      saveResume(resumePath, state)
      log('total items:', state.total)
    }
    const ids = page.ids.filter((id) => !state.after || identifierFollows(id, state.after))
    if (page.ids.length > 0 && ids.length === 0) {
      throw new Error(`search did not advance after ${state.after}`)
    }
    if (ids.length === 0) {
      const remaining = state.total - state.itemsDone
      if (remaining > 0) {
        throw new Error(`search returned no identifiers after ${state.after || '(start)'}, ${remaining} items remaining`)
      }
      state.done = true
      saveResume(resumePath, state)
      break
    }
    log(
      `page: ${ids.length} identifiers`,
      state.after ? `after ${state.after}` : 'from start'
    )

    const pending = ids.slice(0, limit - runItems)
    if (runItems + pending.length < limit) {
      nextPage = searchPage(pending[pending.length - 1], pageSize)
    }
    const results = eachItem(
      pending,
      concurrency,
      (id, dispatcher) => fetchMetadata(id, stats, dispatcher)
    )
    for await (const result of results) {
      if (result.error) {
        if (!isTimeoutMessage(result.error.message)) {
          logError('failed', result.id, result.error.message)
        }
        appendLine(skipPath, `${result.id}\t${result.error.message.replace(/[\t\r\n]+/g, ' ')}`)
      }
      commit(result.id, result.rows, Boolean(result.error))
    }

    if (runItems >= limit) {
      abandonNextPage()
      break
    }
    logProgress(state, runItems, started, stats)
    if (state.total > 0 && state.itemsDone >= state.total) {
      abandonNextPage()
      state.done = true
      saveResume(resumePath, state)
      break
    }
  }

  if (stats.attempts > 0) log(`stats: ${formatMetaStats(stats)}`)
  return {
    itemsDone: state.itemsDone,
    hashesWritten: state.hashesWritten,
    complete: state.done === true,
    stats
  }
}

const skippedId = (line) => line.split('\t')[0].trim()

const forEachSkipLine = (filePath, onLine) => {
  if (!fs.existsSync(filePath)) return
  const text = fs.readFileSync(filePath, 'utf8')
  for (const line of text.split('\n')) {
    if (line) onLine(line)
  }
}

/** First field of each skip line, in order, with duplicates removed. */
const loadSkippedIds = (filePath) => {
  const ids = []
  const seen = new Set()
  forEachSkipLine(filePath, (line) => {
    const id = skippedId(line)
    if (!id || seen.has(id)) return
    seen.add(id)
    ids.push(id)
  })
  return ids
}

const writeLinesAtomic = (filePath, lines) => {
  const tmp = `${filePath}.tmp`
  fs.writeFileSync(tmp, lines.length === 0 ? '' : `${lines.join('\n')}\n`)
  fs.renameSync(tmp, filePath)
}

const loadRetry = (filePath) => {
  if (!fs.existsSync(filePath)) {
    return { index: 0, recovered: 0, failed: 0, hashesWritten: 0, done: false }
  }
  return JSON.parse(fs.readFileSync(filePath, 'utf8'))
}

const retrySummary = (state, complete) => ({
  attempted: state.index,
  recovered: state.recovered,
  stillFailed: state.failed,
  hashesWritten: state.hashesWritten,
  complete
})

/** Skip lines whose identifiers were not part of this cleanup snapshot. */
const extraSkipLines = (skipPath, snapshotIds) => {
  const known = new Set(snapshotIds)
  const extras = []
  const seen = new Set()
  forEachSkipLine(skipPath, (line) => {
    const id = skippedId(line)
    if (!id || known.has(id) || seen.has(id)) return
    seen.add(id)
    extras.push(line)
  })
  return extras
}

/** Build the replacement skip file from failures so far plus later additions. */
const stageNextSkip = (nextPath, remainingPath, extraLines) => {
  const tmp = `${nextPath}.tmp`
  const fd = fs.openSync(tmp, 'w')
  try {
    if (fs.existsSync(remainingPath)) {
      const data = fs.readFileSync(remainingPath)
      if (data.length) fs.writeSync(fd, data)
    }
    for (const line of extraLines) fs.writeSync(fd, `${line}\n`)
  } finally {
    fs.closeSync(fd)
  }
  fs.renameSync(tmp, nextPath)
}

const installNextSkip = (skipPath, nextPath) => {
  const size = fs.statSync(nextPath).size
  if (size === 0) {
    fs.unlinkSync(nextPath)
    if (fs.existsSync(skipPath)) fs.unlinkSync(skipPath)
    return
  }
  fs.renameSync(nextPath, skipPath)
}

/**
 * Swap the skip file for the staged replacement. `done` is saved before the
 * swap so a crash retries the swap instead of fetching the same items again.
 */
const finishRetry = (paths, state, snapshotIds) => {
  if (!state.done) {
    const extras = extraSkipLines(paths.skip, snapshotIds)
    if (extras.length) log('kept', extras.length, 'skip lines added during cleanup')
    stageNextSkip(paths.next, paths.remaining, extras)
    state.done = true
    saveResume(paths.retry, state)
  }
  if (fs.existsSync(paths.next)) installNextSkip(paths.skip, paths.next)
  if (fs.existsSync(paths.remaining)) fs.unlinkSync(paths.remaining)
  if (fs.existsSync(paths.snapshot)) fs.unlinkSync(paths.snapshot)
  if (fs.existsSync(paths.retry)) fs.unlinkSync(paths.retry)
  return retrySummary(state, true)
}

const retryPathsFor = (outputPath) => {
  const skip = sidecarPath(outputPath, 'skipped.txt')
  return {
    skip,
    retry: sidecarPath(outputPath, 'retry.json'),
    snapshot: sidecarPath(outputPath, 'retry_ids.txt'),
    remaining: sidecarPath(outputPath, 'retry_failed.txt'),
    next: `${skip}.next`
  }
}

/**
 * Re-fetch identifiers in the skip sidecar and append any file hashes.
 * Does not read or write the main resume cursor.
 */
export const retrySkippedInternetArchiveHashes = async ({
  outputPath = DEFAULT_OUTPUT,
  limit = Infinity,
  concurrency = CONCURRENCY,
  fetchRows = null
} = {}) => {
  const paths = retryPathsFor(outputPath)
  const inProgress = fs.existsSync(paths.retry)
  const state = loadRetry(paths.retry)

  if (state.done) return finishRetry(paths, state, [])

  let ids
  if (inProgress) {
    if (!fs.existsSync(paths.snapshot)) {
      throw new Error(
        `missing ${paths.snapshot} for in-progress retry; ` +
        `delete ${paths.retry} to start over (already appended hashes may be duplicated)`
      )
    }
    ids = loadSkippedIds(paths.snapshot)
  } else {
    if (fs.existsSync(paths.snapshot) || fs.existsSync(paths.remaining) || fs.existsSync(paths.next)) {
      throw new Error(
        `found retry sidecars without ${paths.retry}; delete ${paths.snapshot}, ` +
        `${paths.remaining}, and ${paths.next} to start over`
      )
    }
    ids = loadSkippedIds(paths.skip)
    if (ids.length === 0) {
      log('no skipped identifiers:', paths.skip)
      return { attempted: 0, recovered: 0, stillFailed: 0, hashesWritten: 0, complete: true }
    }
    writeLinesAtomic(paths.snapshot, ids)
    saveResume(paths.retry, state)
    const mainResumePath = resumePathFor(outputPath)
    if (fs.existsSync(mainResumePath) && !loadResume(mainResumePath).done) {
      log('note: main crawl is not marked done; identifiers appended to the skip file during this cleanup are kept')
    }
  }

  if (state.index > ids.length) {
    throw new Error(`retry index ${state.index} past ${ids.length} snapshot ids`)
  }
  if (state.index >= ids.length) return finishRetry(paths, state, ids)

  log('retry skipped:', ids.length, 'identifiers')
  if (state.index) log('resume at', state.index)
  log('output:', outputPath)
  logProxyPlan(concurrency)

  const started = Date.now()
  const stats = createMetaStats()
  let runItems = 0
  const end = limit === Infinity ? ids.length : Math.min(ids.length, state.index + limit)
  const pending = ids.slice(state.index, end)
  const loadRows = fetchRows
    ? (id, dispatcher) => fetchRows(id, stats, dispatcher)
    : (id, dispatcher) => fetchMetadata(id, stats, dispatcher)

  const commit = (id, rows, error) => {
    if (error) {
      if (!isTimeoutMessage(error.message)) logError('failed', id, error.message)
      appendLine(paths.remaining, `${id}\t${error.message.replace(/[\t\r\n]+/g, ' ')}`)
      state.failed++
    } else {
      for (const row of rows) appendHash(outputPath, row.path, row.sha1)
      state.hashesWritten += rows.length
      state.recovered++
    }
    state.index++
    runItems++
    saveResume(paths.retry, state)
    if (runItems % LOG_EVERY === 0) {
      log(
        `retry: ${state.index}/${ids.length}, recovered ${state.recovered}, ` +
        `still failed ${state.failed}, ${state.hashesWritten} hashes, ` +
        `elapsed ${formatDuration(Date.now() - started)}`
      )
      if (stats.attempts > 0) log(`stats: ${formatMetaStats(stats)}`)
    }
  }

  const results = eachItem(pending, concurrency, loadRows)
  for await (const result of results) {
    commit(result.id, result.rows, result.error)
  }

  if (stats.attempts > 0) log(`stats: ${formatMetaStats(stats)}`)
  if (state.index < ids.length) {
    log(`retry paused at ${state.index}/${ids.length}; run again to continue`)
    return retrySummary(state, false)
  }
  return finishRetry(paths, state, ids)
}

const main = async () => {
  const args = minimist(process.argv.slice(2), {
    default: { output: DEFAULT_OUTPUT, 'page-size': PAGE_SIZE, concurrency: CONCURRENCY },
    alias: { o: 'output', n: 'limit' },
    boolean: ['retry-skipped'],
    string: ['output']
  })
  const limit = args.limit == null ? Infinity : Number(args.limit)
  if (limit !== Infinity && (!Number.isInteger(limit) || limit <= 0)) {
    throw new Error(`invalid --limit: ${args.limit}`)
  }
  const pageSize = Number(args['page-size'])
  if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > 10000) {
    throw new Error(`invalid --page-size: ${args['page-size']}`)
  }
  const concurrency = Number(args.concurrency)
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new Error(`invalid --concurrency: ${args.concurrency}`)
  }

  await checkProxy()
  const started = Date.now()
  if (args['retry-skipped']) {
    const result = await retrySkippedInternetArchiveHashes({
      outputPath: args.output,
      limit,
      concurrency
    })
    log(
      `done: retried ${result.attempted}, recovered ${result.recovered}, ` +
      `still failed ${result.stillFailed}, ${result.hashesWritten} hashes, ` +
      `complete ${result.complete}, elapsed ${formatDuration(Date.now() - started)}`
    )
    return
  }
  const result = await collectInternetArchiveHashes({
    outputPath: args.output,
    limit,
    pageSize,
    concurrency
  })
  log(
    `done: ${result.itemsDone} items, ${result.hashesWritten} hashes, ` +
    `complete ${result.complete}, elapsed ${formatDuration(Date.now() - started)}`
  )
}

if (esMain(import.meta)) {
  main().catch((err) => {
    logError(err)
    process.exitCode = 1
  })
}

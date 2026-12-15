import fs from 'node:fs'
import minimist from 'minimist'
import esMain from 'es-main'
import {
  USER_AGENT,
  appendHash,
  formatDuration,
  loadDoneKeys,
  log,
  sidecarPath,
  sleep,
  withRetries
} from './util.js'

/**
 * As-of-D default-branch commit ids for public Hugging Face models and
 * datasets. The two collections are separate files.
 *
 * List: GET /api/models and /api/datasets, createdAt ascending, 1000 per
 * page, following Link rel=next. Each row includes sha, createdAt, and
 * lastModified.
 *   Skip a repo created after D.
 *   If lastModified <= D, sha is the tip.
 *   If the repo moved after D, walk commits/main (newest first) to the
 *   latest commit with date <= D. The commits API has no until parameter.
 *
 *   HF_TOKEN=… node hugging_face.js
 *   HF_TOKEN=… node hugging_face.js --until 2026-12-14T00:00:00Z --limit 20
 *   node hugging_face.js --only models
 *
 * HF_TOKEN is optional. Sidecars: hugging_face_models_until.txt,
 * hugging_face_models_resume.json, and the datasets pair.
 * Rows: https://huggingface.co/<id> \t sha
 *       https://huggingface.co/datasets/<id> \t sha
 */

const API = 'https://huggingface.co/api'
const PAGE_LIMIT = 1000
const COMMIT_LIMIT = 100
const SHA_RE = /^[0-9a-f]{40}$/

const COLLECTIONS = {
  models: {
    kind: 'models',
    output: 'hugging_face_models_hashes.txt'
  },
  datasets: {
    kind: 'datasets',
    output: 'hugging_face_datasets_hashes.txt'
  }
}

const canonicalUntil = (value) => {
  const ms = Date.parse(value)
  if (!Number.isFinite(ms)) throw new Error(`invalid --until: ${value}`)
  return new Date(ms).toISOString()
}

const readUntil = (outputPath) => {
  const untilPath = sidecarPath(outputPath, 'until.txt')
  if (!fs.existsSync(untilPath)) return ''
  return fs.readFileSync(untilPath, 'utf8').trim()
}

const writeUntil = (outputPath, until) => {
  const untilPath = sidecarPath(outputPath, 'until.txt')
  if (!fs.existsSync(untilPath)) fs.writeFileSync(untilPath, `${until}\n`)
}

const resumePathFor = (outputPath) => sidecarPath(outputPath, 'resume.json')

const loadResume = (outputPath) => {
  const resumePath = resumePathFor(outputPath)
  if (!fs.existsSync(resumePath)) return { url: '', done: false }
  try {
    const saved = JSON.parse(fs.readFileSync(resumePath, 'utf8'))
    return {
      url: typeof saved.url === 'string' ? saved.url : '',
      done: saved.done === true
    }
  } catch {
    return { url: '', done: false }
  }
}

const saveResume = (outputPath, { url, done }) => {
  fs.writeFileSync(resumePathFor(outputPath), `${JSON.stringify({ url, done })}\n`)
}

const headers = () => {
  const token = process.env.HF_TOKEN
  const result = { 'User-Agent': USER_AGENT }
  if (token) result.Authorization = `Bearer ${token}`
  return result
}

const rateLimitFrom = (res) => {
  const raw = res.headers.get('ratelimit') || ''
  const remaining = Number(/r=(\d+)/.exec(raw)?.[1])
  const resetSec = Number(/t=(\d+)/.exec(raw)?.[1])
  return {
    remaining: Number.isFinite(remaining) ? remaining : NaN,
    resetSec: Number.isFinite(resetSec) ? resetSec : NaN
  }
}

const retryWaitMs = (rate) => {
  if (Number.isFinite(rate.resetSec) && rate.resetSec >= 0) {
    return (rate.resetSec + 1) * 1000
  }
  return 60000
}

const pace = async (rate) => {
  if (!(rate.remaining >= 0) || !(rate.resetSec >= 0)) {
    await sleep(600)
    return
  }
  if (rate.remaining === 0) {
    await sleep((rate.resetSec + 1) * 1000)
    return
  }
  const waitMs = Math.ceil((rate.resetSec * 1000) / rate.remaining)
  if (waitMs > 20) await sleep(waitMs)
}

const nextLink = (res, currentUrl) => {
  const header = res.headers.get('link') || ''
  for (const part of header.split(',')) {
    const match = part.match(/<([^>]+)>/)
    if (match && /rel="next"/.test(part)) return new URL(match[1], currentUrl).href
  }
  return ''
}

const hfGet = async (url, { skipStatuses = [] } = {}) =>
  withRetries(`GET ${url}`, async () => {
    const res = await fetch(url, { headers: headers() })
    const rate = rateLimitFrom(res)
    if (res.status === 429 || (res.status === 403 && rate.remaining === 0)) {
      const err = new Error(`huggingface ${res.status}`)
      err.retryAfterMs = retryWaitMs(rate)
      throw err
    }
    if (skipStatuses.includes(res.status)) {
      await pace(rate)
      return { skip: true, status: res.status, json: null, next: '' }
    }
    if (!res.ok) throw new Error(`status: ${res.status} ${url}`)
    const json = await res.json()
    await pace(rate)
    return { skip: false, status: res.status, json, next: nextLink(res, url) }
  }, { retries: 8, delayMs: 5000 })

const listUrl = (kind) => {
  const url = new URL(`${API}/${kind}`)
  url.searchParams.set('limit', String(PAGE_LIMIT))
  url.searchParams.set('sort', 'createdAt')
  url.searchParams.set('direction', '1')
  url.searchParams.append('expand', 'sha')
  url.searchParams.append('expand', 'lastModified')
  url.searchParams.append('expand', 'createdAt')
  return url.href
}

const encodeRepo = (id) => id.split('/').map((part) => encodeURIComponent(part)).join('/')

const repoUrl = (kind, id) =>
  kind === 'datasets'
    ? `https://huggingface.co/datasets/${id}`
    : `https://huggingface.co/${id}`

const shaOf = (value) => {
  const sha = String(value || '').toLowerCase()
  return SHA_RE.test(sha) ? sha : ''
}

const commitAsOf = async (kind, id, untilMs) => {
  let url = `${API}/${kind}/${encodeRepo(id)}/commits/main?limit=${COMMIT_LIMIT}`
  const seen = new Set()
  while (url && !seen.has(url)) {
    seen.add(url)
    const { json, skip, status, next } = await hfGet(url, { skipStatuses: [401, 403, 404] })
    if (skip) {
      log('skip commits', kind, id, 'status', status)
      return ''
    }
    if (!Array.isArray(json)) throw new Error(`commits not a list: ${url}`)
    for (const commit of json) {
      const dateMs = Date.parse(commit.date)
      const sha = shaOf(commit.id)
      if (sha && Number.isFinite(dateMs) && dateMs <= untilMs) return sha
    }
    if (json.length === 0) return ''
    url = next
  }
  return ''
}

const asOfDSha = async (kind, item, untilMs) => {
  const sha = shaOf(item.sha)
  const modifiedMs = Date.parse(item.lastModified)
  if (sha && Number.isFinite(modifiedMs) && modifiedMs <= untilMs) return sha
  return commitAsOf(kind, item.id, untilMs)
}

const runCollection = async ({ kind, outputPath, until, limit }) => {
  const done = loadDoneKeys(outputPath)
  const resume = loadResume(outputPath)
  const untilMs = Date.parse(until)
  const started = Date.now()
  if (resume.done) {
    log(kind, 'already complete:', done.size, outputPath)
    return
  }

  let url = resume.url || listUrl(kind)
  log(kind, 'until', until, 'have', done.size, outputPath)
  log(kind, 'resume', url)

  while (url && done.size < limit) {
    saveResume(outputPath, { url, done: false })
    const page = await hfGet(url)
    if (page.skip || !Array.isArray(page.json)) {
      throw new Error(`list failed ${page.status || ''} ${url}`)
    }
    const items = page.json
    log(kind, 'page', items.length, 'have', done.size, page.next ? 'next' : 'end')

    let crossed = false
    let finishedPage = true
    for (const item of items) {
      if (done.size >= limit) {
        finishedPage = false
        break
      }
      const id = item?.id
      if (typeof id !== 'string' || !id || /[\t\r\n]/.test(id)) continue
      const createdMs = Date.parse(item.createdAt)
      if (Number.isFinite(createdMs) && createdMs > untilMs) {
        crossed = true
        continue
      }
      const key = repoUrl(kind, id)
      if (done.has(key)) continue
      const sha = await asOfDSha(kind, item, untilMs)
      if (!sha) {
        log('skip', key)
        continue
      }
      appendHash(outputPath, key, sha)
      done.add(key)
      log(key, sha)
    }

    if (!finishedPage) break
    if (crossed || !page.next) {
      saveResume(outputPath, { url: '', done: true })
      url = ''
      break
    }
    url = page.next
  }

  if (done.size >= limit && url) saveResume(outputPath, { url, done: false })
  log(kind, `done: ${done.size} keys, elapsed ${formatDuration(Date.now() - started)}`)
}

const run = async (argv = process.argv.slice(2)) => {
  const args = minimist(argv, {
    string: ['until', 'only', 'models-output', 'datasets-output'],
    alias: { n: 'limit' },
    default: { only: 'both' }
  })

  const only = args.only
  if (only !== 'both' && only !== 'models' && only !== 'datasets') {
    throw new Error(`invalid --only: ${only}`)
  }
  const limit = args.limit == null ? Infinity : Number(args.limit)
  if (limit !== Infinity && (!Number.isInteger(limit) || limit <= 0)) {
    throw new Error(`invalid --limit: ${args.limit}`)
  }

  const selected = Object.entries(COLLECTIONS)
    .filter(([name]) => only === 'both' || only === name)
    .map(([name, collection]) => ({
      ...collection,
      outputPath: name === 'models'
        ? (args['models-output'] || collection.output)
        : (args['datasets-output'] || collection.output)
    }))

  const savedUntils = selected.map((collection) => readUntil(collection.outputPath)).filter(Boolean)
  if (new Set(savedUntils.map(canonicalUntil)).size > 1) {
    throw new Error(`until files disagree: ${savedUntils.join(', ')}`)
  }
  const until = canonicalUntil(args.until || savedUntils[0] || new Date().toISOString())
  if (savedUntils.some((saved) => canonicalUntil(saved) !== until)) {
    throw new Error(`--until ${until} != ${savedUntils[0]}`)
  }
  for (const collection of selected) writeUntil(collection.outputPath, until)

  for (const collection of selected) {
    await runCollection({ ...collection, until, limit })
  }
}

if (esMain(import.meta)) {
  run().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}

export { run }

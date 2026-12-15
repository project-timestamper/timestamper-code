import fs from 'node:fs'
import minimist from 'minimist'
import esMain from 'es-main'
import {
  USER_AGENT,
  appendHash,
  formatDuration,
  log,
  sidecarPath,
  sleep,
  withRetries
} from './util.js'

/**
 * As-of-D default-branch commit ids for every public GitLab.com project.
 *
 * List: GET /projects?visibility=public&order_by=id&sort=asc&pagination=keyset
 *   Follow id_after. Offset pagination stops at 50,000 projects.
 *   Skip a project created after D, or one with no default branch.
 * SHA: GET /projects/:id/repository/commits?ref_name=<default>&until=D&per_page=1
 *
 *   node gitlab.js --until 2026-12-01T00:00:00Z
 *   GITLAB_TOKEN=… node gitlab.js --until 2026-12-01T00:00:00Z --limit 20
 *
 * Rows: https://gitlab.com/<path> \t sha
 * Sidecars: gitlab_until.txt (D), gitlab_resume.json (idAfter).
 * Unauthenticated rate limit is 500 requests per minute. A token raises it.
 */

const API = 'https://gitlab.com/api/v4/projects'
const DEFAULT_OUTPUT = 'gitlab_hashes.txt'
const PER_PAGE = 100
const SHA_RE = /^[0-9a-f]{40}$/

const canonicalUntil = (value) => {
  const ms = Date.parse(value)
  if (!Number.isFinite(ms)) throw new Error(`invalid --until: ${value}`)
  return new Date(ms).toISOString()
}

const resolveUntil = (outputPath, requested) => {
  const untilPath = sidecarPath(outputPath, 'until.txt')
  const saved = fs.existsSync(untilPath)
    ? fs.readFileSync(untilPath, 'utf8').trim()
    : ''
  const until = canonicalUntil(requested || saved || new Date().toISOString())
  if (saved && until !== canonicalUntil(saved)) {
    throw new Error(`--until ${until} != ${canonicalUntil(saved)} (${untilPath})`)
  }
  if (!saved) fs.writeFileSync(untilPath, `${until}\n`)
  return until
}

const resumePathFor = (outputPath) => sidecarPath(outputPath, 'resume.json')

const loadResume = (outputPath) => {
  const resumePath = resumePathFor(outputPath)
  if (!fs.existsSync(resumePath)) return { idAfter: 0 }
  try {
    const saved = JSON.parse(fs.readFileSync(resumePath, 'utf8'))
    const idAfter = Number(saved.idAfter)
    return { idAfter: Number.isInteger(idAfter) && idAfter > 0 ? idAfter : 0 }
  } catch {
    return { idAfter: 0 }
  }
}

const saveResume = (outputPath, idAfter) => {
  fs.writeFileSync(resumePathFor(outputPath), `${JSON.stringify({ idAfter })}\n`)
}

const headersFor = (token) => {
  const headers = { 'User-Agent': USER_AGENT }
  if (token) headers['PRIVATE-TOKEN'] = token
  return headers
}

const rateLimitFrom = (res) => {
  const remaining = Number(res.headers.get('ratelimit-remaining'))
  const resetMs = Number(res.headers.get('ratelimit-reset')) * 1000
  const retryAfter = Number(res.headers.get('retry-after'))
  return {
    remaining: Number.isFinite(remaining) ? remaining : NaN,
    resetMs: Number.isFinite(resetMs) ? resetMs : NaN,
    retryAfterMs: retryAfter > 0 ? retryAfter * 1000 : 0
  }
}

const retryWaitMs = (rate) => {
  if (rate.retryAfterMs > 0) return rate.retryAfterMs
  if (Number.isFinite(rate.resetMs) && rate.resetMs > Date.now()) {
    return rate.resetMs - Date.now() + 250
  }
  return 60000
}

const pace = async (rate) => {
  const timeLeft = rate.resetMs - Date.now()
  let waitMs = 0
  if (rate.remaining === 0 && timeLeft > 0) waitMs = timeLeft + 250
  else if (rate.remaining > 0 && timeLeft > 0) waitMs = timeLeft / rate.remaining
  if (waitMs >= 50) await sleep(waitMs)
}

const gitlabGet = async (token, url) =>
  withRetries(`GET ${url}`, async () => {
    const res = await fetch(url, { headers: headersFor(token) })
    const rate = rateLimitFrom(res)
    if (res.status === 429) {
      const err = new Error(`gitlab ${res.status}`)
      err.retryAfterMs = retryWaitMs(rate)
      throw err
    }
    if (res.status === 404 || res.status === 403) {
      await pace(rate)
      return { json: null, status: res.status, rate }
    }
    if (!res.ok) throw new Error(`status: ${res.status} ${url}`)
    const json = await res.json()
    await pace(rate)
    return { json, status: res.status, rate }
  })

const listPage = async (token, idAfter) => {
  const url = new URL(API)
  url.searchParams.set('visibility', 'public')
  url.searchParams.set('order_by', 'id')
  url.searchParams.set('sort', 'asc')
  url.searchParams.set('pagination', 'keyset')
  url.searchParams.set('simple', 'true')
  url.searchParams.set('per_page', String(PER_PAGE))
  if (idAfter > 0) url.searchParams.set('id_after', String(idAfter))
  const { json } = await gitlabGet(token, url)
  if (!Array.isArray(json)) throw new Error('gitlab project list was not an array')
  return json
}

const asOfDSha = async (token, projectId, branch, until) => {
  const url = new URL(`${API}/${projectId}/repository/commits`)
  url.searchParams.set('ref_name', branch)
  url.searchParams.set('until', until)
  url.searchParams.set('per_page', '1')
  const { json, status } = await gitlabGet(token, url)
  if (status === 404 || status === 403) return null
  if (!Array.isArray(json) || !json[0]?.id) return null
  const sha = String(json[0].id).toLowerCase()
  if (!SHA_RE.test(sha)) return null
  return sha
}

const run = async (argv = process.argv.slice(2)) => {
  const args = minimist(argv, {
    string: ['output', 'until'],
    alias: { o: 'output', n: 'limit' },
    default: { output: DEFAULT_OUTPUT }
  })
  const limit = args.limit == null ? Infinity : Number(args.limit)
  if (limit !== Infinity && (!Number.isInteger(limit) || limit <= 0)) {
    throw new Error(`invalid --limit: ${args.limit}`)
  }

  const outputPath = args.output
  const until = resolveUntil(outputPath, args.until)
  const untilMs = Date.parse(until)
  let { idAfter } = loadResume(outputPath)
  const token = process.env.GITLAB_TOKEN || ''
  const started = Date.now()
  let kept = 0
  let scanned = 0

  log('until', until, 'idAfter', idAfter, 'token', token ? 'yes' : 'no', outputPath)

  while (kept < limit) {
    const projects = await listPage(token, idAfter)
    if (projects.length === 0) break
    log('page', 'idAfter', idAfter, 'size', projects.length)
    for (const project of projects) {
      if (kept >= limit) break
      const id = Number(project.id)
      const webUrl = project.web_url
      const branch = project.default_branch
      const createdMs = Date.parse(project.created_at)
      scanned++
      idAfter = Number.isInteger(id) ? id : idAfter
      if (!webUrl || /[\t\r\n]/.test(webUrl)) {
        saveResume(outputPath, idAfter)
        continue
      }
      if (!branch || !Number.isFinite(createdMs) || createdMs > untilMs) {
        saveResume(outputPath, idAfter)
        continue
      }
      const sha = await asOfDSha(token, id, branch, until)
      if (sha) {
        appendHash(outputPath, webUrl, sha)
        kept++
        log(webUrl, sha)
      }
      saveResume(outputPath, idAfter)
    }
    if (projects.length < PER_PAGE) break
  }

  log(`done: kept ${kept}, scanned ${scanned}, elapsed ${formatDuration(Date.now() - started)}`)
}

if (esMain(import.meta)) {
  run().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}

export { run }

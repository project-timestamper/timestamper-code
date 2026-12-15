import fs from 'node:fs'
import minimist from 'minimist'
import esMain from 'es-main'
import {
  USER_AGENT,
  appendHash,
  appendLine,
  formatDuration,
  log,
  sidecarPath,
  sleep,
  withRetries
} from './util.js'

/**
 * As-of-D default-branch commit ids for every public GitLab.com project.
 *
 * One GraphQL page returns 100 projects and the live default-branch tip:
 *   projects(visibilityLevel: public, first: 100, sort: "id_asc") {
 *     nodes { id webUrl createdAt lastActivityAt
 *       repository { rootRef lastCommit { sha committedDate } } }
 *   }
 *
 * Keep the tip when createdAt <= D, committedDate <= D, and lastActivityAt <= D.
 * commits?until=D filters on the committer date. lastActivityAt is GitLab's
 * server clock, so a backdated commit still shows up as activity after D.
 * Projects created after D, and repositories with no commits, are skipped.
 * Anything else is appended to gitlab_after.txt as:
 *   web_url \t id \t default_branch
 * for a later per-repo commits?until=D lookup.
 *
 *   node gitlab.js
 *   GITLAB_TOKEN=… node gitlab.js --until 2026-12-01T00:00:00Z --limit 20
 *
 * Rows: https://gitlab.com/<path> \t sha
 * Sidecars: gitlab_until.txt (D), gitlab_resume.json (endCursor, idAfter),
 * gitlab_after.txt (tips that may be newer than D).
 * An idAfter-only resume from the REST crawler is read as a GraphQL cursor.
 *
 * Unauthenticated GraphQL is 240 requests per hour (4 per minute). A personal
 * access token uses the Free allowance of 5,000 per hour, burst 100 per minute.
 */

const GRAPHQL = 'https://gitlab.com/api/graphql'
const DEFAULT_OUTPUT = 'gitlab_hashes.txt'
const SHA_RE = /^[0-9a-f]{40}$/
const PROGRESS_MS = 60_000
const NEWEST_QUERY = `query {
  projects(visibilityLevel: public, first: 1, sort: "id_desc") {
    nodes { id }
  }
}`
const PROJECTS_QUERY = `query ($after: String) {
  projects(visibilityLevel: public, first: 100, sort: "id_asc", after: $after) {
    nodes {
      id
      webUrl
      createdAt
      lastActivityAt
      repository {
        rootRef
        lastCommit { sha committedDate }
      }
    }
    pageInfo { hasNextPage endCursor }
  }
}`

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

const cursorForId = (id) =>
  Buffer.from(JSON.stringify({ id: String(id) })).toString('base64')

const loadResume = (outputPath) => {
  const resumePath = resumePathFor(outputPath)
  if (!fs.existsSync(resumePath)) return { endCursor: null, idAfter: 0 }
  try {
    const saved = JSON.parse(fs.readFileSync(resumePath, 'utf8'))
    const idAfter = Number(saved.idAfter)
    const id = Number.isInteger(idAfter) && idAfter > 0 ? idAfter : 0
    // A saved endCursor key, including null, means this crawler wrote the file.
    // An idAfter-only file is the previous REST crawler; that id is a keyset cursor.
    const endCursor = Object.prototype.hasOwnProperty.call(saved, 'endCursor')
      ? (typeof saved.endCursor === 'string' && saved.endCursor ? saved.endCursor : null)
      : (id > 0 ? cursorForId(id) : null)
    return { endCursor, idAfter: id }
  } catch {
    return { endCursor: null, idAfter: 0 }
  }
}

const saveResume = (outputPath, resume) => {
  const body = { idAfter: resume.idAfter, endCursor: resume.endCursor }
  fs.writeFileSync(resumePathFor(outputPath), `${JSON.stringify(body)}\n`)
}

const projectIdOf = (gid) => {
  const match = /^gid:\/\/gitlab\/Project\/(\d+)$/.exec(String(gid))
  return match ? Number(match[1]) : 0
}

const headersFor = (token) => {
  const headers = {
    'User-Agent': USER_AGENT,
    'Content-Type': 'application/json'
  }
  if (token) headers['PRIVATE-TOKEN'] = token
  return headers
}

const rateLimitFrom = (res) => {
  const limit = Number(res.headers.get('ratelimit-limit'))
  const remaining = Number(res.headers.get('ratelimit-remaining'))
  const resetMs = Number(res.headers.get('ratelimit-reset')) * 1000
  const retryAfter = Number(res.headers.get('retry-after'))
  return {
    limit: Number.isFinite(limit) ? limit : NaN,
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

// Limit is the per-minute slice. Remaining can be the hourly budget, which is
// larger than that slice; spacing by remaining/timeLeft then bursts past it.
const pace = async (token, rate) => {
  const timeLeft = rate.resetMs - Date.now()
  let waitMs = token ? 750 : 15000
  if (Number.isFinite(rate.limit) && rate.limit > 0) {
    waitMs = Math.max(waitMs, Math.ceil(60000 / rate.limit))
  }
  if (rate.remaining === 0 && timeLeft > 0) {
    waitMs = Math.max(waitMs, timeLeft + 250)
  } else if (
    rate.remaining > 0 &&
    Number.isFinite(rate.limit) &&
    rate.remaining <= rate.limit &&
    timeLeft > 0
  ) {
    waitMs = Math.max(waitMs, Math.ceil(timeLeft / rate.remaining))
  }
  if (waitMs >= 50) await sleep(waitMs)
}

const graphql = async (token, query, variables) =>
  withRetries(`POST ${GRAPHQL}`, async () => {
    const res = await fetch(GRAPHQL, {
      method: 'POST',
      headers: headersFor(token),
      body: JSON.stringify({ query, variables })
    })
    const rate = rateLimitFrom(res)
    if (res.status === 429) {
      const err = new Error(`gitlab ${res.status}`)
      err.retryAfterMs = retryWaitMs(rate)
      throw err
    }
    if (!res.ok) throw new Error(`status: ${res.status} ${GRAPHQL}`)
    const body = await res.json()
    if (body.errors?.length) {
      throw new Error(`gitlab graphql: ${body.errors.map((e) => e.message).join('; ')}`)
    }
    return { data: body.data, rate }
  })

const listPage = async (token, after) => {
  const { data, rate } = await graphql(token, PROJECTS_QUERY, { after })
  const projects = data?.projects
  if (!projects || !Array.isArray(projects.nodes)) {
    throw new Error('gitlab project list was not a connection')
  }
  return { projects, rate }
}

const newestPublicId = async (token) => {
  const { data, rate } = await graphql(token, NEWEST_QUERY, {})
  const id = projectIdOf(data?.projects?.nodes?.[0]?.id)
  if (!id) throw new Error('gitlab newest project id missing')
  return { id, rate }
}

const formatSpan = (ms) => {
  const totalSec = Math.max(0, Math.round(ms / 1000))
  const days = Math.floor(totalSec / 86400)
  if (days >= 2) return `${days}d ${Math.floor((totalSec % 86400) / 3600)}h`
  return formatDuration(ms)
}

const hourlyCount = (count, elapsedMs) =>
  elapsedMs > 0 ? Math.round(count * 3_600_000 / elapsedMs) : 0

const classify = (project, untilMs) => {
  const id = projectIdOf(project.id)
  if (!Number.isInteger(id) || id <= 0) {
    throw new Error(`bad gitlab project id: ${project.id}`)
  }
  const webUrl = project.webUrl
  const createdMs = Date.parse(project.createdAt)
  const commit = project.repository?.lastCommit
  if (!webUrl || /[\t\r\n]/.test(webUrl)) return { id, action: 'skip' }
  if (!Number.isFinite(createdMs) || createdMs > untilMs) return { id, action: 'skip' }
  if (!commit) return { id, action: 'skip' }
  const sha = String(commit.sha || '').toLowerCase()
  const committedMs = Date.parse(commit.committedDate)
  const activityMs = Date.parse(project.lastActivityAt)
  const branch = project.repository?.rootRef || ''
  const safeBranch = branch && !/[\t\r\n]/.test(branch) ? branch : ''
  const atCutoff = Number.isFinite(committedMs) && committedMs <= untilMs &&
    Number.isFinite(activityMs) && activityMs <= untilMs
  if (atCutoff && SHA_RE.test(sha)) return { id, action: 'keep', webUrl, sha }
  return { id, action: 'defer', webUrl, branch: safeBranch }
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
  const afterPath = sidecarPath(outputPath, 'after.txt')
  const until = resolveUntil(outputPath, args.until)
  const untilMs = Date.parse(until)
  let resume = loadResume(outputPath)
  const token = process.env.GITLAB_TOKEN || ''
  const started = Date.now()
  const idStart = resume.idAfter
  let kept = 0
  let deferred = 0
  let scanned = 0
  let rate = null
  let lastProgressAt = started
  let progressLogged = false
  let maxId = 0
  try {
    const newest = await newestPublicId(token)
    maxId = newest.id
    rate = newest.rate
  } catch (err) {
    log('maxId', 'unavailable', err.message)
  }

  log('until', until, 'idAfter', resume.idAfter, 'maxId', maxId, 'token', token ? 'yes' : 'no', outputPath)
  log('after', afterPath)

  const logProgress = (force) => {
    const now = Date.now()
    if (!force && now - lastProgressAt < PROGRESS_MS) return
    if (scanned === 0) return
    lastProgressAt = now
    progressLogged = true
    const elapsedMs = now - started
    const doneIds = resume.idAfter - idStart
    const leftIds = maxId - resume.idAfter
    const etaMs = doneIds > 0 && leftIds > 0 ? elapsedMs * leftIds / doneIds : null
    log('progress',
      'elapsed', formatSpan(elapsedMs),
      'eta', etaMs == null ? 'unknown' : formatSpan(etaMs),
      'pace', `${hourlyCount(scanned, elapsedMs)}/h`,
      'scanned', scanned, 'kept', kept, 'deferred', deferred,
      'idAfter', resume.idAfter)
  }

  while (kept < limit) {
    if (rate) await pace(token, rate)
    const page = await listPage(token, resume.endCursor)
    rate = page.rate
    const projects = page.projects.nodes
    if (projects.length === 0) break
    let pageKept = 0
    let pageDefer = 0
    for (const project of projects) {
      if (kept >= limit) break
      const row = classify(project, untilMs)
      if (row.id <= resume.idAfter) continue
      scanned++
      resume = { ...resume, idAfter: row.id }
      if (row.action === 'keep') {
        appendHash(outputPath, row.webUrl, row.sha)
        kept++
        pageKept++
        log(row.webUrl, row.sha)
      } else if (row.action === 'defer') {
        appendLine(afterPath, `${row.webUrl}\t${row.id}\t${row.branch}`)
        deferred++
        pageDefer++
        log('defer', row.webUrl)
      }
      saveResume(outputPath, resume)
      logProgress(false)
    }
    log('page', 'idAfter', resume.idAfter, 'size', projects.length, 'kept', pageKept, 'defer', pageDefer,
      'limit', rate.limit, 'remaining', rate.remaining)
    logProgress(!progressLogged)
    if (kept >= limit) break
    if (!page.projects.pageInfo?.hasNextPage) break
    const endCursor = page.projects.pageInfo.endCursor
    if (!endCursor || endCursor === resume.endCursor) {
      throw new Error('gitlab cursor did not advance')
    }
    resume = { ...resume, endCursor }
    saveResume(outputPath, resume)
  }

  logProgress(Date.now() - lastProgressAt >= 1000)
  log(`done: kept ${kept}, deferred ${deferred}, scanned ${scanned}`)
}

if (esMain(import.meta)) {
  run().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}

export { run }

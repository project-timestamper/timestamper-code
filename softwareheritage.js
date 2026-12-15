import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { Readable, Transform } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { asyncBufferFromFile, parquetRead } from 'hyparquet'
import { compressors } from 'hyparquet-compressors'
import minimist from 'minimist'
import esMain from 'es-main'
import { USER_AGENT, log, sidecarPath } from './util.js'

/**
 * Snapshot ids from the Software Heritage graph dump, as a hash list.
 *
 * The snapshot table is the root-digest list. Each full export is the whole
 * archive at that date, so the latest Parquet export is the complete set.
 * Older exports were ORC and are earlier copies of a smaller archive.
 * The snapshot table is about 8 GB and 128 files:
 *   s3://softwareheritage/graph/<date>/parquet/snapshot/
 * The rest of the export is tens of terabytes and is not read.
 *
 * Output is one snapshot id per line. The SWHID is `swh:1:snp:` plus that id.
 *
 * Partition and stamp with column 0, prefix length 4:
 *   node partition-column.js software_heritage_hashes.txt -n 0 -s 4 -c software_heritage
 *
 *   node softwareheritage.js
 *   node softwareheritage.js --date 2026-11-12 --output software_heritage_hashes.txt
 *   node softwareheritage.js --limit 1 --fresh --output /tmp/swh_hashes.txt
 */

const S3_ORIGIN = 'https://softwareheritage.s3.amazonaws.com'
const DEFAULT_OUTPUT = 'software_heritage_hashes.txt'
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/

const fetchText = async (url) => {
  const response = await fetch(url, { headers: { 'User-Agent': USER_AGENT } })
  if (response.status === 404) return null
  if (!response.ok) throw new Error(`GET ${url} failed: ${response.status}`)
  return response.text()
}

const listS3 = async (prefix, { delimiter } = {}) => {
  const prefixes = []
  const objects = []
  let token = ''
  do {
    const url = new URL(S3_ORIGIN)
    url.searchParams.set('list-type', '2')
    url.searchParams.set('prefix', prefix)
    url.searchParams.set('max-keys', '1000')
    if (delimiter) url.searchParams.set('delimiter', delimiter)
    if (token) url.searchParams.set('continuation-token', token)
    const xml = await fetchText(url)
    if (xml === null) return { prefixes, objects }
    for (const match of xml.matchAll(/<Prefix>([^<]*)<\/Prefix>/g)) prefixes.push(match[1])
    for (const match of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
      const key = match[1].match(/<Key>([^<]*)<\/Key>/)
      const size = match[1].match(/<Size>(\d+)<\/Size>/)
      if (key && size) objects.push({ key: key[1], size: Number(size[1]) })
    }
    const truncated = /<IsTruncated>true<\/IsTruncated>/.test(xml)
    const next = xml.match(/<NextContinuationToken>([^<]*)<\/NextContinuationToken>/)
    token = truncated && next ? next[1] : ''
  } while (token)
  return { prefixes, objects }
}

const latestFullDataset = async (requestedDate) => {
  if (requestedDate) return requestedDate
  const { prefixes } = await listS3('graph/', { delimiter: '/' })
  const dates = prefixes
    .map((item) => item.split('/')[1])
    .filter((name) => DATE_RE.test(name))
    .sort()
    .reverse()
  for (const date of dates) {
    const body = await fetchText(`${S3_ORIGIN}/graph/${date}/meta/export.json`)
    if (!body) continue
    const meta = JSON.parse(body)
    const formats = meta.formats || []
    if (meta.flavor !== 'full' || !formats.includes('parquet')) continue
    return date
  }
  throw new Error('no full Software Heritage graph export found')
}

const snapshotObjects = async (date) => {
  const prefix = `graph/${date}/parquet/snapshot/`
  const { objects } = await listS3(prefix)
  const files = objects.filter((item) => item.key.endsWith('.parquet'))
  files.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
  if (files.length === 0) return null
  return { format: 'parquet', prefix, files }
}

const download = async (key, dest) => {
  const url = `${S3_ORIGIN}/${key}`
  const response = await fetch(url, { headers: { 'User-Agent': USER_AGENT } })
  if (!response.ok) throw new Error(`GET ${url} failed: ${response.status}`)
  let received = 0
  const counter = new Transform({
    transform (chunk, _encoding, callback) {
      received += chunk.length
      callback(null, chunk)
    }
  })
  await pipeline(Readable.fromWeb(response.body), counter, fs.createWriteStream(dest))
  return received
}

/** Append one snapshot id per line for one Parquet file. Returns the row count. */
const appendDump = async (dumpPath, outputPath) => {
  const file = await asyncBufferFromFile(dumpPath)
  let pending = ''
  let count = 0
  const flush = () => {
    if (!pending) return
    fs.appendFileSync(outputPath, pending)
    pending = ''
  }
  await parquetRead({
    file,
    columns: ['id'],
    compressors,
    onChunk ({ columnData }) {
      for (const id of columnData) {
        if (typeof id !== 'string' || id.length !== 40) throw new Error(`bad snapshot id: ${id}`)
        pending += `${id}\n`
        count++
      }
      if (pending.length >= (1 << 20)) flush()
    }
  })
  flush()
  return count
}

const loadResume = (file, date) => {
  if (!fs.existsSync(file)) return { done: new Set(), lines: 0 }
  const saved = JSON.parse(fs.readFileSync(file, 'utf8'))
  if (saved.date !== date) {
    throw new Error(`resume file is for ${saved.date}, not ${date}. Re-run with --fresh`)
  }
  return { done: new Set(saved.done || []), lines: saved.lines || 0 }
}

const saveResume = (file, date, done, lines) => {
  const tmp = `${file}.tmp`
  fs.writeFileSync(tmp, JSON.stringify({ date, lines, done: [...done].sort() }))
  fs.renameSync(tmp, file)
}

const run = async () => {
  const args = minimist(process.argv.slice(2), {
    string: ['date', 'output'],
    boolean: ['fresh'],
    alias: { o: 'output' },
    default: { output: DEFAULT_OUTPUT }
  })
  const date = await latestFullDataset(args.date || '')
  const dump = await snapshotObjects(date)
  if (!dump) throw new Error(`no snapshot table in graph/${date}`)

  const outputPath = path.resolve(args.output)
  const resumePath = sidecarPath(outputPath, 'resume.json')
  const exportPath = sidecarPath(outputPath, 'export.txt')
  const limit = args.limit === undefined ? Infinity : Number(args.limit)
  if (args.limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
    throw new Error('--limit must be a positive integer')
  }

  if (args.fresh) {
    for (const file of [outputPath, resumePath, `${resumePath}.tmp`, exportPath]) {
      if (fs.existsSync(file)) fs.unlinkSync(file)
    }
  } else if (fs.existsSync(outputPath) && !fs.existsSync(resumePath)) {
    throw new Error(`${outputPath} exists without a resume file. Re-run with --fresh`)
  }

  const resume = loadResume(resumePath, date)
  const done = resume.done
  let lines = resume.lines
  const pending = dump.files.filter((item) => !done.has(item.key)).slice(0, limit)
  const dumpBytes = dump.files.reduce((sum, item) => sum + item.size, 0)
  log(
    'dataset', date,
    'format', dump.format,
    'files', dump.files.length,
    'dump GiB', (dumpBytes / 1024 ** 3).toFixed(2),
    'pending', pending.length,
    'output', outputPath
  )

  const tmpDir = await fs.promises.mkdtemp(path.join(os.tmpdir(), 'swh-snapshot-'))
  try {
    let index = 0
    for (const item of pending) {
      index++
      const dest = path.join(tmpDir, path.basename(item.key))
      log('download', `${index}/${pending.length}`, item.key)
      try {
        await download(item.key, dest)
        const count = await appendDump(dest, outputPath)
        lines += count
        done.add(item.key)
        saveResume(resumePath, date, done, lines)
        log('kept', count, 'lines', lines)
      } finally {
        if (fs.existsSync(dest)) fs.unlinkSync(dest)
      }
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }

  const complete = dump.files.every((item) => done.has(item.key))
  if (!complete) {
    log('partial extract.', dump.files.length - done.size, 'dump files left. re-run to continue')
    return
  }
  fs.writeFileSync(exportPath, [
    `date=${date}`,
    `objects=${lines}`,
    `s3=s3://softwareheritage/graph/${date}/${dump.format}/snapshot/`,
    ''
  ].join('\n'))
  log('wrote', lines, 'lines to', outputPath)
}

if (esMain(import.meta)) {
  run().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}

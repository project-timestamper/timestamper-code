import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { spawn, execFileSync } from 'node:child_process'
import { Readable, Transform } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import minimist from 'minimist'
import esMain from 'es-main'
import { USER_AGENT, log, sidecarPath } from './util.js'

/**
 * Snapshot ids from the Software Heritage graph dump, as a hash list.
 *
 * The snapshot table is the root-digest list. The latest full export publishes
 * it as Parquet (older exports use ORC), about 8 GB and 128 files:
 *   s3://softwareheritage/graph/<date>/{parquet,orc}/snapshot/
 * The rest of the export is tens of terabytes and is not read.
 *
 * Output is one snapshot id per line. The SWHID is `swh:1:snp:` plus that id.
 *
 * Partition and stamp with column 0, prefix length 4:
 *   node partition-column.js software_heritage_hashes.txt -n 0 -s 4 -c software_heritage
 *
 * Requires Python 3 with pyarrow:
 *   python3 -m pip install pyarrow
 *
 *   node softwareheritage.js
 *   node softwareheritage.js --date 2026-11-12 --output software_heritage_hashes.txt
 *   node softwareheritage.js --limit 1 --fresh --output /tmp/swh_hashes.txt
 */

const S3_ORIGIN = 'https://softwareheritage.s3.amazonaws.com'
const DEFAULT_OUTPUT = 'software_heritage_hashes.txt'
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/

const EXTRACT_PY = `
import sys
path, dest = sys.argv[1], sys.argv[2]
out = open(dest, "ab")
chunk = bytearray()

def emit(value):
    global chunk
    if len(value) != 40:
        raise SystemExit("bad snapshot id length: %r" % (value,))
    line = value.encode() + b"\\n"
    chunk += line
    if len(chunk) >= 1 << 20:
        out.write(chunk)
        chunk.clear()

if path.endswith(".parquet"):
    import pyarrow.parquet as pq
    src = pq.ParquetFile(path)
    groups = range(src.num_row_groups)
    def column(i):
        return src.read_row_group(i, columns=["id"]).column("id")
elif path.endswith(".orc"):
    import pyarrow.orc as orc
    src = orc.ORCFile(path)
    groups = range(src.nstripes)
    def column(i):
        return src.read_stripe(i).column("id")
else:
    raise SystemExit("unsupported dump file: %s" % (path,))

count = 0
for i in groups:
    for value in column(i).to_pylist():
        emit(value)
        count += 1
if chunk:
    out.write(chunk)
out.close()
sys.stdout.write(str(count))
`

const pythonBin = () => process.env.PYTHON || 'python3'

const ensurePyarrow = (python) => {
  try {
    execFileSync(python, ['-c', 'import pyarrow.parquet'], { stdio: 'ignore' })
  } catch {
    throw new Error(
      `${python} cannot import pyarrow. Install it with: ${python} -m pip install pyarrow`
    )
  }
}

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
    if (meta.flavor !== 'full') continue
    if (!formats.includes('parquet') && !formats.includes('orc')) continue
    return date
  }
  throw new Error('no full Software Heritage graph export found')
}

const snapshotObjects = async (date) => {
  for (const format of ['parquet', 'orc']) {
    const prefix = `graph/${date}/${format}/snapshot/`
    const { objects } = await listS3(prefix)
    const files = objects.filter((item) => item.key.endsWith(`.${format}`))
    if (files.length > 0) {
      files.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
      return { format, prefix, files }
    }
  }
  return null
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

/** Append one snapshot id per line for one dump file. Returns the row count. */
const appendDump = (python, dumpPath, outputPath) => new Promise((resolve, reject) => {
  const child = spawn(python, ['-c', EXTRACT_PY, dumpPath, outputPath], {
    stdio: ['ignore', 'pipe', 'inherit']
  })
  const out = []
  let failed = false
  child.on('error', (err) => {
    failed = true
    reject(err)
  })
  child.stdout.on('data', (chunk) => out.push(chunk))
  child.on('close', (code) => {
    if (failed) return
    if (code !== 0) {
      reject(new Error(`pyarrow exited ${code} for ${dumpPath}`))
      return
    }
    const count = Number(Buffer.concat(out).toString())
    if (!Number.isInteger(count)) reject(new Error(`bad row count from ${dumpPath}`))
    else resolve(count)
  })
})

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
  const python = pythonBin()
  ensurePyarrow(python)
  const date = await latestFullDataset(args.date || '')
  const dump = await snapshotObjects(date)
  if (!dump) throw new Error(`no snapshot table in graph/${date}`)

  const outputPath = path.resolve(args.output)
  const resumePath = sidecarPath(outputPath, 'resume.json')
  const exportPath = sidecarPath(outputPath, 'export.txt')
  const limit = args.limit === undefined ? Infinity : Number(args.limit)
  if (!Number.isInteger(limit) || limit < 1) throw new Error('--limit must be a positive integer')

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
        const count = await appendDump(python, dest, outputPath)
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

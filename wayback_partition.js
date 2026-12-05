import fs from 'node:fs'
import path from 'node:path'
import readline from 'node:readline'
import { createHash } from 'node:crypto'
import minimist from 'minimist'
import esMain from 'es-main'
import { stampPartitionDir } from './partition.js'

/**
 * Partition wayback_hashes.txt into binary lookup files.
 *
 * Keeps a row only when the path is {id}/{id}.cdx.gz. Each record is
 * SHA-256(id) || SHA-1(cdx.gz), 52 bytes, sorted by the SHA-256.
 * The file name is the first 4 hex digits of that SHA-256, uppercase.
 * Each partition file is then calendar-stamped, writing <prefix>.ots.
 * The input is opened read-only.
 *
 *   node wayback_partition.js
 *   node wayback_partition.js wayback_hashes.txt -o wayback_cdx
 */

const PREFIX_HEX = 4
const RECORD_BYTES = 52
const SHA1_RE = /^[0-9a-f]{40}$/
const FLUSH_BYTES = 32 * 1024 * 1024
const DEFAULT_INPUT = 'wayback_hashes.txt'
const DEFAULT_OUTPUT = 'wayback_cdx'

const standardId = (pathValue) => {
  const slash = pathValue.indexOf('/')
  if (slash <= 0) return null
  const id = pathValue.slice(0, slash)
  const rest = pathValue.slice(slash + 1)
  if (rest !== `${id}.cdx.gz`) return null
  return id
}

const sortPartition = (file) => {
  const data = fs.readFileSync(file)
  if (data.length % RECORD_BYTES !== 0) {
    throw new Error(`bad record length in ${file}`)
  }
  const count = data.length / RECORD_BYTES
  const records = new Array(count)
  for (let i = 0; i < count; i++) {
    const start = i * RECORD_BYTES
    records[i] = Buffer.from(data.subarray(start, start + RECORD_BYTES))
  }
  records.sort((a, b) => a.compare(b))
  const out = Buffer.allocUnsafe(data.length)
  records.forEach((record, i) => record.copy(out, i * RECORD_BYTES))
  fs.writeFileSync(file, out)
}

const run = async () => {
  const args = minimist(process.argv.slice(2), {
    default: { output: DEFAULT_OUTPUT },
    alias: { o: 'output' },
    string: ['output']
  })
  const inputPath = args._[0] || DEFAULT_INPUT
  const outDir = args.output

  fs.mkdirSync(outDir, { recursive: true })
  for (const name of fs.readdirSync(outDir)) {
    if (new RegExp(`^[0-9A-F]{${PREFIX_HEX}}(\\.ots)?$`).test(name)) {
      fs.unlinkSync(path.join(outDir, name))
    }
  }

  const pending = new Map()
  let pendingBytes = 0
  let kept = 0
  let skipped = 0

  const flush = () => {
    for (const [prefix, chunks] of pending) {
      fs.appendFileSync(path.join(outDir, prefix), Buffer.concat(chunks))
    }
    pending.clear()
    pendingBytes = 0
  }

  const input = fs.createReadStream(inputPath, { flags: 'r' })
  const rl = readline.createInterface({ input, crlfDelay: Infinity })

  for await (const line of rl) {
    const tab = line.indexOf('\t')
    if (tab <= 0) {
      skipped++
      continue
    }
    const id = standardId(line.slice(0, tab))
    const sha1 = line.slice(tab + 1).trim().toLowerCase()
    if (id === null || !SHA1_RE.test(sha1)) {
      skipped++
      continue
    }
    const digest = createHash('sha256').update(id).digest()
    const record = Buffer.allocUnsafe(RECORD_BYTES)
    digest.copy(record, 0)
    record.write(sha1, 32, 20, 'hex')
    const prefix = digest.subarray(0, PREFIX_HEX / 2).toString('hex').toUpperCase()
    if (!pending.has(prefix)) pending.set(prefix, [])
    pending.get(prefix).push(record)
    pendingBytes += RECORD_BYTES
    kept++
    if (pendingBytes >= FLUSH_BYTES) flush()
    if (kept % 1_000_000 === 0) console.log('kept', kept)
  }
  flush()

  const files = fs.readdirSync(outDir).filter((name) => /^[0-9A-F]{4}$/.test(name))
  for (const name of files) sortPartition(path.join(outDir, name))
  console.log('kept', kept, 'skipped', skipped, 'files', files.length, 'dir', outDir)
  console.log('stamping…')
  console.log('stamped', await stampPartitionDir(outDir))
}

if (esMain(import.meta)) {
  run().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}

/**
 * Append-only, hash-chained task archive with content-addressed blobs and
 * explicit commit receipts.
 *
 * Durability contract:
 *  - A record becomes `committed` only after an `archive/commit` record that
 *    covers it has been written and fsynced.
 *  - A crash may leave a valid-but-uncommitted tail. Opening the archive moves
 *    that tail to `quarantine/` and truncates the log back to the last
 *    committed byte; no torn record is ever interpreted as task state.
 *  - Blobs are fsynced before the record that references them is written.
 */
import { open, readFile, rename, rm, stat } from 'node:fs/promises'
import { join } from 'node:path'
import {
  ArchiveError,
  GENESIS,
  SCHEMA_VERSION,
  appendFileSynced,
  atomicWrite,
  canonicalJson,
  ensureDir,
  hashJson,
  newId,
  nowMs,
  parseDecimal,
  pathExists,
  sha256File,
  sha256Hex,
} from './util.js'

const RECORDS = 'records.jsonl'
const INDEX = 'index.json'
const TASK_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/

function assertTaskId(taskId) {
  if (typeof taskId !== 'string' || !TASK_ID_PATTERN.test(taskId)) {
    throw new ArchiveError('BAD_TASK_ID', `unsafe task id: ${JSON.stringify(taskId)}`)
  }
}

function recordFingerprint(record) {
  return {
    v: record.v,
    seq: record.seq,
    id: record.id,
    taskId: record.taskId,
    time: record.time,
    kind: record.kind,
    prev: record.prev,
    payload: record.payload,
    blob: record.blob ?? null,
  }
}

function validateRecordShape(record, expectedSeq, expectedPrev, taskId) {
  if (record === null || typeof record !== 'object' || Array.isArray(record)) {
    return 'record is not an object'
  }
  if (record.v !== SCHEMA_VERSION) return `unsupported record version ${JSON.stringify(record.v)}`
  if (record.taskId !== taskId) return 'record belongs to another task'
  if (typeof record.id !== 'string' || record.id.length === 0) return 'record id missing'
  if (typeof record.kind !== 'string' || record.kind.length === 0) return 'record kind missing'
  if (typeof record.time !== 'number' || !Number.isFinite(record.time)) return 'record time invalid'
  if (record.seq !== expectedSeq) return `sequence mismatch: expected ${expectedSeq}, got ${JSON.stringify(record.seq)}`
  if (record.prev !== expectedPrev) return `prev hash mismatch at seq ${record.seq}`
  if (typeof record.hash !== 'string' || record.hash.length !== 64) return 'record hash missing'
  const actual = hashJson(recordFingerprint(record))
  if (actual !== record.hash) return `hash mismatch at seq ${record.seq}`
  if (record.blob !== undefined) {
    const blob = record.blob
    if (blob === null || typeof blob !== 'object') return 'blob descriptor invalid'
    if (typeof blob.hash !== 'string' || !/^[0-9a-f]{64}$/.test(blob.hash)) return 'blob hash invalid'
    if (typeof blob.bytes !== 'number' || !Number.isSafeInteger(blob.bytes) || blob.bytes < 0) {
      return 'blob byte count invalid'
    }
  }
  try {
    JSON.parse(canonicalJson(record.payload))
  } catch {
    return 'record payload is not lossless JSON'
  }
  return undefined
}

/** Read the raw log, validate the committed prefix, and locate the torn tail. */
function scanLog(buffer, taskId) {
  const records = []
  const errors = []
  let offset = 0
  let lineStart = 0
  let expectedSeq = 1n
  let prev = GENESIS
  /** Byte offset one past the last validated record line. */
  let validEnd = 0

  while (offset < buffer.length) {
    lineStart = offset
    const newline = buffer.indexOf(0x0a, offset)
    if (newline === -1) {
      errors.push({ at: lineStart, reason: 'partial trailing line' })
      break
    }
    const line = buffer.subarray(offset, newline)
    offset = newline + 1
    if (line.length === 0) {
      errors.push({ at: lineStart, reason: 'empty line' })
      break
    }
    let record
    try {
      record = JSON.parse(line.toString('utf8'))
    } catch (error) {
      errors.push({ at: lineStart, reason: `unparseable line: ${error.message}` })
      break
    }
    const problem = validateRecordShape(record, expectedSeq.toString(10), prev, taskId)
    if (problem !== undefined) {
      errors.push({ at: lineStart, reason: problem, seq: record?.seq })
      break
    }
    // A commit must cover the immediately preceding data record.
    if (record.kind === 'archive/commit') {
      const previous = records.at(-1)
      const coversThrough = record.payload?.coversThrough
      const coversHash = record.payload?.coversHash
      const expectedCovers = previous === undefined ? null : previous.seq
      const expectedHash = previous === undefined ? GENESIS : previous.hash
      if (previous?.kind === 'archive/commit') {
        errors.push({ at: lineStart, reason: 'commit record cannot immediately follow another commit' })
        break
      }
      if (coversThrough !== expectedCovers || coversHash !== expectedHash) {
        errors.push({ at: lineStart, reason: 'commit record does not cover the preceding record' })
        break
      }
    }
    records.push(record)
    prev = record.hash
    expectedSeq += 1n
    validEnd = offset
  }

  const lastCommit = records.findLastIndex(record => record.kind === 'archive/commit')
  const committed = lastCommit === -1 ? [] : records.slice(0, lastCommit + 1)
  const uncommitted = lastCommit === -1 ? records : records.slice(lastCommit + 1)
  // Byte offset after the last committed line. Recompute instead of trusting
  // validEnd because a later valid-but-uncommitted line advanced it.
  let committedEnd = 0
  if (lastCommit !== -1) {
    let cursor = 0
    for (let index = 0; index <= lastCommit; index++) {
      const newline = buffer.indexOf(0x0a, cursor)
      cursor = newline + 1
    }
    committedEnd = cursor
  }
  const tail = uncommitted.length > 0 || committedEnd < buffer.length
  return { records, committed, uncommitted, errors, committedEnd, tail }
}

export class TaskArchive {
  /**
   * @param {object} options
   * @param {string} options.dir absolute task directory
   * @param {string} options.taskId stable task identity
   * @param {() => number} [options.clock]
   * @param {boolean} [options.sync] fsync data and commit records (default true)
   * @param {Record<string, Function>} [options.faults] test-only fault injection
   */
  constructor({ dir, taskId, clock, sync = true, faults = {} }) {
    assertTaskId(taskId)
    this.dir = dir
    this.taskId = taskId
    this.clock = typeof clock === 'function' ? clock : nowMs
    this.sync = sync
    this.faults = faults ?? {}
    this.recordsPath = join(dir, RECORDS)
    this.blobsDir = join(dir, 'blobs')
    this.quarantineDir = join(dir, 'quarantine')
    this.indexPath = join(dir, INDEX)
    /** @type {any[]} committed records only */
    this.records = []
    this.watermark = null
    this.incidents = []
    this.openReport = null
    this.bytes = 0
    this.nextSeq = 1n
    this.handle = undefined
    this.pending = []
    this.opened = false
    /** Serializes appends so concurrent tool/command/engine callers cannot
     *  interleave sequence numbers or hash-chain links. */
    this.writeChain = Promise.resolve()
  }

  static async open(options) {
    const archive = new TaskArchive(options)
    await archive.#open()
    return archive
  }

  /** Task directory path. */
  get path() {
    return this.dir
  }

  /** Records appended but not yet covered by a commit. */
  get uncommittedCount() {
    return this.pending.length
  }

  async #open() {
    await ensureDir(this.dir)
    await ensureDir(this.blobsDir)
    await ensureDir(this.quarantineDir)
    const exists = await pathExists(this.recordsPath)
    if (exists) {
      const buffer = await readFile(this.recordsPath)
      const scan = scanLog(buffer, this.taskId)
      this.records = scan.committed
      this.watermark = [...scan.committed].reverse().find(record => record.kind === 'archive/commit') ?? null
      this.nextSeq = BigInt(this.records.length + 1)
      this.bytes = scan.committedEnd
      // A parse/shape failure inside the scanned prefix is corruption, not a
      // benign torn tail. Keep it visible on every later verify() call even
      // though the unusable suffix has been quarantined.
      this.openReport = {
        corruption: scan.errors.some(error => !/partial trailing line/.test(error.reason ?? '')),
        errors: scan.errors,
        quarantinedBytes: buffer.length - scan.committedEnd,
        recoveredAt: this.clock(),
      }
      if (scan.tail) {
        await this.#quarantineTail(buffer.subarray(scan.committedEnd), {
          reason: 'uncommitted or torn tail',
          errors: scan.errors,
          validUncommitted: scan.uncommitted.length,
        })
        await this.#truncateToCommitted()
      } else if (scan.errors.length > 0) {
        // Errors before any committed boundary leave an archive with no valid
        // prefix; quarantine everything so a fresh start cannot reuse fragments.
        if (this.records.length === 0 && buffer.length > 0) {
          await this.#quarantineTail(buffer, { reason: 'unusable log prefix', errors: scan.errors })
          await this.#truncateToCommitted()
        }
      }
    }
    this.handle = await open(this.recordsPath, 'a')
    this.opened = true
    if (this.incidents.length > 0) {
      // Persist the recovery event itself through the ordinary commit path so
      // later readers can explain the quarantine.
      await this.append([{
        kind: 'archive/recovered',
        payload: {
          incidents: this.incidents.map(incident => ({ ...incident })),
          recoveredAt: this.clock(),
        },
      }])
    }
  }

  async #quarantineTail(bytes, { reason, errors, validUncommitted = 0 }) {
    if (bytes.length === 0) return
    const stamp = new Date(this.clock()).toISOString().replace(/[:.]/g, '-')
    const base = `${stamp}-${this.records.length}`
    const tailPath = join(this.quarantineDir, `${base}.tail`)
    const metaPath = join(this.quarantineDir, `${base}.json`)
    await atomicWrite(tailPath, bytes, { sync: this.sync })
    const incident = {
      at: this.clock(),
      reason,
      bytes: bytes.length,
      validUncommitted,
      errors,
      tailPath,
      lastCommittedSeq: this.records.at(-1)?.seq ?? null,
    }
    await atomicWrite(metaPath, `${canonicalJson(incident)}\n`, { sync: this.sync })
    await appendFileSynced(join(this.quarantineDir, 'recovery.jsonl'), `${canonicalJson(incident)}\n`)
    this.incidents.push(incident)
  }

  async #truncateToCommitted() {
    const handle = await open(this.recordsPath, 'r+')
    try {
      await handle.truncate(this.bytes)
      await handle.sync()
    } finally {
      await handle.close()
    }
  }

  /** Close the append handle. Idempotent. */
  async close() {
    await this.writeChain.catch(() => undefined)
    if (!this.opened) return
    this.opened = false
    const handle = this.handle
    this.handle = undefined
    if (handle !== undefined) await handle.close()
  }

  #checkOpen() {
    if (!this.opened || this.handle === undefined) {
      throw new ArchiveError('ARCHIVE_CLOSED', 'archive is not open')
    }
  }

  /**
   * Append entries and (by default) a commit record covering them.
   * @param {Array<{kind: string, payload: object, blob?: {data: string|Uint8Array, mediaType?: string}}>} entries
   * @param {{commit?: boolean}} [options]
   */
  async append(entries, { commit = true } = {}) {
    const run = this.writeChain.then(() => this.#appendInternal(entries, { commit }))
    this.writeChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #appendInternal(entries, { commit = true } = {}) {
    this.#checkOpen()
    if (!Array.isArray(entries) || entries.length === 0) {
      if (!commit) throw new ArchiveError('EMPTY_APPEND', 'append requires at least one entry')
      // An empty commit is legal only to anchor recovery; reject plain use.
      throw new ArchiveError('EMPTY_APPEND', 'append requires at least one entry')
    }
    const built = []
    for (const entry of entries) {
      if (entry === null || typeof entry !== 'object') throw new ArchiveError('BAD_ENTRY', 'entry must be an object')
      if (typeof entry.kind !== 'string' || entry.kind.length === 0) {
        throw new ArchiveError('BAD_ENTRY', 'entry.kind is required')
      }
      let blob
      if (entry.blob !== undefined) {
        const data = typeof entry.blob.data === 'string' ? Buffer.from(entry.blob.data, 'utf8') : entry.blob.data
        if (!(data instanceof Uint8Array)) {
          throw new ArchiveError('BAD_BLOB', 'blob.data must be a string or Uint8Array')
        }
        blob = await this.putBlob(data, entry.blob.mediaType)
      }
      built.push({ kind: entry.kind, payload: entry.payload ?? null, blob })
    }

    const previous = this.records.at(-1)
    let prevHash = previous?.hash ?? GENESIS
    let seq = this.nextSeq
    const appended = []
    for (const entry of built) {
      const record = {
        v: SCHEMA_VERSION,
        seq: seq.toString(10),
        id: newId('rec'),
        taskId: this.taskId,
        time: this.clock(),
        kind: entry.kind,
        prev: prevHash,
        payload: entry.payload,
        ...(entry.blob === undefined ? {} : { blob: entry.blob }),
      }
      record.hash = hashJson(recordFingerprint(record))
      validateRecordOrThrow(record, seq.toString(10), prevHash, this.taskId)
      appended.push(record)
      prevHash = record.hash
      seq += 1n
    }

    const dataText = appended.map(record => `${JSON.stringify(record)}\n`).join('')
    this.faults.beforeWrite?.(appended)
    await this.handle.writeFile(dataText)
    if (this.sync) await this.handle.sync()
    this.faults.afterDataSync?.(appended)

    const dataBytes = Buffer.byteLength(dataText)
    let receipt = null
    if (commit) {
      receipt = this.#makeCommit(appended, prevHash, seq)
      validateRecordOrThrow(receipt, receipt.seq, prevHash, this.taskId)
      this.faults.beforeCommitWrite?.(receipt)
      const commitText = `${JSON.stringify(receipt)}\n`
      await this.handle.writeFile(commitText)
      if (this.sync) await this.handle.sync()
      this.faults.afterCommitSync?.(receipt)
      this.records.push(...appended, receipt)
      this.bytes += dataBytes + Buffer.byteLength(commitText)
      this.nextSeq = seq + 1n
      this.pending = []
      this.watermark = receipt
    } else {
      this.records.push(...appended)
      this.pending.push(...appended)
      this.bytes += dataBytes
      this.nextSeq = seq
    }
    return { records: appended, receipt }
  }

  #makeCommit(dataRecords, prevHash, seq) {
    const covers = dataRecords.at(-1)
    const receipt = {
      v: SCHEMA_VERSION,
      seq: seq.toString(10),
      id: newId('rec'),
      taskId: this.taskId,
      time: this.clock(),
      kind: 'archive/commit',
      prev: prevHash,
      payload: {
        coversThrough: covers?.seq ?? null,
        coversHash: covers?.hash ?? prevHash,
        coversCount: dataRecords.length,
        committedAt: this.clock(),
      },
    }
    receipt.hash = hashJson(recordFingerprint(receipt))
    return receipt
  }

  /** Commit all records written since the last commit (used by stream capture). */
  async commit() {
    const run = this.writeChain.then(() => this.#commitInternal())
    this.writeChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #commitInternal() {
    this.#checkOpen()
    if (this.pending.length === 0) return this.watermark
    const previous = this.records.at(-1)
    const prevHash = previous?.hash ?? GENESIS
    const seq = this.nextSeq
    // The commit must cover the last data record, not itself.
    const dataTail = this.pending.at(-1)
    const receipt = {
      v: SCHEMA_VERSION,
      seq: seq.toString(10),
      id: newId('rec'),
      taskId: this.taskId,
      time: this.clock(),
      kind: 'archive/commit',
      prev: prevHash,
      payload: {
        coversThrough: dataTail.seq,
        coversHash: dataTail.hash,
        coversCount: this.pending.length,
        committedAt: this.clock(),
      },
    }
    receipt.hash = hashJson(recordFingerprint(receipt))
    const text = `${JSON.stringify(receipt)}\n`
    this.faults.beforeCommitWrite?.(receipt)
    await this.handle.writeFile(text)
    if (this.sync) await this.handle.sync()
    this.faults.afterCommitSync?.(receipt)
    this.records.push(receipt)
    this.bytes += Buffer.byteLength(text)
    this.nextSeq += 1n
    this.pending = []
    this.watermark = receipt
    return receipt
  }

  /** Store content-addressed bytes before referencing them. */
  async putBlob(data, mediaType = 'application/octet-stream') {
    const buffer = typeof data === 'string' ? Buffer.from(data, 'utf8') : Buffer.from(data)
    const hash = sha256Hex(buffer)
    const shard = join(this.blobsDir, hash.slice(0, 2))
    const target = join(shard, hash)
    if (await pathExists(target)) {
      const info = await stat(target)
      if (info.size !== buffer.length) {
        throw new ArchiveError('BLOB_COLLISION', `existing blob ${hash} has size ${info.size}, expected ${buffer.length}`)
      }
      return { hash, bytes: buffer.length, mediaType }
    }
    await ensureDir(shard)
    const temp = join(shard, `.${hash}.${process.pid}.${Date.now()}.tmp`)
    const handle = await open(temp, 'w')
    try {
      await handle.writeFile(buffer)
      if (this.sync) await handle.sync()
    } finally {
      await handle.close()
    }
    try {
      await rename(temp, target)
    } finally {
      await rm(temp, { force: true })
    }
    return { hash, bytes: buffer.length, mediaType }
  }

  async readBlob(hash) {
    if (typeof hash !== 'string' || !/^[0-9a-f]{64}$/.test(hash)) {
      throw new ArchiveError('BAD_BLOB_HASH', `invalid blob hash ${JSON.stringify(hash)}`)
    }
    const file = join(this.blobsDir, hash.slice(0, 2), hash)
    const data = await readFile(file)
    const actual = sha256Hex(data)
    if (actual !== hash) {
      throw new ArchiveError('BLOB_CORRUPT', `blob ${hash} failed verification (actual ${actual})`)
    }
    return data
  }

  async blobPath(hash) {
    if (typeof hash !== 'string' || !/^[0-9a-f]{64}$/.test(hash)) {
      throw new ArchiveError('BAD_BLOB_HASH', `invalid blob hash ${JSON.stringify(hash)}`)
    }
    return join(this.blobsDir, hash.slice(0, 2), hash)
  }

  async readIndex() {
    try {
      return JSON.parse(await readFile(this.indexPath, 'utf8'))
    } catch (error) {
      if (error?.code === 'ENOENT') return undefined
      return undefined
    }
  }

  async writeIndex(value) {
    await atomicWrite(this.indexPath, `${canonicalJson(value)}\n`, { sync: this.sync })
  }

  /**
   * Verify the committed chain and every referenced blob without repairing.
   * @param {{blobs?: boolean}} [options]
   */
  async verify({ blobs = true } = {}) {
    const result = {
      ok: false,
      taskId: this.taskId,
      records: 0,
      commits: 0,
      watermark: this.watermark?.id ?? null,
      uncommittedBytes: 0,
      blobsChecked: 0,
      errors: [],
    }
    let buffer
    try {
      buffer = await readFile(this.recordsPath)
    } catch (error) {
      result.errors.push({ code: 'READ_FAILED', message: error.message })
      return result
    }
    const scan = scanLog(buffer, this.taskId)
    if (this.openReport?.corruption) {
      result.errors.push({
        code: 'CORRUPTION_RECOVERED',
        message: 'A corrupt committed suffix was quarantined when the archive was opened; inspect quarantine/ for raw bytes.',
        details: this.openReport.errors,
      })
    }
    result.records = scan.committed.length
    result.commits = scan.committed.filter(record => record.kind === 'archive/commit').length
    result.uncommittedBytes = buffer.length - scan.committedEnd
    for (const error of scan.errors) result.errors.push({ code: 'LOG_PARSE', ...error })
    if (scan.uncommitted.length > 0) {
      result.errors.push({
        code: 'UNCOMMITTED_TAIL',
        message: `${scan.uncommitted.length} valid record(s) after the last commit are not committed`,
      })
    }
    if (blobs) {
      const seen = new Set()
      for (const record of scan.committed) {
        for (const ref of payloadBlobRefs(record)) {
          if (seen.has(ref.hash)) continue
          seen.add(ref.hash)
          result.blobsChecked += 1
          try {
            const file = join(this.blobsDir, ref.hash.slice(0, 2), ref.hash)
            const info = await stat(file)
            if (info.size !== ref.bytes) {
              result.errors.push({ code: 'BLOB_SIZE', seq: record.seq, hash: ref.hash })
              continue
            }
            const actual = await sha256File(file)
            if (actual !== ref.hash) {
              result.errors.push({ code: 'BLOB_HASH', seq: record.seq, hash: ref.hash, actual })
            }
          } catch (error) {
            result.errors.push({ code: 'BLOB_MISSING', seq: record.seq, hash: ref.hash, message: error.message })
          }
        }
      }
    }
    result.ok = result.errors.length === 0
    return result
  }
}

function validateRecordOrThrow(record, expectedSeq, expectedPrev, taskId) {
  const problem = validateRecordShape(record, expectedSeq, expectedPrev, taskId)
  if (problem !== undefined) throw new ArchiveError('RECORD_INVALID', problem)
}

/** Collect content-addressed blob references carried inside a record payload. */
function payloadBlobRefs(record) {
  const refs = []
  if (record.blob !== undefined) refs.push(record.blob)
  const payload = record.payload
  if (payload === null || typeof payload !== 'object') return refs
  const add = value => {
    if (value === null || typeof value !== 'object') return
    if (typeof value.hash === 'string' && /^[0-9a-f]{64}$/.test(value.hash)
      && typeof value.bytes === 'number' && Number.isSafeInteger(value.bytes)) {
      refs.push({ hash: value.hash, bytes: value.bytes })
    }
  }
  add(payload.outputRef)
  add(payload.blob)
  for (const evidence of Array.isArray(payload.evidence) ? payload.evidence : []) {
    const details = evidence?.details
    if (details === null || typeof details !== 'object') continue
    if (typeof details.blob === 'string' && /^[0-9a-f]{64}$/.test(details.blob)
      && typeof details.bytes === 'number' && Number.isSafeInteger(details.bytes)) {
      refs.push({ hash: details.blob, bytes: details.bytes })
    } else {
      add(details.blob)
    }
  }
  return refs
}

/** List task directory names under a data root without opening them. */
export async function listTaskIds(dataRoot) {
  const tasksDir = join(dataRoot, 'tasks')
  try {
    const { readdir } = await import('node:fs/promises')
    const entries = await readdir(tasksDir, { withFileTypes: true })
    return entries.filter(entry => entry.isDirectory() && TASK_ID_PATTERN.test(entry.name)).map(entry => entry.name)
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
}

export { parseDecimal }

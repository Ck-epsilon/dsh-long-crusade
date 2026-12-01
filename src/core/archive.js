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
import { hostname } from 'node:os'
import { open, readFile, realpath, rename, rm, stat, utimes } from 'node:fs/promises'
import { join, resolve as resolvePath } from 'node:path'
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
const LOCK = 'writer.lock'
const DEFAULT_LOCK_STALE_MS = 60_000
/** Process-local writer ownership, keyed by resolved task directory. */
const localWriters = new Map()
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
   * @param {'write'|'read'} [options.mode] writer/recovery vs non-mutating reader
   * @param {boolean} [options.lock] acquire the cross-process writer lease (write mode)
   * @param {number} [options.lockStaleMs] stale lease threshold
   * @param {Record<string, Function>} [options.faults] test-only fault injection
   */
  constructor({ dir, taskId, clock, sync = true, mode = 'write', lock = true, lockStaleMs = DEFAULT_LOCK_STALE_MS, faults = {} }) {
    assertTaskId(taskId)
    if (mode !== 'write' && mode !== 'read') throw new ArchiveError('BAD_MODE', `unknown archive mode ${JSON.stringify(mode)}`)
    this.dir = dir
    this.taskId = taskId
    this.clock = typeof clock === 'function' ? clock : nowMs
    this.sync = sync
    this.mode = mode
    this.useLock = lock && mode === 'write'
    this.lockStaleMs = lockStaleMs
    this.faults = faults ?? {}
    this.recordsPath = join(dir, RECORDS)
    this.blobsDir = join(dir, 'blobs')
    this.quarantineDir = join(dir, 'quarantine')
    this.indexPath = join(dir, INDEX)
    this.lockPath = join(dir, LOCK)
    this.lockHandle = undefined
    this.lockToken = undefined
    this.lockTimer = undefined
    this.poisoned = false
    this.leaseLost = false
    this.heartbeatFailures = 0
    /** Blob hashes verified once in this process; CAS files are immutable. */
    this.verifiedBlobs = new Map()
    this.appendListeners = new Set()
    /** @type {any[]} committed records only */
    this.records = []
    this.watermark = null
    this.incidents = []
    this.openReport = null
    this.bytes = 0
    /** Byte offset of the last committed record; append rollback returns here. */
    this.committedBytes = 0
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
    try {
      await archive.#open()
      return archive
    } catch (error) {
      try { await archive.close() } catch { await archive.#releaseLock() }
      throw error
    }
  }

  get readOnly() {
    return this.mode === 'read'
  }

  /** Observe every committed append on this writer (engine state sync). */
  onAppend(listener) {
    if (typeof listener !== 'function') throw new ArchiveError('BAD_LISTENER', 'append listener must be a function')
    this.appendListeners.add(listener)
    return () => this.appendListeners.delete(listener)
  }

  #emitAppend(result) {
    for (const listener of this.appendListeners) {
      try { listener(result) } catch { /* observers must not break durability */ }
    }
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
    await this.#canonicalizeDir()
    if (this.mode === 'write') {
      if (this.useLock) await this.#acquireLock()
      await ensureDir(this.blobsDir)
      await ensureDir(this.quarantineDir)
    }
    const exists = await pathExists(this.recordsPath)
    if (!exists && this.mode === 'read') {
      throw new ArchiveError('ARCHIVE_NOT_FOUND', `task archive ${this.taskId} does not exist`)
    }
    if (exists) {
      const buffer = await readFile(this.recordsPath)
      const scan = scanLog(buffer, this.taskId)
      this.records = scan.committed
      this.watermark = [...scan.committed].reverse().find(record => record.kind === 'archive/commit') ?? null
      this.nextSeq = BigInt(this.records.length + 1)
      this.bytes = scan.committedEnd
      this.committedBytes = scan.committedEnd
      // A parse/shape failure inside the scanned prefix is corruption, not a
      // benign torn tail. Keep it visible on every later verify() call even
      // though the unusable suffix has been quarantined.
      this.openReport = {
        corruption: scan.errors.some(error => !/partial trailing line/.test(error.reason ?? '')),
        errors: scan.errors,
        uncommittedBytes: buffer.length - scan.committedEnd,
        quarantinedBytes: this.mode === 'write' ? buffer.length - scan.committedEnd : 0,
        readOnly: this.mode === 'read',
        recoveredAt: this.clock(),
      }
      if (this.mode === 'write' && scan.tail) {
        await this.#quarantineTail(buffer.subarray(scan.committedEnd), {
          reason: 'uncommitted or torn tail',
          errors: scan.errors,
          validUncommitted: scan.uncommitted.length,
        })
        await this.#truncateToCommitted()
      } else if (this.mode === 'write' && scan.errors.length > 0) {
        // Errors before any committed boundary leave an archive with no valid
        // prefix; quarantine everything so a fresh start cannot reuse fragments.
        if (this.records.length === 0 && buffer.length > 0) {
          await this.#quarantineTail(buffer, { reason: 'unusable log prefix', errors: scan.errors })
          await this.#truncateToCommitted()
        }
      }
    }
    if (this.mode === 'write') {
      // Create the log lazily. An unknown-id load or a failed create must not
      // leave an empty records.jsonl that listTaskIds would treat as a task.
      if (exists) this.handle = await open(this.recordsPath, 'a')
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
    } else {
      this.opened = true
    }
  }

  async #canonicalizeDir() {
    const absolute = resolvePath(this.dir)
    if (this.mode === 'write') await ensureDir(absolute)
    let canonical = absolute
    try {
      canonical = await realpath(absolute)
    } catch (error) {
      if (this.mode === 'read') throw error
    }
    if (canonical !== this.dir) {
      this.dir = canonical
      this.recordsPath = join(canonical, RECORDS)
      this.blobsDir = join(canonical, 'blobs')
      this.quarantineDir = join(canonical, 'quarantine')
      this.indexPath = join(canonical, INDEX)
      this.lockPath = join(canonical, LOCK)
    }
  }

  async #acquireLock() {
    const key = this.dir
    if (localWriters.has(key)) {
      throw new ArchiveError('ARCHIVE_LOCKED', `task ${this.taskId} already has a writer in this process`)
    }
    // Reserve the in-process slot before the first await. Without this, two
    // concurrent opens can both pass the check and race to create the lock.
    localWriters.set(key, 'reserving')
    this.localWriterKey = key
    const token = `${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`
    try {
    for (let attempt = 0; attempt < 2; attempt++) {
      let handle
      try {
        handle = await open(this.lockPath, 'wx')
      } catch (error) {
        if (error?.code !== 'EEXIST') throw error
        let info
        try { info = JSON.parse(await readFile(this.lockPath, 'utf8')) } catch { info = undefined }
        let stale = false
        let old = false
        let age = 0
        try {
          const st = await stat(this.lockPath)
          age = this.clock() - st.mtimeMs
          old = age > this.lockStaleMs
          if (old) stale = true
        } catch { stale = true }
        // A fresh but not-yet-written lock body is an in-flight owner, not a
        // stale lock. Only an empty/partial file whose mtime is old is stale.
        if (info === undefined && !old) stale = false
        if (info && info.hostname === hostname() && typeof info.pid === 'number') {
          let ownerAlive = false
          try {
            process.kill(info.pid, 0)
            ownerAlive = true
          } catch (error) {
            // EPERM means the process exists but is not signalable; only ESRCH
            // proves the owner is gone. Treating EPERM as stale would allow a
            // second writer to steal a live lease.
            if (error?.code === 'ESRCH') stale = true
          }
          // A live same-host writer wins over an old mtime (event-loop stall,
          // laptop sleep, debugger pause). The heartbeat is only a fallback for
          // a process that cannot be probed.
          if (ownerAlive && age <= this.lockStaleMs * 5) stale = false
        }
        if (!stale) throw new ArchiveError('ARCHIVE_LOCKED', `task ${this.taskId} is owned by pid ${info?.pid ?? 'unknown'} (${info?.hostname ?? 'unknown'})`)
        // Re-check the token immediately before removal to narrow the stale-
        // steal race. A full compare-and-swap would need a separate lock; this
        // keeps a concurrent fresh owner from being removed by a stale reader
        // except in a tiny window.
        let current
        try { current = JSON.parse(await readFile(this.lockPath, 'utf8')) } catch { current = undefined }
        if (current !== undefined && current.token !== info?.token) continue
        await rm(this.lockPath, { force: true })
        continue
      }
      this.lockHandle = handle
      const body = canonicalJson({ pid: process.pid, hostname: hostname(), token, startedAt: this.clock() })
      await handle.writeFile(body)
      if (this.sync) await handle.sync()
      this.lockToken = token
      localWriters.set(key, token)
      this.lockTimer = setInterval(() => {
        void (async () => {
          try {
            const info = JSON.parse(await readFile(this.lockPath, 'utf8'))
            if (info?.token !== this.lockToken) {
              this.leaseLost = true
              if (this.lockTimer !== undefined) clearInterval(this.lockTimer)
              this.lockTimer = undefined
              return
            }
            const now = new Date(this.clock())
            await utimes(this.lockPath, now, now)
            this.heartbeatFailures = 0
          } catch (error) {
            this.heartbeatFailures += 1
            // A missing lock proves takeover. A transient AV/indexer read error
            // is retried; after repeated failures fail closed rather than write
            // without a lease.
            if (error?.code === 'ENOENT' || this.heartbeatFailures >= 3) {
              this.leaseLost = true
              if (this.lockTimer !== undefined) clearInterval(this.lockTimer)
              this.lockTimer = undefined
            }
          }
        })()
      }, Math.max(1000, Math.floor(this.lockStaleMs / 3)))
      this.lockTimer.unref?.()
      return
    }
    throw new ArchiveError('ARCHIVE_LOCKED', `could not acquire writer lease for ${this.taskId}`)
    } catch (error) {
      if (this.lockHandle !== undefined) {
        try { await this.lockHandle.close() } catch { /* gone */ }
        this.lockHandle = undefined
        try { await rm(this.lockPath, { force: true }) } catch { /* gone */ }
      }
      if (localWriters.get(key) === 'reserving') localWriters.delete(key)
      if (this.localWriterKey === key && this.lockToken === undefined) this.localWriterKey = undefined
      throw error
    }
  }

  async #releaseLock() {
    if (this.lockTimer !== undefined) clearInterval(this.lockTimer)
    this.lockTimer = undefined
    if (this.lockHandle !== undefined) {
      try { await this.lockHandle.close() } catch { /* gone */ }
      this.lockHandle = undefined
    }
    if (this.lockToken !== undefined) {
      try {
        const info = JSON.parse(await readFile(this.lockPath, 'utf8'))
        if (info?.token === this.lockToken) await rm(this.lockPath, { force: true })
      } catch { /* already gone */ }
      this.lockToken = undefined
    }
    if (this.localWriterKey === this.dir) {
      localWriters.delete(this.dir)
      this.localWriterKey = undefined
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
    if (!this.opened) { await this.#releaseLock(); return }
    this.opened = false
    this.appendListeners.clear()
    const handle = this.handle
    this.handle = undefined
    try {
      if (handle !== undefined) await handle.close()
    } finally {
      await this.#releaseLock()
    }
  }

  #checkOpen() {
    if (!this.opened) throw new ArchiveError('ARCHIVE_CLOSED', 'archive is not open')
  }

  async #ensureHandle() {
    this.#checkOpen()
    if (this.mode !== 'write' || this.handle !== undefined) return
    this.handle = await open(this.recordsPath, 'a')
  }

  #checkWritable() {
    this.#checkOpen()
    if (this.mode !== 'write') throw new ArchiveError('ARCHIVE_READ_ONLY', 'archive was opened read-only')
    if (this.poisoned) throw new ArchiveError('ARCHIVE_POISONED', 'archive needs to be reopened after a failed write')
    if (this.leaseLost) throw new ArchiveError('ARCHIVE_LOCK_LOST', 'writer lease was taken over; reopen before writing')
    if (this.handle === undefined) throw new ArchiveError('ARCHIVE_CLOSED', 'archive writer is not open')
  }

  /**
   * Append entries and (by default) a commit record covering them.
   * @param {Array<{kind: string, payload: object, blob?: {data: string|Uint8Array, mediaType?: string}}>} entries
   * @param {{commit?: boolean}} [options]
   */
  async append(entries, { commit = true } = {}) {
    const run = this.writeChain.then(async () => {
      this.#checkOpen()
      await this.#ensureHandle()
      return this.#appendInternal(entries, { commit })
    })
    this.writeChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #appendInternal(entries, { commit = true } = {}) {
    this.#checkWritable()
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
    const dataBytes = Buffer.byteLength(dataText)
    let dataAttempted = false
    let dataWritten = false
    let commitWritten = false
    let receipt = null
    try {
      this.faults.beforeWrite?.(appended)
      dataAttempted = true
      await this.handle.writeFile(dataText)
      dataWritten = true
      if (this.sync) await this.handle.sync()
      this.faults.afterDataSync?.(appended)

      if (commit) {
        receipt = this.#makeCommit(appended, prevHash, seq)
        validateRecordOrThrow(receipt, receipt.seq, prevHash, this.taskId)
        this.faults.beforeCommitWrite?.(receipt)
        const commitText = `${JSON.stringify(receipt)}\n`
        await this.handle.writeFile(commitText)
        commitWritten = true
        if (this.sync) await this.handle.sync()
        this.faults.afterCommitSync?.(receipt)
        this.records.push(...appended, receipt)
        this.bytes += dataBytes + Buffer.byteLength(commitText)
        this.committedBytes = this.bytes
        this.nextSeq = seq + 1n
        this.pending = []
        this.watermark = receipt
        this.#emitAppend({ records: appended, receipt })
      } else {
        this.records.push(...appended)
        this.pending.push(...appended)
        this.bytes += dataBytes
        this.nextSeq = seq
      }
      return { records: appended, receipt }
    } catch (error) {
      // If bytes reached the log but no commit receipt can be returned, the
      // in-process state still points at the committed prefix. Leaving those
      // bytes in place would let the next append reuse seq/prev and corrupt the
      // chain; truncate them. If the commit line was written, we cannot know
      // whether it survived, so poison the writer instead of guessing.
      if (commitWritten) {
        this.poisoned = true
      } else if (dataAttempted) {
        try {
          await this.#rollbackToCommitted()
        } catch (rollbackError) {
          this.poisoned = true
          error.rollbackError = rollbackError
        }
      }
      throw error
    }
  }

  async #rollbackToCommitted() {
    if (this.pending.length > 0) {
      // A separate commit() owns records written with commit:false; do not
      // truncate them under its feet.
      this.poisoned = true
      throw new ArchiveError('ARCHIVE_POISONED', 'cannot roll back while uncommitted pending records exist')
    }
    const handle = await open(this.recordsPath, 'r+')
    try {
      await handle.truncate(this.committedBytes)
      await handle.sync()
    } finally {
      await handle.close()
    }
    this.bytes = this.committedBytes
    this.nextSeq = BigInt(this.records.length + 1)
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
    await this.#ensureHandle()
    this.#checkWritable()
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
    const covered = [...this.pending]
    let commitWritten = false
    try {
      this.faults.beforeCommitWrite?.(receipt)
      await this.handle.writeFile(text)
      commitWritten = true
      if (this.sync) await this.handle.sync()
      this.faults.afterCommitSync?.(receipt)
      this.records.push(receipt)
      this.bytes += Buffer.byteLength(text)
      this.committedBytes = this.bytes
      this.nextSeq += 1n
      this.pending = []
      this.watermark = receipt
      this.#emitAppend({ records: covered, receipt })
      return receipt
    } catch (error) {
      // The pending data records already exist, so a partial commit cannot be
      // safely truncated here without losing their in-memory provenance.
      this.poisoned = true
      if (!commitWritten) error.commitAttempted = true
      throw error
    }
  }

  /** Store content-addressed bytes before referencing them. */
  async putBlob(data, mediaType = 'application/octet-stream') {
    this.#checkOpen()
    if (this.mode !== 'write' || this.poisoned || this.leaseLost) throw new ArchiveError('ARCHIVE_READ_ONLY', 'archive is not writable')
    const buffer = typeof data === 'string' ? Buffer.from(data, 'utf8') : Buffer.from(data)
    const hash = sha256Hex(buffer)
    const shard = join(this.blobsDir, hash.slice(0, 2))
    const target = join(shard, hash)
    if (await pathExists(target)) {
      const info = await stat(target)
      if (info.size !== buffer.length) {
        throw new ArchiveError('BLOB_COLLISION', `existing blob ${hash} has size ${info.size}, expected ${buffer.length}`)
      }
      const actual = await sha256File(target)
      if (actual !== hash) {
        throw new ArchiveError('BLOB_CORRUPT', `existing blob ${hash} failed verification (actual ${actual})`)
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
    const range = await this.readBlobRange(hash, {})
    return range.data
  }

  /** Read a bounded slice without loading a large blob into memory. */
  async readBlobRange(hash, { offset = 0, length } = {}) {
    if (typeof hash !== 'string' || !/^[0-9a-f]{64}$/.test(hash)) {
      throw new ArchiveError('BAD_BLOB_HASH', `invalid blob hash ${JSON.stringify(hash)}`)
    }
    const file = join(this.blobsDir, hash.slice(0, 2), hash)
    const info = await stat(file)
    const start = Number(offset)
    if (!Number.isSafeInteger(start) || start < 0 || start > info.size) {
      throw new ArchiveError('BAD_BLOB_RANGE', `invalid blob offset ${JSON.stringify(offset)} for ${info.size} bytes`)
    }
    const wanted = length === undefined ? info.size - start : Number(length)
    if (!Number.isSafeInteger(wanted) || wanted < 0) {
      throw new ArchiveError('BAD_BLOB_RANGE', `invalid blob length ${JSON.stringify(length)}`)
    }
    const take = Math.min(wanted, info.size - start)
    const handle = await open(file, 'r')
    let data
    try {
      data = Buffer.alloc(take)
      let read = 0
      while (read < take) {
        const result = await handle.read(data, read, take - read, start + read)
        if (result.bytesRead === 0) throw new ArchiveError('BLOB_SHORT_READ', `blob ${hash} ended before its declared range`)
        read += result.bytesRead
      }
    } finally {
      await handle.close()
    }
    const cacheKey = `${hash}:${info.size}:${info.mtimeMs}`
    if (!this.verifiedBlobs.has(cacheKey)) {
      const actual = await sha256File(file)
      if (actual !== hash) {
        throw new ArchiveError('BLOB_CORRUPT', `blob ${hash} failed verification (actual ${actual})`)
      }
      this.verifiedBlobs.set(cacheKey, true)
    }
    return { data, bytes: info.size, offset: start, length: take, eof: start + take >= info.size }
  }

  async blobPath(hash) {
    if (typeof hash !== 'string' || !/^[0-9a-f]{64}$/.test(hash)) {
      throw new ArchiveError('BAD_BLOB_HASH', `invalid blob hash ${JSON.stringify(hash)}`)
    }
    return join(this.blobsDir, hash.slice(0, 2), hash)
  }

  /** Drop old payloads after an engine has folded them into state. Metadata,
   *  hashes, blob refs, and the last `keep` payloads remain for diagnostics. */
  trimPayloads(keep = 64) {
    const retain = Math.max(1, Number(keep) || 1)
    const cutoff = Math.max(0, this.records.length - retain)
    for (let index = 0; index < cutoff; index++) {
      const record = this.records[index]
      if (record !== null && typeof record === 'object' && record.payload !== null) {
        record.payload = null
      }
    }
  }

  /** Read an arbitrary committed record from disk when its payload was trimmed. */
  async readRecord(recordId) {
    if (this.mode === 'write') await this.writeChain.catch(() => undefined)
    if (typeof recordId !== 'string' || recordId === '') {
      throw new ArchiveError('BAD_RECORD_ID', 'record id is required')
    }
    let buffer
    try {
      buffer = await readFile(this.recordsPath)
    } catch (error) {
      throw new ArchiveError('READ_FAILED', error.message)
    }
    const scan = scanLog(buffer, this.taskId)
    return scan.committed.find(record => record.id === recordId) ?? null
  }

  async readIndex() {
    try {
      return JSON.parse(await readFile(this.indexPath, 'utf8'))
    } catch (error) {
      if (error?.code === 'ENOENT') return undefined
      return undefined
    }
  }

  async writeIndex(value, options = {}) {
    if (this.mode === 'write') {
      const run = this.writeChain.then(() => this.#writeIndexInternal(value, options))
      this.writeChain = run.then(() => undefined, () => undefined)
      return run
    }
    return this.#writeIndexInternal(value, options)
  }

  async #writeIndexInternal(value, { allowReadOnly = false } = {}) {
    this.#checkOpen()
    if (this.poisoned || this.leaseLost) throw new ArchiveError('ARCHIVE_READ_ONLY', 'archive is not writable')
    if (this.mode !== 'write' && !allowReadOnly) throw new ArchiveError('ARCHIVE_READ_ONLY', 'archive is not writable')
    await atomicWrite(this.indexPath, `${canonicalJson(value)}\n`, { sync: this.sync })
  }

  /**
   * Verify the committed chain and every referenced blob without repairing.
   * @param {{blobs?: boolean}} [options]
   */
  async verify(options = {}) {
    if (this.mode === 'write') {
      // Enqueue the read on the same chain as appends: a new append cannot
      // start between the snapshot and the read and expose a torn pair.
      const run = this.writeChain.then(() => this.#verifyInternal(options))
      this.writeChain = run.then(() => undefined, () => undefined)
      return run
    }
    return this.#verifyInternal(options)
  }

  async #verifyInternal({ blobs = true } = {}) {
    const result = {
      ok: false,
      warnings: [],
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
        code: this.openReport.readOnly ? 'CORRUPTION_DETECTED' : 'CORRUPTION_RECOVERED',
        message: this.openReport.readOnly
          ? 'A corrupt committed suffix was detected; the archive was opened read-only and was not modified.'
          : 'A corrupt committed suffix was quarantined when the archive was opened; inspect quarantine/ for raw bytes.',
        details: this.openReport.errors,
      })
    }
    result.records = scan.committed.length
    result.commits = scan.committed.filter(record => record.kind === 'archive/commit').length
    result.uncommittedBytes = buffer.length - scan.committedEnd
    const readOnlyTail = this.mode === 'read'
    for (const error of scan.errors) {
      if (readOnlyTail && /partial trailing line/.test(error.reason ?? '')) {
        result.warnings.push({ code: 'PARTIAL_TAIL', ...error })
        continue
      }
      result.errors.push({ code: 'LOG_PARSE', ...error })
    }
    if (scan.uncommitted.length > 0) {
      const item = {
        code: 'UNCOMMITTED_TAIL',
        message: `${scan.uncommitted.length} valid record(s) after the last commit are not committed`,
      }
      if (readOnlyTail) result.warnings.push(item)
      else result.errors.push(item)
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
    const ids = []
    for (const entry of entries) {
      if (!entry.isDirectory() || !TASK_ID_PATTERN.test(entry.name)) continue
      // A crash between directory creation and the first commit can leave a
      // phantom task dir. It is not a task until a non-empty records.jsonl exists.
      const recordsPath = join(tasksDir, entry.name, RECORDS)
      try {
        const handle = await open(recordsPath, 'r')
        let buffer
        try {
          buffer = Buffer.alloc(64 * 1024)
          const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0)
          buffer = buffer.subarray(0, bytesRead)
        } finally {
          await handle.close()
        }
        let scan = scanLog(buffer, entry.name)
        // A task exists only after a committed task/created. The first append
        // is create + commit, so the prefix is normally enough; fall back only
        // for an unusually large first records line.
        if (scan.committed.length === 0 && buffer.length === 64 * 1024) scan = scanLog(await readFile(recordsPath), entry.name)
        if (scan.committed.some(record => record.kind === 'task/created')) ids.push(entry.name)
      } catch { /* no usable log yet */ }
    }
    return ids
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
}

export { parseDecimal }

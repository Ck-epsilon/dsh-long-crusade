/**
 * Small, dependency-free primitives shared by the Long Crusade archive and engine.
 *
 * Everything that enters the archive must be lossless JSON: numbers are finite,
 * big business counters are decimal strings, and canonical serialization makes
 * record hashes reproducible across processes and platforms.
 */
import { createHash, randomUUID } from 'node:crypto'
import { open, mkdir, rename, rm, stat } from 'node:fs/promises'
import { dirname, join } from 'node:path'

export const SCHEMA_VERSION = 1
export const GENESIS = 'GENESIS'

/** A structured failure the engine turns into an explicit task error. */
export class ArchiveError extends Error {
  constructor(code, message, options = undefined) {
    super(message, options)
    this.name = 'ArchiveError'
    this.code = code
  }
}

/** Reject values JSON cannot round-trip without silent loss. */
export function assertJsonValue(value, at = '$') {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ArchiveError('NON_FINITE_NUMBER', `${at} is not a finite number`)
    return
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) assertJsonValue(value[i], `${at}[${i}]`)
    return
  }
  if (typeof value === 'object') {
    const proto = Object.getPrototypeOf(value)
    if (proto !== Object.prototype && proto !== null) {
      throw new ArchiveError('NON_JSON_OBJECT', `${at} is not a plain object`)
    }
    for (const [key, child] of Object.entries(value)) assertJsonValue(child, `${at}.${key}`)
    return
  }
  throw new ArchiveError('NON_JSON_VALUE', `${at} has unsupported type ${typeof value}`)
}

/** Deterministic JSON with lexicographically sorted object keys. */
export function canonicalJson(value) {
  assertJsonValue(value)
  return JSON.stringify(sortValue(value))
}

function sortValue(value) {
  if (Array.isArray(value)) return value.map(sortValue)
  if (value !== null && typeof value === 'object') {
    const out = {}
    for (const key of Object.keys(value).sort()) out[key] = sortValue(value[key])
    return out
  }
  return value
}

export function sha256Hex(data) {
  return createHash('sha256').update(data).digest('hex')
}

export function hashJson(value) {
  return sha256Hex(canonicalJson(value))
}

/** Stream a file through SHA-256 so multi-gigabyte artifacts are never buffered. */
export async function sha256File(filePath) {
  const handle = await open(filePath, 'r')
  try {
    const hash = createHash('sha256')
    const buffer = Buffer.allocUnsafe(1024 * 1024)
    while (true) {
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, null)
      if (bytesRead === 0) break
      hash.update(buffer.subarray(0, bytesRead))
    }
    return hash.digest('hex')
  } finally {
    await handle.close()
  }
}

export function newId(prefix) {
  return `${prefix}-${randomUUID()}`
}

export async function ensureDir(dir) {
  await mkdir(dir, { recursive: true })
}

export async function pathExists(filePath) {
  try {
    await stat(filePath)
    return true
  } catch (error) {
    if (error?.code === 'ENOENT') return false
    throw error
  }
}

/** Write a file durably without exposing a half-written target. */
export async function atomicWrite(filePath, data, { sync = true } = {}) {
  await ensureDir(dirname(filePath))
  const temp = join(dirname(filePath), `.${process.pid}.${randomUUID()}.tmp`)
  const handle = await open(temp, 'w')
  try {
    await handle.writeFile(data)
    if (sync) await handle.sync()
  } finally {
    await handle.close()
  }
  try {
    await rename(temp, filePath)
  } catch (error) {
    // Windows cannot rename over an existing file. A replace is still atomic
    // enough for derived files: remove the old copy first, never the primary log.
    if (error?.code === 'EEXIST' || error?.code === 'EPERM') {
      await rm(filePath, { force: true })
      await rename(temp, filePath)
    } else {
      await rm(temp, { force: true })
      throw error
    }
  }
  if (sync && process.platform !== 'win32') {
    // Directory fsync makes the rename durable on POSIX. Windows has no
    // equivalent operation; file-level sync above is the documented bound.
    try {
      const directory = await open(dirname(filePath), 'r')
      try { await directory.sync() } finally { await directory.close() }
    } catch { /* best effort on filesystems that refuse directory handles */ }
  }
}

/** Append text and fsync exactly that append. */
export async function appendFileSynced(filePath, text) {
  await ensureDir(dirname(filePath))
  const handle = await open(filePath, 'a')
  try {
    await handle.writeFile(text)
    await handle.sync()
  } finally {
    await handle.close()
  }
}

export function parseDecimal(value) {
  if (typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/.test(value)) {
    throw new ArchiveError('BAD_COUNTER', `expected a non-negative decimal string, got ${JSON.stringify(value)}`)
  }
  return BigInt(value)
}

export function formatDecimal(value) {
  const big = typeof value === 'bigint' ? value : BigInt(value)
  if (big < 0n) throw new ArchiveError('BAD_COUNTER', 'counters cannot be negative')
  return big.toString(10)
}

export function nowMs() {
  return Date.now()
}

/** A monotonic-ish wall clock for tests: caller may freeze/inject. */
export function clockOf(value) {
  return typeof value === 'function' ? value : () => Date.now()
}

/** Deep clone for plain JSON data; frozen so callers cannot mutate archived state. */
export function detached(value) {
  return structuredClone(value)
}

export function freezeJson(value) {
  if (value === null || typeof value !== 'object') return value
  if (Array.isArray(value)) {
    for (const entry of value) freezeJson(entry)
    return Object.freeze(value)
  }
  for (const entry of Object.values(value)) freezeJson(entry)
  return Object.freeze(value)
}

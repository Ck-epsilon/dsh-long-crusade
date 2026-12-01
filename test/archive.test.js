import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { TaskArchive } from '../src/core/archive.js'
import { sha256Hex } from '../src/core/util.js'

async function tempDir() {
  return mkdtemp(join(tmpdir(), 'lc-archive-'))
}

function created(overrides = {}) {
  return {
    kind: 'task/created',
    payload: {
      contract: { revision: '1', objective: 'test objective', constraints: [{ id: 'C1', text: 'keep it' }] },
      limits: { maxWorkUnits: null, deadline: null },
      rootSessionId: 'session-root',
      authorizationRef: 'grant-1',
      source: { kind: 'test' },
      createdAt: 1,
      ...overrides,
    },
  }
}

test('archive: commit, reopen, verify, blob round-trip', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-a', sync: false, clock: () => 1000 })
    const first = await archive.append([created()])
    assert.equal(first.receipt.kind, 'archive/commit')
    assert.equal(first.records.length, 1)
    const payload = Buffer.from('hello \u4e16\u754c \u0000 \u{1f680}', 'utf8')
    const blob = await archive.putBlob(payload, 'text/plain')
    const second = await archive.append([{ kind: 'note', payload: { text: 'héllo' }, blob: { data: payload, mediaType: 'text/plain' } }])
    assert.equal(second.receipt.payload.coversCount, 1)
    await archive.close()

    const reopened = await TaskArchive.open({ dir, taskId: 'task-a', sync: false, clock: () => 2000 })
    assert.equal(reopened.records.length, 4)
    assert.equal(reopened.incidents.length, 0)
    const report = await reopened.verify()
    assert.equal(report.ok, true, JSON.stringify(report.errors))
    assert.equal(report.blobsChecked, 1)
    const read = await reopened.readBlob(blob.hash)
    assert.deepEqual(read, payload)
    assert.equal(sha256Hex(read), blob.hash)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: uncommitted tail is quarantined and never folded', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-b', sync: false, clock: () => 1000 })
    await archive.append([created()])
    const committed = archive.records.length
    await archive.append([{ kind: 'unit/intent', payload: { unit: '1', round: 'execute', promptHash: 'h' } }], { commit: false })
    await archive.close()

    const reopened = await TaskArchive.open({ dir, taskId: 'task-b', sync: false, clock: () => 2000 })
    assert.ok(reopened.records.length > committed)
    assert.equal(reopened.records.filter(record => record.kind === 'unit/intent').length, 0)
    assert.equal(reopened.incidents.length, 1)
    assert.equal(reopened.incidents[0].validUncommitted, 1)
    const recovery = reopened.records.find(record => record.kind === 'archive/recovered')
    assert.ok(recovery)
    assert.equal((await reopened.verify()).ok, true)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: a data record without a commit is quarantined on reopen', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-c', sync: false, clock: () => 1000 })
    await archive.append([created()])
    await archive.append([{ kind: 'note', payload: { lost: true } }], { commit: false })
    await archive.close()

    const reopened = await TaskArchive.open({ dir, taskId: 'task-c', sync: false, clock: () => 3000 })
    assert.equal(reopened.records.filter(record => record.kind === 'note').length, 0)
    assert.equal(reopened.incidents.length, 1)
    assert.ok(reopened.incidents[0].bytes > 0)
    assert.equal((await reopened.verify()).ok, true)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: a failed commit is rolled back and a retry keeps the committed prefix', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-retry', sync: false, clock: () => 1000 })
    await archive.append([created()])
    let armed = true
    archive.faults.beforeCommitWrite = () => {
      if (armed) { armed = false; throw new Error('injected before commit') }
    }
    await assert.rejects(archive.append([{ kind: 'note', payload: { value: 'first' } }]), /injected before commit/)
    delete archive.faults.beforeCommitWrite
    const retry = await archive.append([{ kind: 'note', payload: { value: 'second' } }])
    assert.ok(retry.receipt)
    await archive.close()

    const reopened = await TaskArchive.open({ dir, taskId: 'task-retry', sync: false, clock: () => 2000 })
    assert.equal(reopened.records.filter(record => record.kind === 'note').length, 1)
    assert.equal(reopened.records.find(record => record.kind === 'note').payload.value, 'second')
    assert.equal(reopened.incidents.length, 0)
    assert.equal((await reopened.verify()).ok, true)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: concurrent same-process writer opens have exactly one winner', async () => {
  const dir = await tempDir()
  try {
    const results = await Promise.allSettled(Array.from({ length: 6 }, () => TaskArchive.open({ dir, taskId: 'task-race-lock', sync: false })))
    const fulfilled = results.filter(result => result.status === 'fulfilled')
    assert.equal(fulfilled.length, 1)
    for (const result of results) {
      if (result.status === 'rejected') assert.equal(result.reason.code, 'ARCHIVE_LOCKED')
    }
    await fulfilled[0].value.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: writes after close are refused instead of creating a blob', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-closed', sync: false })
    await archive.append([created()])
    await archive.close()
    await assert.rejects(archive.putBlob('late', 'text/plain'), error => error.code === 'ARCHIVE_CLOSED')
    await assert.rejects(archive.append([{ kind: 'note', payload: {} }]), error => error.code === 'ARCHIVE_CLOSED')
    await assert.rejects(archive.commit(), error => error.code === 'ARCHIVE_CLOSED')
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: a second writer is refused; a read-only open never mutates the live log', async () => {
  const dir = await tempDir()
  try {
    const writer = await TaskArchive.open({ dir, taskId: 'task-lock', sync: false, clock: () => 1000 })
    await writer.append([created()])
    await assert.rejects(TaskArchive.open({ dir, taskId: 'task-lock' }), error => error.code === 'ARCHIVE_LOCKED')
    await assert.rejects(
      TaskArchive.open({ dir: dir.replaceAll('\\', '/'), taskId: 'task-lock' }),
      error => error.code === 'ARCHIVE_LOCKED',
    )
    await writer.append([{ kind: 'note', payload: { value: 'pending' } }], { commit: false })
    const reader = await TaskArchive.open({ dir, taskId: 'task-lock', mode: 'read' })
    assert.equal(reader.records.filter(record => record.kind === 'note').length, 0)
    assert.ok(reader.openReport?.uncommittedBytes > 0)
    await reader.close()
    await writer.commit()
    await writer.close()
    const reopened = await TaskArchive.open({ dir, taskId: 'task-lock', mode: 'read' })
    assert.equal(reopened.records.filter(record => record.kind === 'note').length, 1)
    assert.equal(reopened.openReport?.uncommittedBytes, 0)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: torn partial line is quarantined', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-d', sync: false, clock: () => 1000 })
    await archive.append([created()])
    await archive.close()
    const records = join(dir, 'records.jsonl')
    const original = await readFile(records, 'utf8')
    await writeFile(records, `${original}{"v":1,"seq":"2"`, 'utf8')

    const reopened = await TaskArchive.open({ dir, taskId: 'task-d', sync: false, clock: () => 2000 })
    assert.equal(reopened.records.filter(record => record.kind === 'task/created').length, 1)
    assert.equal(reopened.incidents.length, 1)
    assert.match(reopened.incidents[0].errors[0].reason, /partial/)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: a corrupted committed record is detected, not silently skipped', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-e', sync: false, clock: () => 1000 })
    await archive.append([created()])
    await archive.append([{ kind: 'note', payload: { value: 'ok' } }])
    await archive.close()
    const records = join(dir, 'records.jsonl')
    const text = await readFile(records, 'utf8')
    const tampered = text.replace('"value":"ok"', '"value":"evil"')
    assert.notEqual(tampered, text)
    await writeFile(records, tampered, 'utf8')

    const reopened = await TaskArchive.open({ dir, taskId: 'task-e', sync: false, clock: () => 2000 })
    const report = await reopened.verify()
    assert.equal(report.ok, false)
    assert.ok(report.errors.some(error => error.code === 'LOG_PARSE' || error.code === 'UNCOMMITTED_TAIL' || error.code === 'CORRUPTION_RECOVERED'))
    // The invalid suffix is quarantined so no corrupted record is served.
    assert.equal(reopened.incidents.length >= 1, true)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: outputRef/evidence blob references are verified, not just record-level blobs', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-g', sync: false, clock: () => 1000 })
    await archive.append([created()])
    const output = await archive.putBlob(Buffer.from('worker output'), 'text/plain')
    const evidenceBlob = await archive.putBlob(Buffer.from('child session log'), 'application/json')
    await archive.append([{
      kind: 'unit/result',
      payload: {
        unit: '1',
        round: 'execute',
        outputRef: { hash: output.hash, bytes: output.bytes },
        evidence: [{ id: 'E1', details: { blob: evidenceBlob.hash, bytes: evidenceBlob.bytes } }],
      },
    }])
    const report = await archive.verify()
    assert.equal(report.ok, true, JSON.stringify(report.errors))
    assert.equal(report.blobsChecked, 2)
    await archive.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('archive: blob corruption is reported and readBlob refuses it', async () => {
  const dir = await tempDir()
  try {
    const archive = await TaskArchive.open({ dir, taskId: 'task-f', sync: false, clock: () => 1000 })
    await archive.append([created()])
    const blob = await archive.putBlob(Buffer.from('fragile bytes'), 'application/octet-stream')
    await archive.append([{ kind: 'note', payload: { blob: blob.hash }, blob: { data: Buffer.from('fragile bytes'), mediaType: 'application/octet-stream' } }])
    await archive.close()
    const path = join(dir, 'blobs', blob.hash.slice(0, 2), blob.hash)
    await writeFile(path, 'tampered', 'utf8')

    const reopened = await TaskArchive.open({ dir, taskId: 'task-f', sync: false, clock: () => 2000 })
    const report = await reopened.verify()
    assert.equal(report.ok, false)
    assert.ok(report.errors.some(error => error.code === 'BLOB_SIZE'))
    await assert.rejects(reopened.readBlob(blob.hash), /failed verification|ENOENT/)
    await reopened.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

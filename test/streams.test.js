import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { TaskArchive } from '../src/core/archive.js'
import { StreamTee } from '../src/core/streams.js'

async function tempArchive(taskId) {
  const dir = await mkdtemp(join(tmpdir(), 'lc-streams-'))
  const archive = await TaskArchive.open({ dir, taskId, sync: false, clock: () => 1000 })
  await archive.append([{ kind: 'task/created', payload: { contract: { revision: '1', objective: 'streams', constraints: [] }, limits: { maxWorkUnits: null, deadline: null }, rootSessionId: 's' } }])
  return { dir, archive }
}

function frames(count) {
  return [
    { type: 'start', attemptId: 'attempt-1', revision: 1, turn: 1, step: 1 },
    ...Array.from({ length: count }, (_, index) => ({
      type: 'chunk',
      attemptId: 'attempt-1',
      revision: index + 2,
      index,
      time: 1000 + index,
      chunk: { type: 'text-delta', index: 0, text: `t${index}` },
    })),
    { type: 'end', attemptId: 'attempt-1', revision: count + 2, index: count, outcome: { kind: 'committed', eventType: 'assistant/message', seq: 3 } },
  ]
}

async function committedFrames(archive) {
  const frames = []
  for (const record of archive.records.filter(record => record.kind === 'stream/frames')) {
    if (Array.isArray(record.payload.frames)) { frames.push(...record.payload.frames); continue }
    if (record.blob !== undefined) {
      const data = JSON.parse((await archive.readBlob(record.blob.hash)).toString('utf8'))
      frames.push(...data)
    }
  }
  return frames
}

test('streams: start/chunk/end frames are committed in order and summarized', async () => {
  const { dir, archive } = await tempArchive('task-stream-1')
  try {
    const tee = new StreamTee({ archive, taskId: 'task-stream-1', sessionId: 'child-1', unit: '1', round: 'execute', batchSize: 4, maxDelayMs: 5 })
    const all = frames(9)
    for (const frame of all) tee.push(frame)
    const end = await tee.finish()
    assert.equal(end.receivedFrames, all.length)
    assert.equal(end.committedFrames, all.length)
    assert.equal(end.uncommittedFrames, 0)
    assert.equal(end.attempts.length, 1)
    assert.equal(end.attempts[0].end.outcome.kind, 'committed')
assert.deepEqual(await committedFrames(archive), all)
    assert.equal(archive.records.filter(record => record.kind === 'stream/end').length, 1)
    assert.equal((await archive.verify()).ok, true)
  } finally {
    await archive.close()
    await rm(dir, { recursive: true, force: true })
  }
})

test('streams: a crash before the next commit preserves only the committed prefix', async () => {
  const { dir, archive } = await tempArchive('task-stream-2')
  try {
    const tee = new StreamTee({ archive, taskId: 'task-stream-2', sessionId: 'child-2', unit: '1', round: 'execute', batchSize: 4, maxDelayMs: 1000 })
    const first = frames(3)
    for (const frame of first) tee.push(frame)
    await tee.flush()
    assert.equal(tee.committedFrames, first.length)

    // Data reaches the log, but the commit record never does: a crash.
    let armed = true
    archive.faults.beforeCommitWrite = () => {
      if (armed) { armed = false; throw new Error('simulated crash before stream commit') }
    }
    const second = frames(3).map((frame, index) => ({ ...frame, revision: 100 + index, chunk: { type: 'text-delta', index: 0, text: `lost-${index}` } }))
    for (const frame of second) tee.push(frame)
    await assert.rejects(tee.flush(), /simulated crash/)
    await archive.close()

    const reopened = await TaskArchive.open({ dir, taskId: 'task-stream-2', sync: false })
    try {
const committed = await committedFrames(reopened)
      assert.deepEqual(committed, first)
      assert.equal(committed.length, first.length)
      assert.equal(reopened.records.filter(record => record.kind === 'stream/end').length, 0)
      // The failed batch is rolled back to the committed prefix; no torn tail
      // remains to quarantine. This is the stronger post-fix behavior.
      assert.equal(reopened.incidents.length, 0)
      assert.equal((await reopened.verify()).ok, true)
    } finally {
      await reopened.close()
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('streams: finish returns an uncommitted summary on failure and can be retried', async () => {
  const { dir, archive } = await tempArchive('task-stream-4')
  try {
    const tee = new StreamTee({ archive, taskId: 'task-stream-4', sessionId: 'child-4', unit: '1', round: 'execute', batchSize: 4, maxDelayMs: 1000 })
    for (const frame of frames(3)) tee.push(frame)
    let armed = true
    archive.faults.beforeCommitWrite = () => {
      if (armed) { armed = false; throw new Error('simulated stream failure') }
    }
    const failed = await tee.finish()
    assert.equal(failed.durable, false)
    assert.ok(failed.uncommittedFrames > 0)
    assert.equal(archive.records.filter(record => record.kind === 'stream/end').length, 0)
    delete archive.faults.beforeCommitWrite
    const retried = await tee.finish()
    assert.equal(retried.durable, true)
    assert.equal(retried.committedFrames, retried.receivedFrames)
    assert.equal(archive.records.filter(record => record.kind === 'stream/end').length, 1)
  } finally {
    await archive.close()
    await rm(dir, { recursive: true, force: true })
  }
})

test('streams: an invalid frame is counted, not silently executed', async () => {
  const { dir, archive } = await tempArchive('task-stream-3')
  try {
    const tee = new StreamTee({ archive, taskId: 'task-stream-3', sessionId: 'child-3', unit: '1', round: 'verify', batchSize: 2 })
    const cyclic = { type: 'chunk' }
    cyclic.self = cyclic
    tee.push(cyclic)
    tee.push(frames(1)[0])
    const end = await tee.finish()
    assert.equal(end.invalidFrames, 1)
    assert.equal(end.receivedFrames, 1)
    assert.equal(end.committedFrames, 1)
  } finally {
    await archive.close()
    await rm(dir, { recursive: true, force: true })
  }
})

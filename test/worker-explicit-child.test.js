import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { TaskArchive } from '../src/core/archive.js'
import { foldRecords } from '../src/core/state.js'
import { projectWorkOrder } from '../src/core/context.js'
import { DshWorker } from '../src/plugin/worker.js'

function structured() {
  return {
protocol: 'long-crusade/1', round: 'execute', summary: 'done',
    artifacts: [], facts: [], evidence: [], verdict: 'pending',
    acceptanceMet: false, gaps: [], checkedArtifacts: [],
  }
}

async function makeArchive(dir, taskId) {
  const archive = await TaskArchive.open({ dir, taskId, sync: false })
  await archive.append([{
    kind: 'task/created',
    payload: {
      contract: { revision: '1', objective: 'worker probe', constraints: [], artifactScopes: [] },
      limits: { maxWorkUnits: null, deadline: null }, rootSessionId: 'parent',
    },
  }])
  return archive
}

test('worker: honored explicit child id is used for the pre-attached stream tee', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'lc-worker-child-'))
  const taskId = 'task-worker-child'
  const archive = await makeArchive(dir, taskId)
  try {
    let expected
    let takeCalls = 0
    let finishCalls = 0
    const streamService = {
      expectStream(info) { expected = info.expectedChildId },
      takeStream(childId) {
        takeCalls += 1
        assert.equal(childId, expected)
        return {
          sessionId: childId,
          finish: async () => {
            finishCalls += 1
            return { durable: true, receivedFrames: 1, committedFrames: 1, uncommittedFrames: 0 }
          },
        }
      },
      openStream() { throw new Error('fallback stream should not be used') },
      closeStream() {},
      cancelExpectStream() {},
    }
    const ctx = {
      logger: undefined,
      get(name) {
        if (name === 'sessionQuery') return { readSession: async () => ({ events: [], inheritedEventCount: 0 }) }
        if (name === 'subagents') {
          return {
            getProvider: () => ({}),
            startActivation: async spec => ({
              childId: spec.childId,
              result: Promise.resolve({ structured: structured(), output: '', stopReason: 'completed', usage: null }),
              dispose: async () => undefined,
            }),
          }
        }
        return undefined
      },
    }
    const worker = new DshWorker({ ctx, agent: { session: { id: 'parent' } }, route: null, workspaceRoot: dir, streamService })
    worker.attach({ engine: {}, archive })
    const result = await worker.runUnit({
      taskId, unit: '1', round: 'execute',
      context: projectWorkOrder(foldRecords(taskId, archive.records), { unit: '1', round: 'execute' }),
      signal: new AbortController().signal,
      onDispatch: async () => undefined,
    })
    assert.ok(expected)
    assert.equal(takeCalls, 1)
    assert.equal(finishCalls, 1)
    assert.equal(result.stream.durable, true)
  } finally {
    await archive.close()
    await rm(dir, { recursive: true, force: true })
  }
})

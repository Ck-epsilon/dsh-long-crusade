import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { TaskArchive } from '../src/core/archive.js'
import { foldRecords } from '../src/core/state.js'
import { projectWorkOrder } from '../src/core/context.js'
import { DshWorker } from '../src/plugin/worker.js'

test('worker: one caller-delivered round is captured without a temporal-dead-zone regression', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'lc-worker-'))
  const archive = await TaskArchive.open({ dir, taskId: 'task-worker', sync: false })
  try {
    await archive.append([{
      kind: 'task/created',
      payload: {
        contract: { revision: '1', objective: 'worker probe', constraints: [], artifactScopes: [] },
        limits: { maxWorkUnits: null, deadline: null },
        rootSessionId: 'parent',
      },
    }])
    const structured = {
protocol: 'long-crusade/1',
      round: 'execute',
      summary: 'done',
      artifacts: [],
      facts: [],
      evidence: [],
      verdict: 'pending',
      acceptanceMet: false,
      gaps: [],
      checkedArtifacts: [],
    }
    let started
    const ctx = {
      logger: undefined,
      get(name) {
        if (name === 'sessionQuery') {
          return { readSession: async () => ({ events: [{ type: 'message' }], inheritedEventCount: 0 }) }
        }
        if (name === 'subagents') {
          return {
            getProvider: () => ({}),
            startActivation: async () => {
              started = {
                childId: 'child-worker',
                result: Promise.resolve({ structured, output: '', stopReason: 'completed', usage: null }),
                dispose: async () => undefined,
              }
              return started
            },
          }
        }
        return undefined
      },
    }
    const worker = new DshWorker({ ctx, agent: { session: { id: 'parent' } }, route: null, workspaceRoot: dir })
    worker.attach({ engine: {}, archive })
    let dispatched = null
    const result = await worker.runUnit({
      taskId: 'task-worker',
      unit: '1',
      round: 'execute',
      context: projectWorkOrder(foldRecords('task-worker', archive.records), { unit: '1', round: 'execute' }),
      signal: new AbortController().signal,
      onDispatch: async info => { dispatched = info },
    })
    assert.equal(dispatched.sessionId, 'child-worker')
    assert.equal(result.protocolOk, true)
    assert.equal(result.evidence.some(item => item.kind === 'session-log'), true)
    assert.equal(result.coverageGaps.length, 0)
    assert.ok(started)
  } finally {
    await archive.close()
    await rm(dir, { recursive: true, force: true })
  }
})

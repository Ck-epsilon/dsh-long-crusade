import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { ManagedEngine } from '../src/core/engine.js'
import { TaskArchive } from '../src/core/archive.js'
import { sha256Hex } from '../src/core/util.js'
import { CrusadeService } from '../src/plugin/service.js'

function fakeWorker() {
  return {
    attach() {},
    async runUnit({ round, onDispatch }) {
      const sessionId = `child-${round}`
      await onDispatch({ sessionId, route: { provider: 'fake', model: 'fake' } })
      if (round === 'execute') {
        return {
          protocolOk: true, output: 'done', summary: 'execute',
          artifacts: [{ id: 'out', path: '/tmp/out.txt' }],
          facts: [], evidence: [], verdict: 'pending', acceptanceMet: false,
          gaps: [], checkedArtifacts: [], stopReason: 'completed', sessionId,
        }
      }
      return {
        protocolOk: true, output: 'verified', summary: 'verify',
        verdict: 'pass', acceptanceMet: true, gaps: [],
        checkedArtifacts: [{ id: 'out', version: '1', hash: sha256Hex('artifact') }],
        evidence: [], stopReason: 'completed', sessionId,
      }
    },
    async dispose() {},
  }
}

test('service: read-only status/list/read never block or rewrite a completed archive', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-service-'))
  const sessionId = 'session-service'
  try {
    const create = await ManagedEngine.create({
      dataRoot,
      contract: { objective: 'service probe', constraints: [], artifactScopes: [] },
      limits: { maxWorkUnits: null, deadline: null },
      rootSessionId: sessionId,
      worker: fakeWorker(),
      artifactHasher: async () => ({ hash: sha256Hex('artifact'), bytes: 8 }),
      workspaceRoot: dataRoot,
      sync: false,
    })
    await create.run()
    await create.archive.close()

    const service = new CrusadeService({ ctx: { get: () => undefined, logger: undefined }, dataRoot })
    await service.init()
    const agent = { session: { id: sessionId } }
    const listed = await service.list({ agent })
    assert.equal(listed.length, 1)
    assert.equal(listed[0].phase, 'complete')
    const status = await service.status({ agent })
    assert.equal(status.phase, 'complete')
    const read = await service.read({ agent, taskId: create.taskId, limit: 2, offset: 0 })
    assert.equal(read.limit, 2)
    assert.ok(read.records.length <= 2)
    const readWithoutId = await service.read({ agent, limit: 1 })
    assert.equal(readWithoutId.taskId, create.taskId)
    const verifyWithoutId = await service.verify({ agent })
    assert.equal(verifyWithoutId.ok, true)

    // Hold the writer lease as another owner would; verify must fall back to a
    // read-only report instead of truncating or failing.
    const writer = await TaskArchive.open({ dir: join(dataRoot, 'tasks', create.taskId), taskId: create.taskId, sync: false })
    try {
      const report = await service.verify({ agent, taskId: create.taskId })
      assert.equal(report.ok, true)
      assert.equal(report.indexRebuildSkipped, true)
    } finally {
      await writer.close()
    }

    const foreign = { session: { id: 'session-foreign' } }
    await service.restoreD0(foreign)
    assert.equal(service.restored.has('session-foreign'), true)
    await assert.rejects(service.pause({ agent: foreign, taskId: create.taskId }), /belongs to session/)
    // The rejected writer open must have released its lease.
    const after = await TaskArchive.open({ dir: join(dataRoot, 'tasks', create.taskId), taskId: create.taskId, sync: false })
    await after.close()

    const blockedId = 'task-blocked'
    const blockedArchive = await TaskArchive.open({ dir: join(dataRoot, 'tasks', blockedId), taskId: blockedId, sync: false })
    await blockedArchive.append([{
      kind: 'task/created',
      payload: { contract: { revision: '1', objective: 'blocked probe', constraints: [], artifactScopes: [] }, limits: { maxWorkUnits: null, deadline: null }, rootSessionId: sessionId },
    }])
    await blockedArchive.append([{ kind: 'task/blocked', payload: { reason: { code: 'EVIDENCE_GAP' } } }])
    await blockedArchive.close()
    const corrected = await service.correct({
      agent,
      taskId: blockedId,
      changes: { objective: 'corrected objective' },
      reason: 'test correction',
    })
    assert.equal(corrected.phase, 'execute')
    assert.equal(corrected.contractRevision, '2')
    const d0 = service.d0For(agent)
    assert.match(d0, /revision 2/)
    assert.match(d0, /phase execute/)
    assert.match(d0, /corrected objective/)

    const emptyRoot = await mkdtemp(join(tmpdir(), 'lc-service-empty-'))
    const empty = new CrusadeService({ ctx: { get: () => undefined, logger: undefined }, dataRoot: emptyRoot })
    await empty.init()
    await assert.rejects(empty.pause({ agent: { session: { id: 'nobody' } } }), /no task id supplied/)
    const shutdownStart = Date.now()
    await empty.shutdown()
    assert.ok(Date.now() - shutdownStart < 1000, 'shutdown must not leave 30s timers alive')
    await rm(emptyRoot, { recursive: true, force: true })
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

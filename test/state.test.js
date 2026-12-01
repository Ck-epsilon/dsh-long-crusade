import assert from 'node:assert/strict'
import test from 'node:test'
import { foldRecords, evidenceForCurrentArtifacts, effectiveConstraints } from '../src/core/state.js'

function created(overrides = {}) {
  return {
    kind: 'task/created',
    time: 1,
    payload: {
      contract: { revision: '1', objective: 'objective', constraints: [{ id: 'C1', text: 'constraint' }] },
      limits: { maxWorkUnits: null, deadline: null },
      rootSessionId: 'session-x',
      ...overrides,
    },
  }
}

test('state: counters beyond Number.MAX_SAFE_INTEGER stay exact decimal strings', () => {
  const records = [
    created(),
    {
      kind: 'unit/intent',
      time: 2,
      payload: { unit: '9007199254740993', round: 'execute', promptHash: 'h', intentAt: 2 },
    },
  ]
  const state = foldRecords('task-x', records)
  assert.equal(state.unitSequence, '9007199254740993')
  assert.equal((BigInt(state.unitSequence) + 1n).toString(10), '9007199254740994')
  assert.equal(typeof state.unitSequence, 'string')
})

test('state: an invalid historical correction is recorded as a fold error, not a crash', () => {
  const records = [
    created(),
    {
      kind: 'task/correction',
      time: 2,
      payload: { revision: '2', changes: { limits: { maxWorkUnits: 'ten' } }, reason: 'bad' },
    },
  ]
  const state = foldRecords('task-x', records)
  assert.equal(state.contract.revision, '1')
  assert.equal(state.recordErrors.length, 1)
  assert.equal(state.recordErrors[0].code, 'BAD_LIMIT')
})

test('state: user correction can raise or clear explicit limits', () => {
  const records = [
    created(),
    {
      kind: 'task/correction',
      time: 2,
      payload: {
        revision: '2',
        changes: { limits: { maxWorkUnits: '3', deadline: null } },
        reason: 'raise budget',
      },
    },
  ]
  const raised = foldRecords('task-x', records)
  assert.equal(raised.limits.maxWorkUnits, '3')
  assert.equal(raised.limits.deadline, null)
  assert.equal(raised.limits.limitSource, 'user-correction')

  records.push({
    kind: 'task/correction',
    time: 3,
    payload: { revision: '3', changes: { limits: { maxWorkUnits: null } }, reason: 'remove budget' },
  })
  const cleared = foldRecords('task-x', records)
  assert.equal(cleared.limits.maxWorkUnits, null)
})

test('state: evidence from an old contract revision is not current evidence', () => {
  const records = [
    created(),
    { kind: 'unit/intent', time: 2, payload: { unit: '1', round: 'execute', promptHash: 'h', intentAt: 2 } },
    {
      kind: 'unit/result',
      time: 3,
      payload: {
        unit: '1',
        round: 'execute',
        revision: '1',
        protocolOk: true,
        stopReason: 'completed',
        artifacts: [{ id: 'a', version: '1', hash: 'a'.repeat(64), bytes: 1, path: '/a' }],
        evidence: [{ id: 'E1', kind: 'test', claim: 'old', result: 'ok', artifactVersions: { a: '1' } }],
      },
    },
    {
      kind: 'unit/verify',
      time: 4,
      payload: { unit: '1', verdict: 'fail', acceptanceMet: false, revision: '1', gaps: [{ id: 'g1', text: 'gap' }], checkedArtifacts: [{ id: 'a', version: '1' }] },
    },
    {
      kind: 'task/correction',
      time: 5,
      payload: { revision: '2', changes: { addConstraints: [{ id: 'C2', text: 'new' }] }, reason: 'change' },
    },
    { kind: 'unit/intent', time: 6, payload: { unit: '2', round: 'execute', promptHash: 'h2', intentAt: 6 } },
    {
      kind: 'unit/result',
      time: 7,
      payload: {
        unit: '2',
        round: 'execute',
        revision: '2',
        protocolOk: true,
        stopReason: 'completed',
        artifacts: [{ id: 'a', version: '1', hash: 'a'.repeat(64), bytes: 1, path: '/a' }],
        evidence: [{ id: 'E2', kind: 'test', claim: 'new', result: 'ok', artifactVersions: { a: '1' } }],
      },
    },
    {
      kind: 'unit/verify',
      time: 8,
      payload: { unit: '2', verdict: 'pass', acceptanceMet: true, revision: '2', gaps: [], checkedArtifacts: [{ id: 'a', version: '1' }] },
    },
  ]
  const state = foldRecords('task-x', records)
  assert.equal(effectiveConstraints(state).length, 2)
  assert.deepEqual(evidenceForCurrentArtifacts(state).map(item => item.id), ['E2'])
})

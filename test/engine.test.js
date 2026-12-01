import assert from 'node:assert/strict'
import { mkdir, mkdtemp, readdir, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test, { after } from 'node:test'
import { ManagedEngine } from '../src/core/engine.js'
import { TaskArchive } from '../src/core/archive.js'
import { sha256Hex } from '../src/core/util.js'

function abortError() {
  return Object.assign(new Error('aborted'), { name: 'AbortError', code: 'ABORT_ERR' })
}

function delay(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(abortError())
    const timer = setTimeout(resolve, ms)
    signal?.addEventListener('abort', () => {
      clearTimeout(timer)
      reject(abortError())
    }, { once: true })
  })
}

async function waitFor(predicate, { timeout = 5000, interval = 10 } = {}) {
  const started = Date.now()
  while (Date.now() - started < timeout) {
    if (await predicate()) return
    await new Promise(resolve => setTimeout(resolve, interval))
  }
  throw new Error('waitFor timed out')
}

class ScriptedWorker {
  constructor({ passAt = Infinity, verifyImpl, executeDelay = 0, executeGate, verifyGate, route } = {}) {
    this.passAt = passAt
    this.verifyImpl = verifyImpl
    this.executeDelay = executeDelay
    this.executeGate = executeGate
    this.verifyGate = verifyGate
    this.route = route ?? { provider: 'fake', model: 'fake-1' }
    this.calls = []
    this.seq = 0
    this.disposed = 0
  }

  async runUnit({ unit, round, context, signal, onDispatch }) {
    if (signal.aborted) throw abortError()
    const sessionId = `${round}-${unit}-${++this.seq}`
    const call = { unit, round, sessionId, revision: context.contractRevision }
    this.calls.push(call)
    await onDispatch({ sessionId, route: this.route })
    if (round === 'execute') {
      if (this.executeDelay > 0) await delay(this.executeDelay, signal)
      if (typeof this.executeGate === 'function') await this.executeGate({ unit, signal })
      return {
        protocolOk: true,
        output: `execute ${unit}`,
        summary: `execute ${unit}`,
        artifacts: [{ id: 'artifact', path: '/virtual/artifact' }],
        facts: [{ id: `F${unit}`, text: `fact ${unit}` }],
        evidence: [{
          id: `E-exec-${unit}`,
          kind: 'execution',
          claim: `unit ${unit} executed`,
          result: 'ok',
          artifactVersions: { artifact: '1' },
        }],
        verdict: 'fail',
        acceptanceMet: false,
        gaps: [],
        checkedArtifacts: [],
        stopReason: 'completed',
        sessionId,
        route: this.route,
      }
    }
    if (typeof this.verifyGate === 'function') await this.verifyGate({ unit, context, signal })
    if (signal.aborted) throw abortError()
    const pass = typeof this.verifyImpl === 'function' ? await this.verifyImpl({ unit, context }) : unit >= this.passAt
    const checked = (context.artifacts ?? []).map(artifact => ({
      id: artifact.id,
      version: artifact.version,
      hash: artifact.hash,
    }))
    return {
      protocolOk: true,
      output: `verify ${unit}`,
      summary: `verify ${unit}`,
      verdict: pass ? 'pass' : 'fail',
      acceptanceMet: pass,
      gaps: pass ? [] : [{ id: `gap-${unit}`, text: `gap ${unit}`, severity: 'blocking' }],
      checkedArtifacts: checked,
      evidence: [{
        id: `E-verify-${unit}`,
        kind: 'verification',
        claim: `unit ${unit} verified`,
        result: pass ? 'pass' : 'fail',
        artifactVersions: Object.fromEntries(checked.map(item => [item.id, item.version])),
      }],
      stopReason: 'completed',
      sessionId,
      route: this.route,
    }
  }

  async dispose() {
    this.disposed += 1
  }
}

const cleanup = []

after(async () => {
  for (const { dataRoot, archive } of cleanup) {
    try { await archive?.close() } catch { /* already closed */ }
    try { await rm(dataRoot, { recursive: true, force: true }) } catch { /* best effort */ }
  }
})

async function newTask(options = {}) {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-engine-'))
  const hashRef = options.hashRef ?? { value: sha256Hex('v1') }
  const artifactHasher = options.artifactHasher ?? (async () => ({ hash: hashRef.value, bytes: 10 }))
  const worker = options.worker ?? new ScriptedWorker()
  const engine = await ManagedEngine.create({
    dataRoot,
    contract: {
      objective: options.objective ?? 'Test the managed task engine',
      constraints: [{ id: 'C1', text: 'Never claim completion without a verify round.' }],
      artifactScopes: options.artifactScopes ?? [],
    },
    workspaceRoot: options.workspaceRoot,
    limits: options.limits ?? { maxWorkUnits: null, deadline: null },
    rootSessionId: 'session-root',
    authorizationRef: 'grant-test',
    worker,
    artifactHasher,
    sync: false,
    clock: options.clock,
    capabilities: null,
  })
  cleanup.push({ dataRoot, archive: engine.archive })
  return { engine, worker, dataRoot, hashRef }
}

test('engine: more than 256 synthetic units run with no default cap', async () => {
  const worker = new ScriptedWorker({ passAt: 300 })
  const { engine } = await newTask( { worker })
  const result = await engine.run()
  assert.equal(result.status, 'complete', JSON.stringify(result.gaps))
  assert.equal(engine.state.limits.maxWorkUnits, null)
  assert.equal(engine.state.units.length, 300)
  assert.ok(engine.state.units.length > 256)
  assert.equal(engine.state.unitSequence, '300')
  for (const unit of engine.state.units) {
    assert.ok(unit.execute?.result, `unit ${unit.unit} has execute result`)
    assert.ok(unit.verify, `unit ${unit.unit} has verify record`)
    assert.notEqual(unit.execute.dispatch?.sessionId, unit.verify.sessionId)
  }
  assert.ok(result.evidence.length > 0)
  assert.ok(result.watermark.id)
})

test('engine: explicit maxWorkUnits stops at the boundary and never reports complete', async () => {
  const worker = new ScriptedWorker({ passAt: Infinity })
  const { engine } = await newTask( { worker, limits: { maxWorkUnits: '3', deadline: null } })
  const result = await engine.run()
  assert.equal(result.status, 'limits')
  assert.equal(engine.state.units.length, 3)
  assert.equal(result.reason.code, 'MAX_WORK_UNITS')
  assert.notEqual(result.status, 'complete')
})

test('engine: explicit deadline aborts the active worker and stops with DEADLINE', async () => {
  const worker = new ScriptedWorker({ executeDelay: 5000 })
  const { engine } = await newTask( {
    worker,
    limits: { maxWorkUnits: null, deadline: Date.now() + 150 },
  })
  const started = Date.now()
  const result = await engine.run()
  assert.equal(result.status, 'limits')
  assert.equal(result.reason.code, 'DEADLINE')
  assert.ok(Date.now() - started < 4000)
  assert.equal(engine.state.units.length, 1)
  assert.ok(engine.state.units[0].execute?.aborted)
})

test('engine: cancellation aborts a dispatched worker and commits a cancel receipt', async () => {
  const worker = new ScriptedWorker({ executeGate: ({ signal }) => delay(60_000, signal) })
  const { engine } = await newTask( { worker })
  const running = engine.run()
  await waitFor(() => engine.state.units.at(-1)?.execute?.dispatch !== undefined)
  const accepted = await engine.cancel('test cancel')
  assert.equal(accepted.requested, true)
  const result = await running
  assert.equal(result.status, 'cancelled')
  assert.equal(result.reason.code, 'USER_CANCEL')
  assert.ok(engine.state.units.at(-1)?.execute?.aborted)
})

test('engine: pause holds the task, resume continues in a fresh unit', async () => {
  const worker = new ScriptedWorker({ executeDelay: 200, passAt: 2 })
  const { engine } = await newTask({ worker })
  const first = engine.run()
  await waitFor(() => engine.state.units.length === 1)
  await engine.pause('user pause')
  const paused = await first
  assert.equal(paused.status, 'paused')
  assert.equal(engine.state.phase, 'paused')
  const resumed = await engine.run()
  assert.equal(resumed.status, 'complete')
  assert.equal(engine.state.units.length, 2)
})

test('engine: a contract correction bumps revision and invalidates the old verification', async () => {
  let releaseVerify
  let firstVerify = true
  const worker = new ScriptedWorker({
    verifyImpl: () => true,
    verifyGate: async () => {
      if (!firstVerify) return
      firstVerify = false
      await new Promise(resolve => { releaseVerify = resolve })
    },
  })
  const { engine } = await newTask( { worker })
  const running = engine.run()
  await waitFor(() => engine.state.units.at(-1)?.verify?.dispatch !== undefined)
  await engine.correct({
    changes: { addConstraints: [{ id: 'C2', text: 'Use the new revision only.' }] },
    reason: 'user changed the constraint',
  })
  assert.equal(engine.state.contract.revision, '2')
  releaseVerify()
  const result = await running
  assert.equal(result.status, 'complete')
  assert.equal(engine.state.contract.revision, '2')
  assert.equal(engine.state.units.length, 2)
  assert.ok(engine.state.contract.constraints.some(constraint => constraint.id === 'C2'))
  const firstVerifyRecord = engine.state.units[0].verify
  assert.equal(firstVerifyRecord.revision, '1')
  assert.equal(engine.state.units[1].verify.revision, '2')
})

test('engine: artifact mutation after verification invalidates evidence and forces a new unit', async () => {
  const hashRef = { value: sha256Hex('v1') }
  const worker = new ScriptedWorker({
    verifyImpl: () => {
      // Simulate an external change made after the verifier inspected v1.
      hashRef.value = sha256Hex('v2')
      return true
    },
  })
  const { engine } = await newTask( { worker, hashRef })
  const result = await engine.run()
  assert.equal(result.status, 'complete')
  assert.equal(engine.state.units.length, 2)
  assert.equal(engine.state.artifactRegistry.artifact.latest.version, '2')
  assert.ok(engine.state.decisions.some(decision => decision.kind === 'completion-rejected'))
})

test('engine: bad worker protocol is never treated as completion', async () => {
  const worker = new ScriptedWorker({
    verifyImpl: () => false,
  })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') return { ...value, protocolOk: false, stopReason: 'error' }
    return value
  }
  const { engine } = await newTask( { worker, limits: { maxWorkUnits: '2', deadline: null } })
  const result = await engine.run()
  assert.equal(result.status, 'limits')
  assert.notEqual(result.status, 'complete')
  assert.ok(engine.state.units.every(unit => unit.execute.result.protocolOk === false))
})

test('engine: a dispatched round without a committed result becomes OUTCOME_UNKNOWN on reload', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const { engine, dataRoot } = await newTask( { worker })
  await engine.archive.append([{
    kind: 'unit/intent',
    payload: { unit: '1', round: 'execute', promptHash: 'hash', intentAt: 10 },
  }, {
    kind: 'unit/dispatch',
    payload: { unit: '1', round: 'execute', sessionId: 'child-1', route: null, dispatchedAt: 11 },
  }])
  await engine.archive.close()

  const loaded = await ManagedEngine.load({
    dataRoot,
    taskId: engine.taskId,
    worker,
    artifactHasher: async () => ({ hash: sha256Hex('v1'), bytes: 10 }),
    sync: false,
  })
  const result = await loaded.run()
  assert.equal(result.status, 'complete')
  assert.ok(loaded.state.decisions.some(decision => decision.kind === 'outcome-unknown'))
  assert.ok(loaded.state.units[0].execute.aborted)
  await loaded.archive.close()
})

test('engine: index corruption is recoverable from the archive without touching records', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const { engine } = await newTask( { worker })
  await engine.run()
  const recordsBefore = engine.archive.records.length
  const index = join(engine.archive.path, 'index.json')
  await writeFile(index, '{not json', 'utf8')
  await engine.rebuildIndex()
  const rebuilt = JSON.parse(await readFile(index, 'utf8'))
  assert.equal(rebuilt.taskId, engine.taskId)
  assert.equal(engine.archive.records.length, recordsBefore)
  assert.equal((await engine.verifyArchive()).ok, true)
})

test('engine: D0 projection tracks the current revision and constraint text', async () => {
  const worker = new ScriptedWorker({ passAt: Infinity })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  await engine.run()
  await engine.correct({ changes: { objective: 'New objective', addConstraints: [{ id: 'C9', text: 'Only revision two applies.' }] } })
  const d0 = engine.d0()
  assert.match(d0, /revision 2/)
  assert.match(d0, /New objective/)
  assert.match(d0, /C9: Only revision two applies/)
  assert.match(d0, /work units: 1 \(explicit\)/)
})

test('engine: an artifact outside declared scopes is recorded as a blocking violation', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') return { ...value, artifacts: [{ id: 'escape', path: '/outside.txt' }] }
    return value
  }
  const { engine } = await newTask({
    worker,
    artifactScopes: [{ id: 'allowed', path: 'allowed.txt' }],
  })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.scopeViolations.length > 0)
  assert.ok(result.gaps.some(gap => gap.id === 'artifact-scope-violation'))
  assert.equal(Object.keys(engine.state.artifactRegistry).length, 0)
})

test('engine: an invalid correction is rejected before commit and leaves the task readable', async () => {
  const worker = new ScriptedWorker({ passAt: Infinity })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  await engine.run()
  const before = engine.archive.records.length
  await assert.rejects(engine.correct({ changes: { limits: { maxWorkUnits: 'ten' } } }), error => error.code === 'BAD_LIMIT')
  await assert.rejects(engine.correct({ changes: { addConstraints: [{ id: 'C1', text: 'duplicate' }] } }), error => error.code === 'DUPLICATE_CONSTRAINT')
  assert.equal(engine.archive.records.length, before)
  assert.equal(engine.status().phase, 'limits')
})

test('engine: concurrent corrections are serialized against the current revision', async () => {
  const worker = new ScriptedWorker({ passAt: Infinity })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  await engine.run()
  const results = await Promise.all([
    engine.correct({ changes: { addConstraints: [{ id: 'C2', text: 'second' }] } }),
    engine.correct({ changes: { addConstraints: [{ id: 'C3', text: 'third' }] } }),
  ])
  assert.deepEqual(results.map(result => result.contractRevision), ['2', '3'])
  assert.equal(engine.state.contract.revision, '3')
  assert.equal((await engine.verifyArchive()).ok, true)
})

test('engine: a worker coverage gap blocks completion', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') {
      return { ...value, coverageGaps: [{ id: 'information-loss:1', text: 'missing child log', severity: 'blocking' }] }
    }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.coverageGaps.length > 0)
  assert.ok(result.gaps.some(gap => gap.id === 'information-loss'))
})

test('engine: a verify-round coverage gap also blocks completion', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'verify') {
      return { ...value, coverageGaps: [{ id: 'verify-loss', text: 'missing verify log', severity: 'blocking' }] }
    }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.coverageGaps.some(gap => gap.id === 'verify-loss'))
})

test('engine: a junction inside a scope cannot escape that scope', async (t) => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-junction-'))
  const scopeDir = join(dataRoot, 'scope')
  const outsideDir = join(dataRoot, 'outside')
  await mkdir(scopeDir, { recursive: true })
  await mkdir(outsideDir, { recursive: true })
  await writeFile(join(outsideDir, 'escape.txt'), 'escape', 'utf8')
  try {
    await symlink(outsideDir, join(scopeDir, 'junction'), 'junction')
  } catch {
    t.skip('junction creation unavailable on this host')
    await rm(dataRoot, { recursive: true, force: true })
    return
  }
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') {
      return { ...value, artifacts: [{ id: 'escape', path: join(scopeDir, 'junction', 'escape.txt') }] }
    }
    return value
  }
  const engine = await ManagedEngine.create({
    dataRoot,
    contract: { objective: 'junction scope', constraints: [], artifactScopes: [{ id: 'scope', path: scopeDir }] },
    limits: { maxWorkUnits: null, deadline: null },
    rootSessionId: 's-junction',
    worker,
    artifactHasher: async () => ({ hash: sha256Hex('escape'), bytes: 6 }),
    workspaceRoot: dataRoot,
    sync: false,
  })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.scopeViolations.length > 0)
  await engine.archive.close()
  await rm(dataRoot, { recursive: true, force: true })
})

test('engine: a permanently missing artifact blocks instead of looping forever', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  let hashCalls = 0
  const { engine } = await newTask({
    worker,
    artifactHasher: async () => {
      hashCalls += 1
      if (hashCalls > 1) throw new Error('artifact absent')
      return { hash: sha256Hex('artifact'), bytes: 8 }
    },
  })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.stickyGaps?.some(gap => gap.id === 'artifact-missing:artifact') || result.gaps.some(gap => gap.id.startsWith('artifact-missing:')))
  assert.ok(engine.state.units.length <= 2)
})

test('engine: execute gaps are visible to the verify work order', async () => {
  let sawGap = false
  const worker = new ScriptedWorker({
    passAt: 1,
    verifyImpl: ({ context }) => {
      sawGap = Array.isArray(context.gaps) && context.gaps.some(gap => gap.id === 'exec-gap')
      return sawGap
    },
  })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') return { ...value, gaps: [{ id: 'exec-gap', text: 'blocked by execute', severity: 'blocking' }] }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(sawGap, true)
  assert.equal(result.status, 'blocked')
  assert.ok(result.stickyGaps.some(gap => gap.id.startsWith('execute-gap:')))
})

test('engine: a stale pause stop request cannot label a resumed deadline as paused', async () => {
  const worker = new ScriptedWorker({ executeDelay: 10_000 })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: null, deadline: Date.now() + 60_000 } })
  const running = engine.run()
  await waitFor(() => engine.state.units.at(-1)?.execute?.dispatch !== undefined)
  await engine.pause('first pause')
  await running
  engine.state.limits.deadline = Date.now() - 1
  const result = await engine.run()
  assert.equal(result.status, 'limits')
})

test('engine: direct archive appends are folded through the append listener', async () => {
  const worker = new ScriptedWorker({ passAt: Infinity })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  await engine.run()
  const before = engine.state.recordCount
  const result = await engine.archive.append([{
    kind: 'stream/frames',
    payload: { taskId: engine.taskId, sessionId: 'child-direct', unit: '1', round: 'execute', offset: 0, frameCount: 2 },
  }])
  assert.equal(engine.state.recordCount, before + 1)
  assert.equal(engine.state.streams['child-direct'].frames, 2)
  assert.equal(engine.state.watermark.id, result.receipt.id)
})

test('engine: invalid create-time limits fail before any task authority is written', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-bad-create-'))
  try {
    await assert.rejects(ManagedEngine.create({
      dataRoot,
      contract: { objective: 'bad limits', constraints: [], artifactScopes: [] },
      limits: { maxWorkUnits: null, deadline: 'not-a-date' },
      rootSessionId: 's',
      worker: new ScriptedWorker({ passAt: 1 }),
      sync: false,
    }), error => error.code === 'BAD_DEADLINE')
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

test('engine: an unevidenced verify block is never downgraded to a pass', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'verify') {
      return { ...value, blocked: true, blockReason: null, attemptedRoutes: ['only-one'], verdict: 'pass', acceptanceMet: true }
    }
    return value
  }
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  const result = await engine.run()
  assert.notEqual(result.status, 'complete')
  assert.ok(engine.state.units[0].verify.gaps.some(gap => gap.id === 'unevidenced-block'))
})

test('engine: invalid scopes fail before creating a phantom task directory', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-bad-scope-'))
  try {
    await assert.rejects(ManagedEngine.create({
      dataRoot,
      contract: { objective: 'bad scope', constraints: [], artifactScopes: [{ path: '' }] },
      limits: { maxWorkUnits: null, deadline: null },
      rootSessionId: 's',
      worker: new ScriptedWorker({ passAt: 1 }),
      sync: false,
    }), error => error.code === 'BAD_SCOPE')
    await assert.rejects(readdir(join(dataRoot, 'tasks')), error => error.code === 'ENOENT')
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

test('engine: loading an unknown task does not create a phantom listed task', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-phantom-'))
  try {
    await assert.rejects(ManagedEngine.load({
      dataRoot,
      taskId: 'task-typo',
      worker: new ScriptedWorker({ passAt: 1 }),
      sync: false,
    }), error => error.code === 'NOT_A_TASK')
    assert.deepEqual(await ManagedEngine.listTaskIds(dataRoot), [])
    await assert.rejects(readFile(join(dataRoot, 'tasks', 'task-typo', 'records.jsonl'), 'utf8'), error => error.code === 'ENOENT')
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

test('engine: a torn uncommitted create is not listed as a task', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-torn-create-'))
  const taskId = 'task-torn-create'
  try {
    const archive = await TaskArchive.open({ dir: join(dataRoot, 'tasks', taskId), taskId, sync: false })
    await archive.append([{ kind: 'task/created', payload: { contract: { revision: '1', objective: 'torn', constraints: [], artifactScopes: [] }, limits: { maxWorkUnits: null, deadline: null }, rootSessionId: 's' } }], { commit: false })
    await archive.close()
    assert.deepEqual(await ManagedEngine.listTaskIds(dataRoot), [])
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

test('engine: an unreadable historical authority is refused on load', async () => {
  const dataRoot = await mkdtemp(join(tmpdir(), 'lc-bad-authority-'))
  const taskId = 'task-bad-authority'
  try {
    const archive = await TaskArchive.open({ dir: join(dataRoot, 'tasks', taskId), taskId, sync: false })
    await archive.append([{
      kind: 'task/created',
      payload: {
        contract: { revision: '1', objective: 'bad authority', constraints: [], artifactScopes: [] },
        limits: { maxWorkUnits: 'abc', deadline: null },
        rootSessionId: 's',
      },
    }])
    await archive.close()
    await assert.rejects(ManagedEngine.load({
      dataRoot,
      taskId,
      worker: new ScriptedWorker({ passAt: 1 }),
      sync: false,
    }), error => error.code === 'BAD_AUTHORITY')
  } finally {
    await rm(dataRoot, { recursive: true, force: true })
  }
})

test('engine: a malformed execute envelope cannot complete even when verify passes', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'execute') return { ...value, protocolOk: false }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.stickyGaps.some(gap => gap.id.startsWith('execute-protocol')) || result.gaps.some(gap => gap.id.startsWith('execute-protocol')))
})

test('engine: a paused verify is re-run on the same unit, not charged as a new unit', async () => {
  const worker = new ScriptedWorker({ passAt: 1, verifyGate: async ({ signal }) => delay(200, signal) })
  const { engine } = await newTask({ worker, limits: { maxWorkUnits: '1', deadline: null } })
  const running = engine.run()
  await waitFor(() => engine.state.units[0]?.verify?.dispatch !== undefined)
  await engine.pause('pause during verify')
  await running
  assert.equal(engine.state.units.length, 1)
  assert.equal(engine.state.units[0].verify.verdict, undefined)
  const result = await engine.run()
  assert.equal(result.status, 'complete')
  assert.equal(engine.state.units.length, 1)
})

test('engine: a passing verify with a non-blocking gap completes with a warning', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'verify') return { ...value, gaps: [{ id: 'note', text: 'advisory', severity: 'warning' }] }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'complete')
  assert.ok(result.gaps.some(gap => gap.id === 'note'))
})

test('engine: a passing verify with a blocking gap is bounded, and resume re-runs work', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  let blocking = true
  worker.runUnit = async input => {
    const value = await original(input)
    if (input.round === 'verify' && blocking) return { ...value, gaps: [{ id: 'hard', text: 'blocking', severity: 'blocking' }] }
    return value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.stickyGaps.some(gap => gap.id === 'hard'))
  blocking = false
  await engine.reopen('user retry')
  const resumed = await engine.run()
  assert.equal(resumed.status, 'complete')
  assert.equal(engine.state.units.length, 2)
})

test('engine: correction during execute prevents a stale-revision verify', async () => {
  let release
  const gate = new Promise(resolve => { release = resolve })
  const worker = new ScriptedWorker({ passAt: 1, executeGate: async () => { await gate } })
  const { engine } = await newTask({ worker })
  const running = engine.run()
  await waitFor(() => engine.state.units[0]?.execute?.dispatch !== undefined)
  await engine.correct({ changes: { objective: 'corrected during execute' } })
  release()
  const result = await running
  assert.equal(result.status, 'complete')
  assert.equal(engine.state.units.length, 2)
  assert.equal(engine.state.units[0].verify, null)
  assert.equal(engine.state.units[1].execute.result.revision, '2')
  assert.equal(engine.state.units[1].verify.revision, '2')
})

test('engine: a pre-dispatch worker failure terminates as a resumable error', async () => {
  const worker = {
    attach() {},
    async runUnit() { throw new Error('pre-dispatch unavailable') },
    async dispose() {},
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'error')
  assert.match(result.reason?.message ?? '', /pre-dispatch unavailable/)
})

test('engine: a worker-internal AbortError is not a user cancellation', async () => {
  const worker = {
    attach() {},
    async runUnit() { throw Object.assign(new Error('provider aborted'), { name: 'AbortError', code: 'ABORT_ERR' }) },
    async dispose() {},
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'error')
  const report = await engine.verifyArchive()
  assert.equal(report.ok, true)
  assert.equal(engine.archive.records.filter(record => record.kind === 'task/cancelled').length, 0)
  assert.equal(engine.archive.records.filter(record => record.kind === 'unit/aborted').length, 1)
})

test('engine: a null worker result is a protocol failure, not a TypeError', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  worker.runUnit = async input => {
    const value = await original(input)
    return input.round === 'execute' ? null : value
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'blocked')
  assert.ok(result.stickyGaps.some(gap => gap.id.startsWith('execute-protocol') || gap.id === 'worker-protocol'))
})

test('engine: a post-dispatch unknown outcome is reconciled by the next unit', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const original = worker.runUnit.bind(worker)
  let attempts = 0
  worker.runUnit = async input => {
    if (input.round === 'execute' && input.unit === '1') {
      attempts += 1
      if (attempts === 1) throw new Error('pre-dispatch outage')
      await input.onDispatch({ sessionId: 'unknown-child' })
      throw new Error('post-dispatch crash')
    }
    return original(input)
  }
  const { engine } = await newTask({ worker })
  const result = await engine.run()
  assert.equal(result.status, 'complete')
  assert.equal(engine.state.units.length, 2)
})

test('engine: a storage failure never publishes a committed completion', async () => {
  const worker = new ScriptedWorker({ passAt: 1 })
  const { engine } = await newTask({ worker })
  engine.archive.faults.beforeWrite = () => { throw new Error('simulated disk full') }
  const result = await engine.run()
  assert.equal(result.status, 'error')
  assert.equal(result.committed, false)
  assert.match(result.error.code, /PERSISTENCE_FAILED|ENGINE_ERROR/)
  assert.notEqual(result.status, 'complete')
  assert.equal(engine.archive.records.filter(record => record.kind === 'task/complete').length, 0)
})

test('engine: Unicode and binary archive round-trip survives reopen', async () => {
  const worker = new ScriptedWorker({
    passAt: 1,
  })
  worker.runUnit = async input => {
    if (input.round === 'execute') {
      return {
        protocolOk: true,
        output: 'héllo \u4e16\u754c \u{1f680} \u0000 random-9f2c',
        summary: 'unicode',
        artifacts: [{ id: 'artifact', path: '/virtual/artifact' }],
        facts: [{ id: 'F1', text: 'fact with \u0000 and \u4e16\u754c' }],
        evidence: [],
        verdict: 'fail',
        acceptanceMet: false,
        gaps: [],
        checkedArtifacts: [],
        stopReason: 'completed',
        sessionId: 'exec-1',
        route: { provider: 'fake', model: 'fake-1' },
      }
    }
    return {
      protocolOk: true,
      output: 'verify \u4e16\u754c',
      summary: 'verify',
      verdict: 'pass',
      acceptanceMet: true,
      gaps: [],
      checkedArtifacts: [{ id: 'artifact', version: '1', hash: input.context.artifacts[0].hash }],
      evidence: [],
      stopReason: 'completed',
      sessionId: 'verify-1',
      route: { provider: 'fake', model: 'fake-1' },
    }
  }
  const { engine, dataRoot } = await newTask( { worker })
  const result = await engine.run()
  assert.equal(result.status, 'complete')
  const outputHash = engine.state.units[0].execute.result.outputRef.hash
  const output = await engine.archive.readBlob(outputHash)
  assert.match(output.toString('utf8'), /\u4e16\u754c \u{1f680}/u)
  await engine.archive.close()

  const reloaded = await ManagedEngine.load({
    dataRoot,
    taskId: engine.taskId,
    worker,
    artifactHasher: async () => ({ hash: sha256Hex('v1'), bytes: 10 }),
    sync: false,
  })
  assert.equal(reloaded.state.phase, 'complete')
  assert.equal(reloaded.state.units[0].execute.result.outputRef.hash, outputHash)
  await reloaded.archive.close()
})

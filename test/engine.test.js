import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test, { after } from 'node:test'
import { ManagedEngine } from '../src/core/engine.js'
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
    },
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
  const worker = new ScriptedWorker({ passAt: 1 })
  const { engine } = await newTask( { worker })
  await engine.run()
  await engine.correct({ changes: { objective: 'New objective', addConstraints: [{ id: 'C9', text: 'Only revision two applies.' }] } })
  const d0 = engine.d0()
  assert.match(d0, /revision 2/)
  assert.match(d0, /New objective/)
  assert.match(d0, /C9: Only revision two applies/)
  assert.match(d0, /no explicit limit/)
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

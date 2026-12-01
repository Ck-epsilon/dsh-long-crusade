#!/usr/bin/env node
/**
 * Synthetic soak: drive N two-round managed units with a deterministic worker.
 * Proves the no-default-cap path without spending model tokens.
 *
 * Usage: node scripts/soak.js [--units 300] [--root <dir>] [--keep]
 */
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ManagedEngine } from '../src/core/engine.js'
import { sha256Hex } from '../src/core/util.js'

const args = process.argv.slice(2)
let units = 300
let root
let keep = false
for (let i = 0; i < args.length; i++) {
  if (args[i] === '--units') units = Number(args[++i])
  else if (args[i] === '--root') root = args[++i]
  else if (args[i] === '--keep') keep = true
  else throw new Error(`unknown argument: ${args[i]}`)
}
if (!Number.isSafeInteger(units) || units < 1) throw new Error('--units must be a positive integer')

const dataRoot = root ?? await mkdtemp(join(tmpdir(), 'lc-soak-'))
const artifactHash = sha256Hex('soak-artifact')
let executeCalls = 0
let verifyCalls = 0
const worker = {
  attach: () => undefined,
  async runUnit({ unit, round, onDispatch }) {
    const sessionId = `${round}-${unit}`
    await onDispatch({ sessionId, route: { provider: 'synthetic', model: 'synthetic-1' } })
    if (round === 'execute') {
      executeCalls += 1
      return {
        protocolOk: true,
        output: `execute ${unit}`,
        summary: `execute ${unit}`,
        artifacts: [{ id: 'soak.txt', path: '/virtual/soak.txt' }],
        facts: [{ id: `F${unit}`, text: `unit ${unit}` }],
        evidence: [{ id: `E${unit}`, kind: 'synthetic', claim: `unit ${unit}`, result: 'ok', artifactVersions: { 'soak.txt': '1' } }],
        verdict: 'fail',
        acceptanceMet: false,
        gaps: [],
        checkedArtifacts: [],
        stopReason: 'completed',
        sessionId,
        route: { provider: 'synthetic', model: 'synthetic-1' },
      }
    }
    verifyCalls += 1
    const pass = Number(unit) >= units
    return {
      protocolOk: true,
      output: `verify ${unit}`,
      summary: `verify ${unit}`,
      verdict: pass ? 'pass' : 'fail',
      acceptanceMet: pass,
      gaps: pass ? [] : [{ id: `gap-${unit}`, text: `synthetic gap ${unit}`, severity: 'blocking' }],
      checkedArtifacts: [{ id: 'soak.txt', version: '1', hash: artifactHash }],
      evidence: [],
      stopReason: 'completed',
      sessionId,
      route: { provider: 'synthetic', model: 'synthetic-1' },
    }
  },
}

const engine = await ManagedEngine.create({
  dataRoot,
  contract: { objective: `Drive ${units} synthetic two-round units`, constraints: [{ id: 'C1', text: 'No default cap.' }] },
  limits: { maxWorkUnits: null, deadline: null },
  rootSessionId: 'session-soak',
  authorizationRef: 'soak',
  worker,
  capabilities: { skills: [], skillsComplete: true, note: 'synthetic' },
  sync: false,
  artifactHasher: async () => ({ hash: artifactHash, bytes: 10 }),
})
const started = Date.now()
const result = await engine.run()
const elapsedMs = Date.now() - started
console.log(JSON.stringify({
  taskId: result.taskId,
  status: result.status,
  units: engine.state.units.length,
  executeCalls,
  verifyCalls,
  limit: engine.state.limits.maxWorkUnits,
  elapsedMs,
  archive: result.archive,
}, null, 2))
await engine.archive.close()
if (!keep) await rm(dataRoot, { recursive: true, force: true })
if (result.status !== 'complete' || engine.state.units.length !== units) process.exit(1)

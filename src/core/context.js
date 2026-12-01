/**
 * Deterministic context projections derived from committed task state.
 *
 * D0 is the small, authoritative contract injected into hosted requests; D1
 * is the module/work-unit brief; D4 is the pre-completion coverage view.
 */
import { effectiveConstraints, latestArtifacts } from './state.js'

function clip(text, max) {
  const value = String(text ?? '')
  if (value.length <= max) return value
  return `${value.slice(0, Math.max(0, max - 1))}…`
}

function limitText(limits) {
  const parts = []
  if (limits.maxWorkUnits === null) parts.push('work units: no explicit limit (no default cap)')
  else parts.push(`work units: ${limits.maxWorkUnits} (explicit)`)
  if (limits.deadline === null) parts.push('deadline: none')
  else parts.push(`deadline: ${new Date(limits.deadline).toISOString()} (explicit)`)
  return parts.join('; ')
}

/** The D0 contract: current goal, immutable constraints, phase, gaps, next action. */
export function projectD0(state, { maxChars = 4000 } = {}) {
  const constraints = effectiveConstraints(state)
  const artifacts = latestArtifacts(state)
  const lines = []
  lines.push(`[dsh-long-crusade] task ${state.taskId} · revision ${state.contract.revision} · phase ${state.phase} · unit ${state.unitSequence}`)
  lines.push(`Objective: ${clip(state.contract.objective, 900)}`)
  lines.push(`Limits: ${limitText(state.limits)}`)
  if (constraints.length > 0) {
    lines.push('Immutable constraints:')
    for (const constraint of constraints) {
      lines.push(`- ${constraint.id}: ${clip(constraint.text, 320)}`)
    }
  }
  if (artifacts.length > 0) {
    lines.push('Current artifacts:')
    for (const artifact of artifacts.slice(0, 12)) {
      lines.push(`- ${artifact.id}@${artifact.version} sha256:${clip(artifact.hash, 16)} ${artifact.path ?? ''}`.trim())
    }
  }
  if (state.gaps.length > 0) {
    lines.push('Open gaps:')
    for (const gap of state.gaps.slice(0, 8)) lines.push(`- ${clip(gap.text, 240)}`)
  }
  lines.push('Next: the coordinator owns execution and verification; do not claim task completion yourself. A completion result is issued only after the verify round and artifact re-check pass.')
  lines.push(`Archive: task ${state.taskId}, watermark ${state.watermark?.id ?? 'none'}`)
  let text = `<long-crusade-context>\n${lines.join('\n')}\n</long-crusade-context>`
  if (text.length > maxChars) {
    // Never let a budget clip silently drop late constraints. Keep every ID and
    // a short excerpt; the original text is always resolvable from the archive.
    const compact = [
      `[dsh-long-crusade] task ${state.taskId} · revision ${state.contract.revision} · phase ${state.phase}`,
      `Objective: ${clip(state.contract.objective, 400)}`,
      `Limits: ${limitText(state.limits)}`,
      `Constraints (excerpts; full text by constraint record): ${constraints.map(item => `${item.id}=${clip(item.text, 100)}`).join(' | ')}`,
      `Open gaps: ${state.gaps.map(gap => `${gap.id}=${clip(gap.text, 80)}`).join(' | ') || '(none)'}`,
      'Next: the coordinator owns execution and verification; do not claim completion yourself.',
      `Archive: ${state.taskId}`,
    ]
    text = `<long-crusade-context>\n${compact.join('\n')}\n</long-crusade-context>`
  }
  return clip(text, maxChars)
}

/** D1 work-order context handed to one worker round. */
export function projectWorkOrder(state, { unit, round, stall = false, capabilities = null } = {}) {
  const constraints = effectiveConstraints(state)
  const artifacts = latestArtifacts(state)
  const evidence = state.evidence.slice(-12)
  const lastUnit = state.units.at(-1)
  const executeGaps = round === 'verify' && lastUnit?.verify?.verdict === undefined
    ? (lastUnit?.execute?.result?.gaps ?? [])
    : []
  const gaps = []
  const seenGaps = new Set()
  for (const gap of [...state.gaps, ...executeGaps]) {
    const id = typeof gap?.id === 'string' ? gap.id : String(gap?.text ?? gap)
    if (seenGaps.has(id)) continue
    seenGaps.add(id)
    gaps.push(gap)
  }
  return {
    schemaVersion: 1,
    taskId: state.taskId,
    contractRevision: state.contract.revision,
    unit,
    round,
    phase: state.phase,
    objective: state.contract.objective,
    constraints: constraints.map(constraint => ({ id: constraint.id, text: constraint.text })),
    artifactScopes: state.contract.artifactScopes,
    artifacts: artifacts.map(artifact => ({
      id: artifact.id,
      version: artifact.version,
      path: artifact.path,
      hash: artifact.hash,
      bytes: artifact.bytes,
    })),
    evidence: evidence.map(item => ({
      id: item.id,
      kind: item.kind,
      claim: item.claim,
      result: item.result,
      artifactVersions: item.artifactVersions,
    })),
    gaps,
    lastUnit: lastUnit === undefined ? null : {
      unit: lastUnit.unit,
      execute: lastUnit.execute?.result ?? (lastUnit.execute?.aborted === undefined ? null : {
        aborted: true,
        outcomeUnknown: lastUnit.execute.aborted.reason?.code === 'OUTCOME_UNKNOWN',
        reason: lastUnit.execute.aborted.reason ?? null,
      }),
      verify: lastUnit.verify == null ? null : {
        verdict: typeof lastUnit.verify.verdict === 'string' ? lastUnit.verify.verdict : (lastUnit.verify.aborted ? 'aborted' : 'unknown'),
        acceptanceMet: lastUnit.verify.acceptanceMet === true,
        gaps: lastUnit.verify.gaps ?? [],
        summary: lastUnit.verify.summary ?? '',
        aborted: lastUnit.verify.aborted !== undefined,
      },
    },
    limits: state.limits,
    stall,
    capabilities,
    archive: {
      taskId: state.taskId,
      watermark: state.watermark,
      records: state.recordCount,
    },
  }
}

/** D4 coverage view used before declaring completion. */
export function projectCoverage(state) {
  return {
    taskId: state.taskId,
    revision: state.contract.revision,
    phase: state.phase,
    objective: state.contract.objective,
    constraints: effectiveConstraints(state).map(constraint => ({
      id: constraint.id,
      text: constraint.text,
      addedAtRevision: constraint.addedAtRevision,
    })),
    artifacts: latestArtifacts(state),
    evidence: state.evidence.map(item => ({
      id: item.id,
      kind: item.kind,
      claim: item.claim,
      result: item.result,
      artifactVersions: item.artifactVersions,
    })),
    gaps: state.gaps,
    scopeViolations: state.scopeViolations,
    coverageGaps: state.coverageGaps,
    stickyGaps: state.stickyGaps,
    units: state.units.length,
    limits: state.limits,
    watermark: state.watermark,
  }
}

/** Public status projection (also used by the UI and commands). */
export function projectStatus(state, { active = false, archivePath = null } = {}) {
  return {
    taskId: state.taskId,
    phase: state.phase,
    active,
    contractRevision: state.contract.revision,
    unitSequence: state.unitSequence,
    objective: state.contract.objective,
    constraints: effectiveConstraints(state),
    limits: state.limits,
    artifacts: latestArtifacts(state),
    gaps: state.gaps,
    coverageGaps: state.coverageGaps,
    stickyGaps: state.stickyGaps,
    unitCount: state.units.length,
    units: state.units.slice(-100).map(unit => ({
      unit: unit.unit,
      execute: unit.execute?.result?.stopReason ?? null,
      verify: unit.verify?.verdict ?? null,
      acceptanceMet: unit.verify?.acceptanceMet ?? null,
    })),
    evidenceCount: state.evidence.length,
    watermark: state.watermark,
    result: state.result,
    archivePath,
    updatedAt: state.updatedAt,
  }
}

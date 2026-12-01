/**
 * Pure fold from committed archive records to the authoritative task state.
 *
 * The archive is the only source of truth. This module never writes; every
 * projection (status, D0 context, index, UI view) is derived from it.
 */
import { ArchiveError, SCHEMA_VERSION, parseDecimal } from './util.js'

export const TERMINAL_PHASES = new Set(['complete', 'blocked', 'cancelled', 'error', 'limits'])
export const ACTIVE_PHASES = new Set(['execute', 'paused'])

function asArray(value) {
  return Array.isArray(value) ? value : []
}

function asString(value, fallback = '') {
  return typeof value === 'string' ? value : fallback
}

function rankOf(unit) {
  try {
    return parseDecimal(unit)
  } catch {
    return -1n
  }
}

function nextArtifactVersion(state, id) {
  const entry = state.artifactRegistry[id]
  if (entry === undefined) return '1'
  return (BigInt(entry.latest.version) + 1n).toString(10)
}

/**
 * @param {string} taskId
 * @param {any[]} records committed records (commit records are ignored)
 */
export function createState(taskId) {
  return {
    schemaVersion: SCHEMA_VERSION,
    taskId,
    watermark: null,
    recordCount: 0,
    createdAt: null,
    updatedAt: null,
    rootSessionId: null,
    authorizationRef: null,
    contract: {
      revision: '0',
      objective: '',
      constraints: [],
      constraintHistory: [],
      artifactScopes: [],
      corrections: [],
      source: null,
    },
    limits: { maxWorkUnits: null, deadline: null, limitSource: 'user' },
    phase: 'new',
    phaseReason: null,
    unitSequence: '0',
    units: [],
    artifactRegistry: {},
    evidence: [],
    facts: [],
    gaps: [],
    decisions: [],
    incidents: [],
    route: null,
    result: null,
    unknownKinds: {},
    streams: {},
    recordErrors: [],
    scopeViolations: [],
    coverageGaps: [],
    stickyGaps: [],
    forceExecute: false,
    resumeGeneration: 0,
  }
}

export function applyRecord(state, record) {
  if (record.kind === 'archive/commit') {
    state.watermark = { id: record.id, seq: record.seq, coversThrough: record.payload?.coversThrough ?? null }
    return
  }
    state.recordCount += 1
    state.updatedAt = record.time
    state.createdAt ??= record.time
    const payload = record.payload ?? {}
    try {
      switch (record.kind) {
      case 'task/created':
        applyCreated(state, record, payload)
        break
      case 'task/correction':
        applyCorrection(state, record, payload)
        break
      case 'task/phase':
        applyPhase(state, payload)
        break
      case 'unit/intent':
        applyUnitIntent(state, record, payload)
        break
      case 'unit/dispatch':
        applyUnitDispatch(state, payload)
        break
      case 'unit/result':
        applyUnitResult(state, record, payload)
        break
      case 'unit/verify':
        applyUnitVerify(state, record, payload)
        break
      case 'unit/aborted':
        applyUnitAborted(state, payload)
        break
      case 'task/complete':
      case 'task/blocked':
      case 'task/cancelled':
      case 'task/paused':
      case 'task/error':
      case 'task/limits':
        applyTerminal(state, record, payload)
        break
      case 'gap/add':
        for (const gap of asArray(payload.gaps)) {
          const id = asString(gap?.id, gap?.text ?? 'gap')
          if (!state.gaps.some(existing => existing.id === id)) {
            state.gaps.push({
              id,
              text: asString(gap?.text),
              severity: asString(gap?.severity, 'blocking'),
              source: payload.sticky === true ? 'mechanical' : 'verify',
              at: record.time,
            })
          }
          if (payload.sticky === true) {
            const revision = asString(payload.revision, state.contract.revision)
            if (!state.stickyGaps.some(existing => existing.id === id && existing.revision === revision)) {
              state.stickyGaps.push({
                id,
                text: asString(gap?.text),
                severity: asString(gap?.severity, 'blocking'),
                revision,
                at: record.time,
              })
            }
          }
        }
        break
      case 'decision':
        const decisionKind = asString(payload.kind, 'decision')
        state.decisions.push({
          id: record.id,
          at: record.time,
          kind: decisionKind,
          text: asString(payload.text),
          revision: asString(payload.revision, state.contract.revision),
          generation: Number.isSafeInteger(payload.generation) ? payload.generation : state.resumeGeneration,
          evidence: asArray(payload.evidence),
          artifactVersions: payload.artifactVersions ?? {},
        })
        if (decisionKind === 'resume-reopen') {
          state.forceExecute = true
          state.resumeGeneration += 1
          state.stickyGaps = state.stickyGaps.filter(gap => gap.revision !== state.contract.revision)
          // Preserve the correction's explicit re-verify requirement; the
          // fresh verify round is what discharges it. Other old gaps are stale.
          const correctionGap = state.gaps.find(gap => gap.id === `contract-${state.contract.revision}`)
          state.gaps = correctionGap === undefined ? [] : [correctionGap]
        }
        break
      case 'archive/recovered':
        for (const incident of asArray(payload.incidents)) state.incidents.push(incident)
        break
      case 'stream/frames': {
        const sessionId = asString(payload.sessionId)
        if (sessionId === '') break
        const entry = state.streams[sessionId] ?? { sessionId, frames: 0, attempts: 0, end: null }
        const count = Array.isArray(payload.frames) ? payload.frames.length : Number(payload.frameCount ?? 0)
        entry.frames += Number.isFinite(count) ? count : 0
        entry.lastOffset = typeof payload.offset === 'number' ? payload.offset + count : entry.frames
        entry.updatedAt = record.time
        state.streams[sessionId] = entry
        break
      }
      case 'stream/end': {
        const sessionId = asString(payload.sessionId)
        if (sessionId === '') break
        state.streams[sessionId] = {
          ...(state.streams[sessionId] ?? { sessionId, frames: 0, attempts: 0 }),
          end: payload,
          updatedAt: record.time,
        }
        break
      }
        default:
          state.unknownKinds[record.kind] = (state.unknownKinds[record.kind] ?? 0) + 1
          break
      }
    } catch (error) {
      // A malformed historical record must not make the whole task unreadable.
      // Keep the record error visible; authority-changing records are validated
      // before they are committed, so this is a recovery/diagnostic path.
      state.recordErrors.push({
        recordId: record.id,
        seq: record.seq,
        kind: record.kind,
        code: error?.code ?? 'FOLD_ERROR',
        message: error?.message ?? String(error),
        at: record.time,
      })
    }
}

export function foldRecords(taskId, records) {
  const state = createState(taskId)
  for (const record of records) applyRecord(state, record)
  state.updatedAt = records.at(-1)?.time ?? state.updatedAt
  // The engine treats state as read-only by convention; deep-freezing every
  // refold would make a 1000-unit archive quadratic in wall time.
  return state
}

function applyCreated(state, record, payload) {
  const contract = payload.contract ?? {}
  state.forceExecute = false
  state.resumeGeneration = 0
  const limits = validateLimits(payload.limits)
  state.rootSessionId = payload.rootSessionId ?? null
  state.authorizationRef = payload.authorizationRef ?? null
  state.contract.revision = asString(contract.revision, '1')
  state.contract.objective = asString(contract.objective)
  state.contract.source = payload.source ?? null
  state.limits = { ...limits, limitSource: 'user' }
  state.contract.constraints = asArray(contract.constraints).map((constraint, index) => {
    const id = asString(constraint?.id, `C${index + 1}`)
    return {
      id,
      text: asString(constraint?.text),
      source: asString(constraint?.source, 'user'),
      addedAtRevision: asString(contract.revision, '1'),
      addedAt: record.time,
      removedAtRevision: null,
    }
  })
  state.contract.constraintHistory = state.contract.constraints.map(constraint => ({ ...constraint }))
  state.contract.artifactScopes = asArray(contract.artifactScopes).map(scope => ({
    id: asString(scope?.id, asString(scope?.path, 'scope')),
    path: asString(scope?.path),
    required: scope?.required !== false,
  }))
  state.phase = 'execute'
  state.unitSequence = '0'
}

function normalizeLimit(value) {
  if (value === null || value === undefined) return null
  if (typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value)) return value
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return String(value)
  throw new ArchiveError('BAD_LIMIT', `maxWorkUnits must be null or a non-negative decimal string, got ${JSON.stringify(value)}`)
}

function normalizeDeadline(value) {
  if (value === null || value === undefined) return null
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (typeof value === 'string') {
    const parsed = Date.parse(value)
    if (Number.isFinite(parsed)) return parsed
  }
  throw new ArchiveError('BAD_DEADLINE', `deadline must be null, epoch ms, or an ISO timestamp, got ${JSON.stringify(value)}`)
}

/** Validate and normalize the explicit limits before any authority is written. */
export function validateLimits(limits) {
  if (limits === null || limits === undefined) return { maxWorkUnits: null, deadline: null }
  if (typeof limits !== 'object' || Array.isArray(limits)) {
    throw new ArchiveError('BAD_LIMIT', 'limits must be an object')
  }
  return {
    maxWorkUnits: normalizeLimit(limits.maxWorkUnits),
    deadline: normalizeDeadline(limits.deadline),
  }
}

function applyCorrection(state, record, payload) {
  const revision = asString(payload.revision)
  const expected = (BigInt(state.contract.revision) + 1n).toString(10)
  if (revision !== expected) {
    throw new ArchiveError(
      'CONTRACT_REVISION_MISMATCH',
      `correction revision ${revision} does not follow current ${state.contract.revision}`,
    )
  }
  const changes = payload.changes ?? {}
  validateCorrection(state, changes, revision)
  const previous = state.contract.revision
  state.contract.revision = revision
  // Gaps are revision-scoped. A correction starts a clean authority; old
  // mechanical/scope/coverage gaps must not leak into new projections.
  state.stickyGaps = state.stickyGaps.filter(gap => gap.revision === revision)
  state.coverageGaps = state.coverageGaps.filter(gap => gap.revision === revision)
  state.scopeViolations = state.scopeViolations.filter(gap => gap.revision === revision)
  if (typeof changes.objective === 'string') state.contract.objective = changes.objective
  if (changes.removeConstraints !== undefined) {
    const removals = new Set(asArray(changes.removeConstraints).map(String))
    for (const constraint of state.contract.constraints) {
      if (removals.has(constraint.id) && constraint.removedAtRevision === null) {
        constraint.removedAtRevision = revision
        constraint.removedAt = record.time
      }
    }
  }
  for (const [index, constraint] of asArray(changes.addConstraints).entries()) {
    const id = asString(constraint?.id, `C${state.contract.constraints.length + index + 1}`)
    if (state.contract.constraints.some(existing => existing.id === id && existing.removedAtRevision === null)) {
      throw new ArchiveError('DUPLICATE_CONSTRAINT', `constraint ${id} already exists`)
    }
    const entry = {
      id,
      text: asString(constraint?.text),
      source: asString(constraint?.source, `correction:${revision}`),
      addedAtRevision: revision,
      addedAt: record.time,
      removedAtRevision: null,
    }
    state.contract.constraints.push(entry)
    state.contract.constraintHistory.push({ ...entry })
  }
  if (changes.addArtifactScopes !== undefined) {
    for (const scope of asArray(changes.addArtifactScopes)) {
      state.contract.artifactScopes.push({
        id: asString(scope?.id, asString(scope?.path, 'scope')),
        path: asString(scope?.path),
        required: scope?.required !== false,
      })
    }
  }
  if (changes.limits !== undefined && changes.limits !== null) {
    const limits = changes.limits
    if (Object.hasOwn(limits, 'maxWorkUnits')) {
      state.limits = { ...state.limits, maxWorkUnits: normalizeLimit(limits.maxWorkUnits), limitSource: 'user-correction' }
    }
    if (Object.hasOwn(limits, 'deadline')) {
      state.limits = { ...state.limits, deadline: normalizeDeadline(limits.deadline) }
    }
  }
  state.contract.corrections.push({
    revision,
    previous,
    reason: asString(payload.reason),
    changes,
    at: record.time,
    recordId: record.id,
  })
  // A new revision makes prior verification evidence stale; the open gap list
  // records that explicitly so the next unit cannot silently complete.
  state.gaps = [{ id: `contract-${revision}`, text: `Contract corrected to revision ${revision}; re-verify all affected requirements.`, severity: 'blocking', revision }]
}

/** Validate a correction against the current state before anything is committed. */
export function validateCorrection(state, changes, revision) {
  if (changes === null || typeof changes !== 'object' || Array.isArray(changes)) {
    throw new ArchiveError('BAD_CORRECTION', 'correction changes must be an object')
  }
  const expected = (BigInt(state.contract.revision) + 1n).toString(10)
  if (revision !== expected) {
    throw new ArchiveError('CONTRACT_REVISION_MISMATCH', `correction revision ${revision} does not follow current ${state.contract.revision}`)
  }
  if (changes.objective !== undefined && typeof changes.objective !== 'string') {
    throw new ArchiveError('BAD_OBJECTIVE', 'corrected objective must be a string')
  }
  if (changes.limits !== undefined && changes.limits !== null) {
    const limits = changes.limits
    if (limits === null || typeof limits !== 'object' || Array.isArray(limits)) {
      throw new ArchiveError('BAD_LIMIT', 'limits must be an object')
    }
    if (Object.hasOwn(limits, 'maxWorkUnits')) normalizeLimit(limits.maxWorkUnits)
    if (Object.hasOwn(limits, 'deadline')) normalizeDeadline(limits.deadline)
  }
  const removed = new Set(asArray(changes.removeConstraints).map(String))
  const effective = new Set(state.contract.constraints.filter(item => item.removedAtRevision === null).map(item => item.id))
  for (const id of removed) effective.delete(id)
  const adding = new Set()
  for (const [index, constraint] of asArray(changes.addConstraints).entries()) {
    const id = asString(constraint?.id, `C${state.contract.constraints.length + index + 1}`)
    if (id === '') throw new ArchiveError('BAD_CONSTRAINT', 'constraint id must not be empty')
    if (effective.has(id) || adding.has(id)) throw new ArchiveError('DUPLICATE_CONSTRAINT', `constraint ${id} already exists`)
    if (constraint === null || typeof constraint !== 'object' || typeof constraint.text !== 'string') {
      throw new ArchiveError('BAD_CONSTRAINT', `constraint ${id} must have text`)
    }
    adding.add(id)
  }
  if (changes.addArtifactScopes !== undefined) {
    for (const scope of asArray(changes.addArtifactScopes)) {
      if (scope === null || typeof scope !== 'object' || typeof scope.path !== 'string' || scope.path === '') {
        throw new ArchiveError('BAD_SCOPE', 'artifact scope must have a non-empty path')
      }
    }
  }
  return changes
}

function applyPhase(state, payload) {
  const phase = asString(payload.phase)
  if (phase === '') return
  state.phase = phase
  state.phaseReason = payload.reason ?? null
}

function applyUnitIntent(state, record, payload) {
  const unit = asString(payload.unit)
  const round = asString(payload.round)
  if (unit === '' || (round !== 'execute' && round !== 'verify')) return
  let entry = state.units.find(candidate => candidate.unit === unit)
  if (entry === undefined) {
    entry = { unit, createdAt: record.time, execute: null, verify: null }
    state.units.push(entry)
  }
  const slot = round === 'execute' ? 'execute' : 'verify'
  if (round === 'execute') state.forceExecute = false
  const previousSlot = entry[slot] ?? {}
  const { aborted: _beforeReintent, ...freshSlot } = previousSlot
  entry[slot] = {
    ...freshSlot,
    round,
    intent: {
      promptHash: asString(payload.promptHash),
      route: payload.route ?? null,
      intentAt: record.time,
      recordId: record.id,
    },
  }
  if (rankOf(unit) > rankOf(state.unitSequence)) state.unitSequence = unit
}

function findUnit(state, unit) {
  return state.units.find(candidate => candidate.unit === unit)
}

function applyUnitDispatch(state, payload) {
  const unit = asString(payload.unit)
  const round = asString(payload.round)
  const entry = findUnit(state, unit)
  if (entry === undefined) return
  const slot = round === 'execute' ? 'execute' : 'verify'
  entry[slot] = {
    ...(entry[slot] ?? { round }),
    dispatch: {
      sessionId: payload.sessionId ?? null,
      route: payload.route ?? null,
      dispatchedAt: payload.dispatchedAt ?? null,
    },
  }
}

function applyUnitResult(state, record, payload) {
  const unit = asString(payload.unit)
  const entry = findUnit(state, unit)
  if (entry === undefined) return
  const slot = 'execute'
  entry[slot] = {
    ...(entry[slot] ?? { round: slot }),
    result: {
      protocolOk: payload.protocolOk === true,
      revision: asString(payload.revision, state.contract.revision),
      stopReason: asString(payload.stopReason, 'unknown'),
      summary: asString(payload.summary),
      outputRef: payload.outputRef ?? null,
      stream: payload.stream ?? null,
      scopeViolations: asArray(payload.scopeViolations),
      coverageGaps: asArray(payload.coverageGaps),
      gaps: asArray(payload.gaps).map(gap => typeof gap === 'string' ? { id: gap, text: gap } : {
        id: asString(gap?.id, gap?.text ?? 'gap'),
        text: asString(gap?.text),
        severity: asString(gap?.severity, 'blocking'),
        reconcilable: gap?.reconcilable === true,
      }),
      outcomeUnknown: payload.outcomeUnknown === true,
      sessionId: payload.sessionId ?? null,
      route: payload.route ?? null,
      finishedAt: payload.finishedAt ?? record.time,
      error: payload.error ?? null,
    },
  }
  for (const gap of asArray(payload.coverageGaps)) {
    state.coverageGaps.push({
      id: asString(gap?.id, `coverage:${unit}`),
      text: asString(gap?.text, 'unarchived worker output'),
      severity: asString(gap?.severity, 'blocking'),
      unit,
      revision: asString(payload.revision, state.contract.revision),
      at: record.time,
    })
  }
  for (const violation of asArray(payload.scopeViolations)) {
    state.scopeViolations.push({
      artifactId: asString(violation?.artifactId),
      path: asString(violation?.path),
      unit,
      revision: asString(violation?.revision, asString(payload.revision, state.contract.revision)),
      at: record.time,
      recordId: record.id,
    })
  }
  for (const fact of asArray(payload.facts)) {
    state.facts.push({
      id: asString(fact?.id, `F${state.facts.length + 1}`),
      text: asString(fact?.text),
      unit,
      at: record.time,
      source: fact?.source ?? null,
    })
  }
  const versions = {}
  for (const artifact of asArray(payload.artifacts)) {
    const id = asString(artifact?.id, asString(artifact?.path))
    if (id === '') continue
    const version = asString(artifact?.version, nextArtifactVersion(state, id))
    const item = {
      id,
      version,
      hash: asString(artifact?.hash),
      bytes: typeof artifact?.bytes === 'number' ? artifact.bytes : null,
      path: asString(artifact?.path),
      mediaType: asString(artifact?.mediaType, 'application/octet-stream'),
      unit,
      recordedAt: record.time,
      recordId: record.id,
    }
    state.artifactRegistry[id] ??= { id, versions: [] }
    const existing = state.artifactRegistry[id].versions.find(candidate => candidate.version === version)
    if (existing === undefined) {
      state.artifactRegistry[id].versions.push(item)
      state.artifactRegistry[id].latest = item
    } else {
      state.artifactRegistry[id].latest = existing
    }
    versions[id] = version
  }
  for (const evidence of asArray(payload.evidence)) {
    const id = asString(evidence?.id, `E${state.evidence.length + 1}`)
    if (state.evidence.some(existing => existing.id === id)) continue
    state.evidence.push({
      id,
      kind: asString(evidence?.kind, 'claim'),
      claim: asString(evidence?.claim),
      result: evidence?.result ?? null,
      artifactVersions: evidence?.artifactVersions ?? versions,
      source: evidence?.source ?? { sessionId: payload.sessionId ?? null, unit },
      details: evidence?.details ?? null,
      contractRevision: asString(payload.revision, state.contract.revision),
      at: record.time,
      recordId: record.id,
    })
  }
}

function applyUnitVerify(state, record, payload) {
  const unit = asString(payload.unit)
  const entry = findUnit(state, unit)
  if (entry === undefined) return
  const previousVerify = entry.verify ?? { round: 'verify' }
  const { aborted: _beforeVerdict, ...freshVerify } = previousVerify
  entry.verify = {
    ...freshVerify,
    verdict: asString(payload.verdict, 'fail'),
    acceptanceMet: payload.acceptanceMet === true,
    gaps: asArray(payload.gaps).map(gap => typeof gap === 'string' ? { id: gap, text: gap, source: 'verify' } : {
      id: asString(gap?.id, gap?.text ?? 'gap'),
      text: asString(gap?.text),
      severity: asString(gap?.severity, 'blocking'),
      source: 'verify',
    }),
    coverageGaps: asArray(payload.coverageGaps),
    evidenceRefs: asArray(payload.evidenceRefs),
    checkedArtifacts: asArray(payload.checkedArtifacts),
    sessionId: payload.sessionId ?? null,
    route: payload.route ?? null,
    finishedAt: payload.finishedAt ?? record.time,
    summary: asString(payload.summary),
    outputRef: payload.outputRef ?? null,
    stream: payload.stream ?? null,
    protocolOk: payload.protocolOk === true,
    verdictEvidence: asArray(payload.evidence),
    revision: asString(payload.revision, state.contract.revision),
    executeRevision: payload.executeRevision === undefined ? null : asString(payload.executeRevision),
  }
  for (const evidence of asArray(payload.evidence)) {
    const id = asString(evidence?.id, `E${state.evidence.length + 1}`)
    if (state.evidence.some(existing => existing.id === id)) continue
    state.evidence.push({
      id,
      kind: asString(evidence?.kind, 'verification'),
      claim: asString(evidence?.claim),
      result: evidence?.result ?? null,
      artifactVersions: evidence?.artifactVersions ?? {},
      source: evidence?.source ?? { sessionId: payload.sessionId ?? null, unit },
      details: evidence?.details ?? null,
      contractRevision: asString(payload.revision, state.contract.revision),
      at: record.time,
      recordId: record.id,
    })
  }
  for (const gap of entry.verify.coverageGaps) {
    const id = asString(gap?.id, `coverage:${unit}`)
    if (state.coverageGaps.some(existing => existing.id === id && existing.revision === asString(payload.revision, state.contract.revision))) continue
    state.coverageGaps.push({
      id,
      text: asString(gap?.text, 'unarchived worker output'),
      severity: asString(gap?.severity, 'blocking'),
      unit,
      revision: asString(payload.revision, state.contract.revision),
      at: record.time,
    })
  }
  // A verify started at an older revision must not erase the correction's
  // current blocking gap.
  if (entry.verify.revision === state.contract.revision
    && (entry.verify.executeRevision === null || entry.verify.executeRevision === state.contract.revision)) {
    state.gaps = entry.verify.gaps.map(gap => ({ ...gap, unit }))
  }
}

function applyUnitAborted(state, payload) {
  const unit = asString(payload.unit)
  const entry = findUnit(state, unit)
  if (entry === undefined) return
  const slot = payload.round === 'verify' ? 'verify' : 'execute'
  entry[slot] = {
    ...(entry[slot] ?? { round: slot }),
    aborted: { reason: payload.reason ?? null, at: payload.abortedAt ?? null },
  }
}

function applyTerminal(state, record, payload) {
  const phase = record.kind.slice('task/'.length)
  if (phase === 'complete') {
    // Blocking reconciliation gaps are discharged by the successful completion;
    // non-blocking advisories remain visible in the result.
    state.stickyGaps = []
    state.gaps = state.gaps.filter(gap => gap.severity !== 'blocking')
  }
  state.phase = phase
  state.phaseReason = payload.reason ?? null
  state.result = {
    status: phase,
    at: record.time,
    recordId: record.id,
    ...payload.result,
    reason: payload.reason ?? null,
  }
}

/** Constraints that are still in force at the current revision. */
export function effectiveConstraints(state) {
  return state.contract.constraints.filter(constraint => constraint.removedAtRevision === null)
}

/** Latest version of every known artifact, newest first by id. */
export function latestArtifacts(state) {
  return Object.values(state.artifactRegistry)
    .map(entry => entry.latest)
    .filter(Boolean)
    .sort((left, right) => left.id.localeCompare(right.id))
}

/** Evidence that references the current version of at least one artifact. */
export function evidenceForCurrentArtifacts(state) {
  const latest = new Map(latestArtifacts(state).map(artifact => [artifact.id, artifact.version]))
  return state.evidence.filter(evidence => {
    if (evidence.contractRevision !== undefined && evidence.contractRevision !== state.contract.revision) return false
    const versions = evidence.artifactVersions ?? {}
    const entries = Object.entries(versions)
    if (entries.length === 0) return false
    return entries.every(([id, version]) => latest.get(id) === version)
  })
}

/** A compact, deterministic identity for "did anything meaningful change". */
export function progressKey(state) {
  const artifacts = latestArtifacts(state).map(artifact => `${artifact.id}@${artifact.version}:${artifact.hash}`).join('|')
  const evidence = state.evidence.map(item => item.id).sort().join('|')
  const constraints = effectiveConstraints(state).map(item => `${item.id}:${item.text}`).join('|')
  const gaps = state.gaps.map(gap => gap.id).sort().join('|')
  return `${state.contract.revision}::${artifacts}::${evidence}::${constraints}::${gaps}`
}

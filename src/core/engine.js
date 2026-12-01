/**
 * ManagedTask coordinator: code owns the task lifecycle, workers own problem
 * solving. The engine has no default work-unit cap; only explicit user limits,
 * cancellation, deadline, verified completion, or an evidenced block stop it.
 */
import { stat } from 'node:fs/promises'
import { join } from 'node:path'
import {
  ArchiveError,
  formatDecimal,
  hashJson,
  newId,
  nowMs,
  parseDecimal,
  sha256File,
} from './util.js'
import { TaskArchive, listTaskIds } from './archive.js'
import {
  TERMINAL_PHASES,
  effectiveConstraints,
  evidenceForCurrentArtifacts,
  foldRecords,
  latestArtifacts,
  progressKey,
} from './state.js'
import { projectD0, projectStatus, projectWorkOrder, projectCoverage } from './context.js'

const TERMINAL = new Set([...TERMINAL_PHASES, 'limits'])
const STALL_THRESHOLD = 3

function abortError(signal) {
  const reason = signal.reason
  const error = new Error('managed task aborted')
  error.name = 'AbortError'
  error.code = 'ABORT_ERR'
  error.longCrusadeAbort = typeof reason === 'object' && reason !== null ? reason : { kind: 'cancel' }
  return error
}

function normalizeReason(signal) {
  const reason = signal?.reason
  if (typeof reason === 'object' && reason !== null) return reason
  return { kind: 'cancel', message: typeof reason === 'string' ? reason : undefined }
}

/** Reject as soon as the execution signal aborts, even if a worker ignores it. */
function raceWithAbort(promise, signal) {
  if (signal.aborted) return Promise.reject(abortError(signal))
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(abortError(signal))
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      value => { signal.removeEventListener('abort', onAbort); resolve(value) },
      error => { signal.removeEventListener('abort', onAbort); reject(error) },
    )
  })
}

async function defaultArtifactHasher(artifact) {
  if (typeof artifact?.path !== 'string' || artifact.path.length === 0) {
    throw new ArchiveError('ARTIFACT_PATH_REQUIRED', `artifact ${JSON.stringify(artifact?.id)} has no path`)
  }
  const info = await stat(artifact.path)
  return { hash: await sha256File(artifact.path), bytes: info.size }
}

function normalizeWorkerResult(raw, round) {
  if (raw === null || typeof raw !== 'object') {
    return { protocolOk: false, error: { code: 'WORKER_PROTOCOL', message: 'worker returned no structured result' } }
  }
  const protocolOk = raw.protocolOk !== false
  const result = {
    protocolOk,
    output: typeof raw.output === 'string' ? raw.output : '',
    summary: typeof raw.summary === 'string' ? raw.summary : '',
    artifacts: Array.isArray(raw.artifacts) ? raw.artifacts : [],
    facts: Array.isArray(raw.facts) ? raw.facts : [],
    evidence: Array.isArray(raw.evidence) ? raw.evidence : [],
    verdict: raw.verdict === 'pass' ? 'pass' : 'fail',
    acceptanceMet: raw.acceptanceMet === true,
    gaps: Array.isArray(raw.gaps) ? raw.gaps : [],
    checkedArtifacts: Array.isArray(raw.checkedArtifacts) ? raw.checkedArtifacts : [],
    blocked: raw.blocked === true,
    blockReason: raw.blockReason ?? null,
    attemptedRoutes: Array.isArray(raw.attemptedRoutes) ? raw.attemptedRoutes : [],
    sessionId: typeof raw.sessionId === 'string' ? raw.sessionId : null,
    route: raw.route ?? null,
    stopReason: typeof raw.stopReason === 'string' ? raw.stopReason : 'unknown',
    usage: raw.usage ?? null,
    error: raw.error ?? null,
    outcomeUnknown: raw.outcomeUnknown === true,
  }
  result.protocolOk = protocolOk && result.stopReason !== 'error'
  return result
}

export class ManagedEngine {
  constructor({ archive, worker, artifactHasher, clock, logger, capabilities, taskId }) {
    this.archive = archive
    this.worker = worker
    this.artifactHasher = artifactHasher ?? defaultArtifactHasher
    this.clock = typeof clock === 'function' ? clock : nowMs
    this.logger = logger ?? console
    this.capabilities = capabilities ?? null
    this.taskId = taskId ?? archive.taskId
    this.state = foldRecords(this.taskId, archive.records)
    this.running = false
    this.control = undefined
    this.externalSignal = undefined
    this.activeRound = undefined
    this.stopRequest = undefined
    this.deadlineTimer = undefined
    this.stallKeys = []
    // Let the platform adapter archive child session logs through this engine's
    // archive and observe the engine identity (optional; unit tests omit it).
    this.worker.attach?.({ engine: this, archive: this.archive })
  }

  /** Create a task and durably commit its contract before any work starts. */
  static async create({
    dataRoot,
    contract,
    limits = { maxWorkUnits: null, deadline: null },
    rootSessionId,
    authorizationRef,
    source = null,
    worker,
    taskId,
    clock,
    sync = true,
    faults = {},
    artifactHasher,
    logger,
    capabilities,
  }) {
    if (typeof dataRoot !== 'string' || dataRoot.length === 0) throw new ArchiveError('BAD_DATA_ROOT', 'dataRoot is required')
    if (contract === null || typeof contract !== 'object') throw new ArchiveError('BAD_CONTRACT', 'contract is required')
    if (typeof contract.objective !== 'string' || contract.objective.trim() === '') {
      throw new ArchiveError('BAD_OBJECTIVE', 'contract.objective is required')
    }
    const id = taskId ?? newId('task')
    const dir = join(dataRoot, 'tasks', id)
    const archive = await TaskArchive.open({ dir, taskId: id, clock, sync, faults })
    if (archive.records.some(record => record.kind === 'task/created')) {
      await archive.close()
      throw new ArchiveError('TASK_EXISTS', `task ${id} already exists`)
    }
    const constraints = (Array.isArray(contract.constraints) ? contract.constraints : []).map((constraint, index) => ({
      id: typeof constraint?.id === 'string' ? constraint.id : `C${index + 1}`,
      text: typeof constraint?.text === 'string' ? constraint.text : String(constraint?.text ?? ''),
      source: typeof constraint?.source === 'string' ? constraint.source : 'user',
    }))
    try {
      await archive.append([{
        kind: 'task/created',
        payload: {
          contract: {
            revision: '1',
            objective: contract.objective,
            constraints,
            artifactScopes: Array.isArray(contract.artifactScopes) ? contract.artifactScopes : [],
          },
          limits: {
            maxWorkUnits: limits.maxWorkUnits ?? null,
            deadline: limits.deadline ?? null,
          },
          rootSessionId: rootSessionId ?? null,
          authorizationRef: authorizationRef ?? null,
          source,
          createdAt: archive.clock(),
        },
      }])
    } catch (error) {
      await archive.close()
      throw error
    }
    const engine = new ManagedEngine({ archive, worker, artifactHasher, clock, logger, capabilities, taskId: id })
    await engine.rebuildIndex()
    return engine
  }

  /** Load a committed task; uncommitted tails are quarantined by TaskArchive. */
  static async load({
    dataRoot,
    taskId,
    worker,
    artifactHasher,
    clock,
    logger,
    capabilities,
    sync = true,
    faults = {},
  }) {
    const dir = join(dataRoot, 'tasks', taskId)
    const archive = await TaskArchive.open({ dir, taskId, clock, sync, faults })
    if (!archive.records.some(record => record.kind === 'task/created')) {
      await archive.close()
      throw new ArchiveError('NOT_A_TASK', `task ${taskId} has no committed task/created record`)
    }
    return new ManagedEngine({ archive, worker, artifactHasher, clock, logger, capabilities, taskId })
  }

  static async listTaskIds(dataRoot) {
    return listTaskIds(dataRoot)
  }

  get phase() {
    return this.state.phase
  }

  /** Re-fold committed records after a direct archive append (e.g. reopening). */
  refresh() {
    this.#refresh()
    return this.state
  }

  status() {
    return projectStatus(this.state, { active: this.running, archivePath: this.archive.path })
  }

  d0(options) {
    return projectD0(this.state, options)
  }

  coverage() {
    return projectCoverage(this.state)
  }

  async rebuildIndex() {
    await this.archive.writeIndex({
      schemaVersion: this.state.schemaVersion,
      taskId: this.taskId,
      ...this.status(),
      generatedAt: this.clock(),
      watermark: this.state.watermark,
    })
  }

  async verifyArchive() {
    return this.archive.verify({ blobs: true })
  }

  /** Append a durable user correction. Revision must be the next decimal. */
  async correct({ changes, reason = '', revision } = {}) {
    const next = revision ?? (BigInt(this.state.contract.revision) + 1n).toString(10)
    await this.#append([{
      kind: 'task/correction',
      payload: {
        revision: next,
        changes: changes ?? {},
        reason,
        source: { kind: 'user-correction' },
        correctedAt: this.clock(),
      },
    }])
    if (this.running) {
      if (this.deadlineTimer !== undefined) clearTimeout(this.deadlineTimer)
      this.deadlineTimer = undefined
      this.#armDeadline()
    }
    return this.status()
  }

  async cancel(reason = 'user cancel') {
    this.stopRequest = { kind: 'cancelled', message: reason }
    if (!this.running) return this.#terminal('cancelled', { code: 'USER_CANCEL', message: reason })
    this.control?.abort({ kind: 'cancelled', message: reason })
    return { status: 'cancelled', requested: true, taskId: this.taskId }
  }

  async pause(reason = 'user pause') {
    this.stopRequest = { kind: 'paused', message: reason }
    if (!this.running) return this.#terminal('paused', { code: 'USER_PAUSE', message: reason })
    this.control?.abort({ kind: 'paused', message: reason })
    return { status: 'paused', requested: true, taskId: this.taskId }
  }

  /**
   * Drive the task until a terminal state or a pause.
   * @param {{signal?: AbortSignal}} [options]
   */
  async run({ signal } = {}) {
    if (this.running) throw new ArchiveError('ALREADY_RUNNING', `task ${this.taskId} is already being driven`)
    if (TERMINAL.has(this.state.phase)) return this.#buildResult(this.state.phase, this.state.phaseReason)
    this.running = true
    this.control = new AbortController()
    this.externalSignal = signal
    const onExternalAbort = () => {
      this.stopRequest ??= { kind: 'cancelled', message: 'external abort (user or host)' }
      this.control.abort(this.stopRequest)
    }
    if (signal !== undefined) {
      if (signal.aborted) onExternalAbort()
      else signal.addEventListener('abort', onExternalAbort, { once: true })
    }
    this.#armDeadline()
    try {
      if (this.state.phase === 'paused') {
        await this.#append([{
          kind: 'decision',
          payload: { kind: 'resume', text: 'User resumed the managed task; continuing from the committed watermark.', at: this.clock() },
        }])
        await this.#phase('execute')
      }
      if (this.control.signal.aborted) return await this.#stopTerminal()
      await this.#reconcileInterrupted()
      while (true) {
        if (this.control.signal.aborted) return await this.#stopTerminal()
        if (this.state.limits.deadline !== null && this.clock() >= this.state.limits.deadline) {
          this.stopRequest = { kind: 'deadline', message: `explicit deadline ${new Date(this.state.limits.deadline).toISOString()} reached` }
          this.control.abort(this.stopRequest)
          return await this.#stopTerminal()
        }
        const pending = this.#pending()
        if (pending.kind === 'verify') {
          await this.#runVerify(pending.unit)
          continue
        }
        if (pending.kind === 'complete') {
          const completed = await this.#tryComplete(pending.unit)
          if (completed !== null) return completed
          continue
        }
        if (this.#limitReached()) {
          return await this.#terminal('limits', {
            code: 'MAX_WORK_UNITS',
            message: `explicit maxWorkUnits=${this.state.limits.maxWorkUnits} reached`,
          })
        }
        await this.#runExecute(pending.unit)
        if (this.control.signal.aborted) return await this.#stopTerminal()
        await this.#runVerify(pending.unit)
        if (this.control.signal.aborted) return await this.#stopTerminal()
      }
    } catch (error) {
      if (error?.code === 'TASK_BLOCKED') {
        let reason = { code: 'EVIDENCED_BLOCK', message: 'Verifier reported an evidenced block.' }
        try { reason = JSON.parse(error.message) } catch { /* keep default */ }
        return await this.#terminal('blocked', reason)
      }
      if (error?.name === 'AbortError' || this.control.signal.aborted) {
        return await this.#stopTerminal(error)
      }
      this.logger?.error?.(`long-crusade: task ${this.taskId} failed: ${error?.stack ?? error}`)
      try {
        return await this.#terminal('error', {
          code: error?.code ?? 'ENGINE_ERROR',
          message: String(error?.message ?? error),
        })
      } catch (terminalError) {
        return this.#uncommittedError(error, terminalError)
      }
    } finally {
      if (this.deadlineTimer !== undefined) clearTimeout(this.deadlineTimer)
      this.deadlineTimer = undefined
      this.running = false
      this.control = undefined
      this.activeRound = undefined
      if (signal !== undefined) signal.removeEventListener('abort', onExternalAbort)
    }
  }

  #armDeadline() {
    const deadline = this.state.limits.deadline
    if (deadline === null) return
    const fire = () => {
      const remaining = deadline - this.clock()
      if (remaining <= 0) {
        this.stopRequest = { kind: 'deadline', message: `explicit deadline ${new Date(deadline).toISOString()} reached` }
        this.control.abort(this.stopRequest)
        return
      }
      this.deadlineTimer = setTimeout(fire, Math.min(remaining, 2_147_483_647))
      this.deadlineTimer.unref?.()
    }
    fire()
  }

  #limitReached() {
    const limit = this.state.limits.maxWorkUnits
    if (limit === null) return false
    return BigInt(this.state.units.length) >= BigInt(limit)
  }

  #pending() {
    const last = this.state.units.at(-1)
    if (last === undefined) return { kind: 'execute', unit: '1' }
    if (last.execute?.result !== undefined && last.execute?.result !== null && last.verify == null) {
      return { kind: 'verify', unit: last.unit }
    }
    if (last.verify != null && last.verify.verdict === 'pass'
      && last.verify.acceptanceMet === true && this.state.gaps.length === 0
      && last.verify.revision === this.state.contract.revision) {
      return { kind: 'complete', unit: last.unit }
    }
    return { kind: 'execute', unit: (BigInt(this.state.unitSequence) + 1n).toString(10) }
  }

  async #reconcileInterrupted() {
    const last = this.state.units.at(-1)
    if (last === undefined) return
    if (last.execute?.dispatch !== undefined && last.execute?.result === undefined && last.execute?.aborted === undefined) {
      await this.#append([
        {
          kind: 'unit/aborted',
          payload: {
            unit: last.unit,
            round: 'execute',
            reason: { code: 'OUTCOME_UNKNOWN', message: 'Process stopped after dispatch and before a committed result.' },
            abortedAt: this.clock(),
          },
        },
        {
          kind: 'decision',
          payload: {
            kind: 'outcome-unknown',
            text: `Unit ${last.unit} execute was dispatched (session ${last.execute.dispatch?.sessionId ?? 'unknown'}) but no result was committed. Do not blindly repeat side effects; reconcile actual target state first.`,
            at: this.clock(),
          },
        },
      ])
    }
    if (last.verify?.intent !== undefined && last.verify.verdict === undefined && last.verify.aborted === undefined) {
      await this.#append([{
        kind: 'unit/aborted',
        payload: {
          unit: last.unit,
          round: 'verify',
          reason: { code: 'OUTCOME_UNKNOWN', message: 'Verification stopped before a committed verdict; it will be re-run in a fresh context.' },
          abortedAt: this.clock(),
        },
      }])
    }
  }

  async #runExecute(unit) {
    const round = 'execute'
    const context = projectWorkOrder(this.state, { unit, round, stall: this.#stallFlag(), capabilities: this.capabilities })
    const promptHash = hashJson({ round, revision: this.state.contract.revision, context })
    await this.#append([{
      kind: 'unit/intent',
      payload: {
        unit,
        round,
        promptHash,
        contextPack: context,
        route: this.state.route,
        intentAt: this.clock(),
      },
    }])
    const result = await this.#invokeWorker({ unit, round, context })
    await this.#recordExecuteResult(unit, result, context.contractRevision)
  }

  async #runVerify(unit) {
    const round = 'verify'
    const context = projectWorkOrder(this.state, { unit, round, stall: this.#stallFlag(), capabilities: this.capabilities })
    context.coverage = this.coverage()
    const promptHash = hashJson({ round, revision: this.state.contract.revision, context })
    await this.#append([{
      kind: 'unit/intent',
      payload: {
        unit,
        round,
        promptHash,
        contextPack: context,
        route: this.state.route,
        intentAt: this.clock(),
      },
    }])
    const result = await this.#invokeWorker({ unit, round, context })
    await this.#recordVerifyResult(unit, result, context.contractRevision)
  }

  async #invokeWorker({ unit, round, context }) {
    let dispatched = false
    const onDispatch = async info => {
      if (dispatched) return
      dispatched = true
      await this.#append([{
        kind: 'unit/dispatch',
        payload: {
          unit,
          round,
          sessionId: info?.sessionId ?? null,
          route: info?.route ?? null,
          dispatchedAt: this.clock(),
        },
      }])
    }
    this.activeRound = { unit, round }
    let raw
    try {
      raw = await raceWithAbort(this.worker.runUnit({
        taskId: this.taskId,
        unit,
        round,
        revision: this.state.contract.revision,
        context,
        signal: this.control.signal,
        onDispatch,
      }), this.control.signal)
    } catch (error) {
      if (this.control.signal.aborted || error?.name === 'AbortError') {
        await this.#recordUnitAborted(unit, round, normalizeReason(this.control.signal))
        throw abortError(this.control.signal)
      }
      if (!dispatched) {
        // Failure before publication means no external action was started;
        // retrying the same round is safe and bounded by the engine's policy.
        await this.#append([{
          kind: 'decision',
          payload: { kind: 'infrastructure-retry', text: `Round ${round} of unit ${unit} failed before dispatch: ${error?.message ?? error}`, at: this.clock() },
        }])
        raw = await raceWithAbort(this.worker.runUnit({
          taskId: this.taskId,
          unit,
          round,
          revision: this.state.contract.revision,
          context,
          signal: this.control.signal,
          onDispatch,
        }), this.control.signal)
      } else {
        // The round was published; an external action may have happened. Record
        // OUTCOME_UNKNOWN and let the next fresh unit reconcile reality instead
        // of retrying the same prompt or declaring the whole task failed.
        await this.#recordUnitAborted(unit, round, {
          code: 'OUTCOME_UNKNOWN',
          message: `Worker round ${round} of unit ${unit} failed after dispatch; outcome is unknown and must be reconciled.`,
          detail: error?.message ?? String(error),
        })
        await this.#append([{
          kind: 'decision',
          payload: {
            kind: 'outcome-unknown',
            text: `Round ${round} of unit ${unit} failed after dispatch (${error?.message ?? error}). Do not repeat side effects; reconcile target state first.`,
            at: this.clock(),
          },
        }])
        return {
          protocolOk: false,
          output: '',
          summary: `OUTCOME_UNKNOWN: worker failed after dispatch: ${error?.message ?? error}`,
          artifacts: [],
          facts: [],
          evidence: [],
          verdict: 'fail',
          acceptanceMet: false,
          gaps: [{ id: 'outcome-unknown', text: `Unit ${unit} ${round} outcome is unknown after dispatch failure.`, severity: 'blocking' }],
          checkedArtifacts: [],
          blocked: false,
          blockReason: null,
          attemptedRoutes: [],
          sessionId: null,
          route: null,
          stopReason: 'error',
          usage: null,
          error: { code: 'OUTCOME_UNKNOWN', message: error?.message ?? String(error) },
          outcomeUnknown: true,
        }
      }
    }
    if (this.control.signal.aborted) {
      await this.#recordUnitAborted(unit, round, normalizeReason(this.control.signal))
      throw abortError(this.control.signal)
    }
    return normalizeWorkerResult(raw, round)
  }

  async #recordUnitAborted(unit, round, reason) {
    try {
      await this.#append([{
        kind: 'unit/aborted',
        payload: { unit, round, reason, abortedAt: this.clock() },
      }])
    } catch (error) {
      this.logger?.error?.(`long-crusade: could not record abort for ${unit}/${round}: ${error?.message ?? error}`)
    }
  }

  async #recordExecuteResult(unit, result, revision) {
    const artifacts = []
    let protocolOk = result.protocolOk
    const hashErrors = []
    for (const artifact of result.artifacts) {
      if (artifact === null || typeof artifact !== 'object') continue
      const id = typeof artifact.id === 'string' && artifact.id.length > 0 ? artifact.id : null
      if (id === null) {
        hashErrors.push('artifact without id')
        protocolOk = false
        continue
      }
      let actual
      try {
        actual = await this.artifactHasher(artifact)
      } catch (error) {
        hashErrors.push(`artifact ${id}: ${error?.message ?? error}`)
        protocolOk = false
        continue
      }
      if (typeof artifact.hash === 'string' && artifact.hash !== actual.hash) {
        hashErrors.push(`artifact ${id}: declared hash ${artifact.hash} != actual ${actual.hash}`)
        protocolOk = false
      }
      const latest = this.state.artifactRegistry[id]?.latest
      const sameContent = latest !== undefined && latest.hash === actual.hash && latest.path === artifact.path
      const version = sameContent ? latest.version : (latest === undefined ? '1' : (BigInt(latest.version) + 1n).toString(10))
      artifacts.push({
        id,
        version,
        hash: actual.hash,
        bytes: actual.bytes,
        path: typeof artifact.path === 'string' ? artifact.path : '',
        mediaType: typeof artifact.mediaType === 'string' ? artifact.mediaType : 'application/octet-stream',
      })
    }
    const output = await this.archive.putBlob(result.output ?? '', 'text/plain; charset=utf-8')
    await this.#append([{
      kind: 'unit/result',
      payload: {
        unit,
        round: 'execute',
        revision,
        protocolOk,
        stopReason: result.stopReason,
        summary: result.summary.slice(0, 4000),
        outputRef: { hash: output.hash, bytes: output.bytes },
        stream: result.stream ?? null,
        artifacts,
        facts: result.facts,
        evidence: result.evidence,
        sessionId: result.sessionId,
        route: result.route,
        error: result.error,
        hashErrors,
        finishedAt: this.clock(),
      },
    }])
    this.#afterRound(protocolOk)
  }

  async #recordVerifyResult(unit, result, revision) {
    const output = await this.archive.putBlob(result.output ?? '', 'text/plain; charset=utf-8')
    const current = latestArtifacts(this.state)
    const checked = new Map()
    for (const entry of result.checkedArtifacts) {
      const id = entry?.id
      const version = entry?.version
      const hash = entry?.hash
      if (typeof id === 'string' && typeof version === 'string') checked.set(id, { id, version, hash })
    }
    const missing = current.filter(artifact => !checked.has(artifact.id))
    const mismatched = current.filter(artifact => {
      const entry = checked.get(artifact.id)
      return entry !== undefined && entry.version !== artifact.version
    })
    let verdict = result.verdict
    let acceptanceMet = result.acceptanceMet && verdict === 'pass'
    const gaps = [...result.gaps]
    if (missing.length > 0) {
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({ id: 'unchecked-artifacts', text: `Verifier did not re-check artifacts: ${missing.map(item => item.id).join(', ')}`, severity: 'blocking' })
    }
    if (mismatched.length > 0) {
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({ id: 'stale-artifact-version', text: `Verifier checked a stale version of: ${mismatched.map(item => item.id).join(', ')}`, severity: 'blocking' })
    }
    if (!result.protocolOk) {
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({ id: 'verify-protocol', text: 'Verify worker did not return the declared structured protocol.', severity: 'blocking' })
    }
    if (result.blocked) {
      const attempted = Array.isArray(result.attemptedRoutes) ? result.attemptedRoutes : []
      if (result.blockReason !== null && attempted.length >= 2) {
        // An evidenced block still goes through the archive, but only after at
        // least two distinct attempted routes were recorded by the verifier.
        await this.#append([{
          kind: 'unit/verify',
          payload: {
            unit,
            verdict: 'fail',
            acceptanceMet: false,
            gaps: [...gaps, {
              id: 'blocked',
              text: `Verifier reports a block after ${attempted.length} attempted routes: ${typeof result.blockReason?.message === 'string' ? result.blockReason.message : JSON.stringify(result.blockReason)}`,
              severity: 'blocking',
            }],
            evidence: result.evidence,
            checkedArtifacts: [...checked.values()],
            stream: result.stream ?? null,
            sessionId: result.sessionId,
            route: result.route,
            summary: result.summary,
            outputRef: { hash: output.hash, bytes: output.bytes },
            protocolOk: result.protocolOk,
            revision,
            finishedAt: this.clock(),
          },
        }])
        this.#afterRound(false)
        throw new ArchiveError('TASK_BLOCKED', JSON.stringify({ reason: result.blockReason, attemptedRoutes: attempted }))
      }
    }
    await this.#append([{
      kind: 'unit/verify',
      payload: {
        unit,
        verdict,
        acceptanceMet,
        gaps,
        evidence: result.evidence,
        evidenceRefs: result.evidence.map(item => item?.id).filter(Boolean),
        checkedArtifacts: [...checked.values()],
        stream: result.stream ?? null,
        sessionId: result.sessionId,
        route: result.route,
        summary: result.summary,
        outputRef: { hash: output.hash, bytes: output.bytes },
        protocolOk: result.protocolOk,
        revision,
        finishedAt: this.clock(),
      },
    }])
    this.#afterRound(verdict === 'pass' && acceptanceMet)
  }

  #afterRound(progress) {
    const key = progressKey(this.state)
    this.stallKeys.push(key)
    if (this.stallKeys.length > STALL_THRESHOLD) this.stallKeys.shift()
  }

  #stallFlag() {
    if (this.stallKeys.length < STALL_THRESHOLD) return false
    return this.stallKeys.every(key => key === this.stallKeys[0])
  }

  async #tryComplete(unit) {
    const verify = this.state.units.at(-1)?.verify
    if (verify == null) return null
    const gaps = []
    if (verify.revision !== this.state.contract.revision) {
      gaps.push({ id: 'revision-changed', text: `Verification covered revision ${verify.revision}, current revision is ${this.state.contract.revision}.`, severity: 'blocking' })
    }
    // Re-hash every declared artifact after the verify round. Evidence is bound
    // to versions and bytes, not to a model's claim.
    for (const artifact of latestArtifacts(this.state)) {
      let actual
      try {
        actual = await this.artifactHasher(artifact)
      } catch (error) {
        gaps.push({ id: `artifact-missing:${artifact.id}`, text: `Cannot re-read artifact ${artifact.id}: ${error?.message ?? error}`, severity: 'blocking' })
        continue
      }
      if (actual.hash !== artifact.hash) {
        gaps.push({ id: `artifact-changed:${artifact.id}`, text: `Artifact ${artifact.id}@${artifact.version} changed after verification (${artifact.hash} -> ${actual.hash}).`, severity: 'blocking' })
      }
    }
    const integrity = await this.archive.verify({ blobs: true })
    if (!integrity.ok) {
      gaps.push({ id: 'archive-integrity', text: `Archive verification failed: ${integrity.errors.map(error => error.code).join(', ')}`, severity: 'blocking' })
    }
    if (this.archive.uncommittedCount > 0) {
      gaps.push({ id: 'uncommitted-records', text: 'Uncommitted archive records exist; completion cannot be published.', severity: 'blocking' })
    }
    if (gaps.length > 0) {
      await this.#append([
        { kind: 'gap/add', payload: { gaps, at: this.clock() } },
        {
          kind: 'decision',
          payload: {
            kind: 'completion-rejected',
            text: `Completion check rejected after unit ${unit}: ${gaps.map(gap => gap.id).join(', ')}`,
            at: this.clock(),
          },
        },
      ])
      return null
    }
    return await this.#terminal('complete', { code: 'VERIFIED_COMPLETE', message: 'Verify round passed and artifacts re-checked.' })
  }

  async #phase(phase) {
    await this.#append([{ kind: 'task/phase', payload: { phase, at: this.clock() } }])
  }

  async #append(entries) {
    await this.archive.append(entries)
    this.#refresh()
  }

  #refresh() {
    this.state = foldRecords(this.taskId, this.archive.records)
  }

  async #terminal(kind, reason) {
    if (TERMINAL.has(this.state.phase)) return this.#buildResult(this.state.phase, this.state.phaseReason)
    const result = this.#buildResult(kind, reason)
    await this.#append([{
      kind: `task/${kind}`,
      payload: {
        reason,
        result: {
          artifacts: result.artifacts,
          evidenceIds: result.evidence.map(item => item.id),
          gaps: result.gaps,
          watermarkBefore: result.watermark,
          unitSequence: result.unitSequence,
          contractRevision: result.contractRevision,
        },
      },
    }])
    await this.rebuildIndex()
    return this.#buildResult(kind, reason)
  }

  async #stopTerminal(error) {
    const stop = this.stopRequest ?? normalizeReason(this.control?.signal ?? new AbortController().signal)
    if (stop.kind === 'paused') return this.#terminal('paused', { code: 'USER_PAUSE', message: stop.message ?? 'paused' })
    if (stop.kind === 'deadline') return this.#terminal('limits', { code: 'DEADLINE', message: stop.message ?? 'deadline reached' })
    if (stop.kind === 'blocked') return this.#terminal('blocked', stop)
    return this.#terminal('cancelled', { code: 'USER_CANCEL', message: stop.message ?? 'cancelled', detail: error?.message })
  }

  #uncommittedError(original, terminalError) {
    return {
      schemaVersion: 1,
      taskId: this.taskId,
      status: 'error',
      phase: this.state.phase,
      committed: false,
      error: {
        code: 'PERSISTENCE_FAILED',
        message: `Could not commit terminal state: ${terminalError?.message ?? terminalError}`,
        original: original?.message ?? String(original),
      },
      archive: { dir: this.archive.path },
    }
  }

  #buildResult(status, reason) {
    const last = this.state.units.at(-1)
    return {
      schemaVersion: 1,
      taskId: this.taskId,
      contractRevision: this.state.contract.revision,
      status,
      phase: status,
      rootSessionId: this.state.rootSessionId,
      unitSequence: this.state.unitSequence,
      objective: this.state.contract.objective,
      constraints: effectiveConstraints(this.state),
      artifacts: latestArtifacts(this.state),
      evidence: evidenceForCurrentArtifacts(this.state),
      gaps: this.state.gaps,
      limits: this.state.limits,
      watermark: this.state.watermark,
      route: last?.verify?.route ?? last?.execute?.result?.route ?? this.state.route,
      reason,
      startedAt: this.state.createdAt,
      finishedAt: this.clock(),
      archive: { dir: this.archive.path, records: this.state.recordCount },
    }
  }
}

export { formatDecimal, parseDecimal }

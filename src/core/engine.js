/**
 * ManagedTask coordinator: code owns the task lifecycle, workers own problem
 * solving. The engine has no default work-unit cap; only explicit user limits,
 * cancellation, deadline, verified completion, or an evidenced block stop it.
 */
import { realpath, stat } from 'node:fs/promises'
import { isAbsolute, join, resolve as resolvePath, sep } from 'node:path'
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
  applyRecord,
  foldRecords,
  latestArtifacts,
  progressKey,
  validateCorrection,
  validateLimits,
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
  return { kind: 'cancel', message: typeof reason === 'string' && reason !== '' ? reason : 'aborted' }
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
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      protocolOk: false,
      output: '',
      summary: '',
      artifacts: [],
      facts: [],
      evidence: [],
      verdict: 'fail',
      acceptanceMet: false,
      gaps: [{ id: 'worker-protocol', text: 'worker returned no structured result', severity: 'blocking' }],
      coverageGaps: [],
      stream: null,
      checkedArtifacts: [],
      blocked: false,
      blockReason: null,
      attemptedRoutes: [],
      sessionId: null,
      route: null,
      stopReason: 'error',
      usage: null,
      error: { code: 'WORKER_PROTOCOL', message: 'worker returned no structured result' },
      outcomeUnknown: false,
    }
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
    coverageGaps: Array.isArray(raw.coverageGaps) ? raw.coverageGaps : [],
    stream: raw.stream ?? null,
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
  constructor({ archive, worker, artifactHasher, clock, logger, capabilities, taskId, workspaceRoot = null }) {
    this.archive = archive
    this.workspaceRoot = workspaceRoot
    this.worker = worker
    this.artifactHasher = artifactHasher ?? defaultArtifactHasher
    this.clock = typeof clock === 'function' ? clock : nowMs
    this.logger = logger ?? console
    this.capabilities = capabilities ?? null
    this.taskId = taskId ?? archive.taskId
    this.state = foldRecords(this.taskId, archive.records)
    archive.trimPayloads?.()
    this.mutationChain = Promise.resolve()
    this.completionRejections = 0
    this.appendListener = result => {
      this.applyCommittedRecords([...(result.records ?? []), ...(result.receipt === null || result.receipt === undefined ? [] : [result.receipt])])
    }
    archive.onAppend?.(this.appendListener)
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
    workspaceRoot = null,
  }) {
    if (typeof dataRoot !== 'string' || dataRoot.length === 0) throw new ArchiveError('BAD_DATA_ROOT', 'dataRoot is required')
    if (contract === null || typeof contract !== 'object') throw new ArchiveError('BAD_CONTRACT', 'contract is required')
    if (typeof contract.objective !== 'string' || contract.objective.trim() === '') {
      throw new ArchiveError('BAD_OBJECTIVE', 'contract.objective is required')
    }
    const normalizedLimits = validateLimits(limits)
    const normalizedScopes = (Array.isArray(contract.artifactScopes) ? contract.artifactScopes : []).map(scope => {
      const value = typeof scope === 'string' ? { id: scope, path: scope } : (scope ?? {})
      if (typeof value.path !== 'string' || value.path.trim() === '') {
        throw new ArchiveError('BAD_SCOPE', 'artifact scope path must not be empty')
      }
      return {
        ...value,
        path: isAbsolute(value.path) ? resolvePath(value.path) : resolvePath(workspaceRoot ?? process.cwd(), value.path),
      }
    })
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
            artifactScopes: normalizedScopes,
          },
          limits: normalizedLimits,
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
    try {
      const engine = new ManagedEngine({ archive, worker, artifactHasher, clock, logger, capabilities, taskId: id, workspaceRoot })
      if (engine.state.recordErrors.length > 0) {
        throw new ArchiveError('BAD_CREATED', `task creation produced an unreadable authority: ${engine.state.recordErrors[0].message}`)
      }
      await engine.rebuildIndex()
      return engine
    } catch (error) {
      await archive.close()
      throw error
    }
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
    mode = 'write',
    workspaceRoot = null,
  }) {
    const dir = join(dataRoot, 'tasks', taskId)
    const archive = await TaskArchive.open({ dir, taskId, clock, sync, faults, mode })
    try {
      if (!archive.records.some(record => record.kind === 'task/created')) {
        throw new ArchiveError('NOT_A_TASK', `task ${taskId} has no committed task/created record`)
      }
      const engine = new ManagedEngine({ archive, worker, artifactHasher, clock, logger, capabilities, taskId, workspaceRoot })
      const authorityErrors = engine.state.recordErrors.filter(error => error.kind === 'task/created' || error.kind === 'task/correction')
      if (authorityErrors.length > 0) {
        throw new ArchiveError('BAD_AUTHORITY', `task authority is unreadable: ${authorityErrors[0].message}`)
      }
      return engine
    } catch (error) {
      await archive.close()
      throw error
    }
  }

  static async listTaskIds(dataRoot) {
    return listTaskIds(dataRoot)
  }

  get phase() {
    return this.state.phase
  }

  /** Apply records appended outside #append (e.g. a phase transition). */
  applyCommittedRecords(records = []) {
    for (const record of records) applyRecord(this.state, record)
  }

  /** Build a current snapshot result (used when a control call lands during settlement). */
  snapshotResult(status = this.state.phase, reason = this.state.phaseReason) {
    return this.#buildResult(status, reason)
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
    const run = this.mutationChain.then(() => this.#correctInternal({ changes, reason, revision }))
    this.mutationChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #correctInternal({ changes, reason = '', revision } = {}) {
    if (this.state.phase === 'complete' || this.state.phase === 'cancelled') {
      throw new ArchiveError('TASK_TERMINAL', `task ${this.taskId} is ${this.state.phase}; start a new task`)
    }
    const next = revision ?? (BigInt(this.state.contract.revision) + 1n).toString(10)
    // Validate before writing: a bad correction must not poison the authority.
    validateCorrection(this.state, changes ?? {}, next)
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
    this.completionRejections = 0
    if (this.running) {
      if (this.deadlineTimer !== undefined) clearTimeout(this.deadlineTimer)
      this.deadlineTimer = undefined
      this.#armDeadline()
    }
    try { await this.rebuildIndex() } catch { /* derived index is best-effort */ }
    return this.status()
  }

  async cancel(reason = 'user cancel') {
    const run = this.mutationChain.then(() => this.#cancelInternal(reason))
    this.mutationChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #cancelInternal(reason = 'user cancel') {
    if (!this.running && (this.state.phase === 'complete' || this.state.phase === 'cancelled')) {
      return { ...this.#buildResult(this.state.phase, this.state.phaseReason), cancelRequested: false, alreadyTerminal: true }
    }
    if (!this.running && ['blocked', 'error', 'limits'].includes(this.state.phase)) {
      return this.#terminal('cancelled', { code: 'USER_CANCEL', message: reason }, { force: true })
    }
    this.#requestStop('cancelled', reason)
    if (!this.running) return this.#terminal('cancelled', { code: 'USER_CANCEL', message: reason })
    this.control?.abort({ kind: 'cancelled', message: reason })
    return { status: 'cancelled', requested: true, taskId: this.taskId }
  }

  async pause(reason = 'user pause') {
    const run = this.mutationChain.then(() => this.#pauseInternal(reason))
    this.mutationChain = run.then(() => undefined, () => undefined)
    return run
  }

  async #pauseInternal(reason = 'user pause') {
    if (!this.running && this.state.phase === 'paused') {
      return { ...this.#buildResult('paused', this.state.phaseReason), pauseRequested: false, alreadyPaused: true }
    }
    if (!this.running && TERMINAL.has(this.state.phase)) {
      return { ...this.#buildResult(this.state.phase, this.state.phaseReason), pauseRequested: false, alreadyTerminal: true }
    }
    this.#requestStop('paused', reason)
    if (!this.running) return this.#terminal('paused', { code: 'USER_PAUSE', message: reason })
    this.control?.abort({ kind: 'paused', message: reason })
    return { status: 'paused', requested: true, taskId: this.taskId }
  }

  /** User intent wins over a racing deadline; deadline never overwrites a stop. */
  #requestStop(kind, message) {
    if (this.stopRequest?.kind === 'cancelled') return
    if (kind === 'deadline' && this.stopRequest !== undefined) return
    this.stopRequest = { kind, message }
  }

  /**
   * Drive the task until a terminal state or a pause.
   * @param {{signal?: AbortSignal}} [options]
   */
  /** Re-open a blocked/error/limits task into execute; used by explicit resume. */
  async reopen(reason = 'resume') {
    const run = this.mutationChain.then(async () => {
      if (this.state.phase === 'complete' || this.state.phase === 'cancelled') {
        throw new ArchiveError('TASK_TERMINAL', `task ${this.taskId} is ${this.state.phase}; start a new task`)
      }
      if (!['blocked', 'error', 'limits'].includes(this.state.phase)) return this.status()
      await this.#append([
        { kind: 'decision', payload: { kind: 'resume-reopen', text: String(reason), at: this.clock() } },
        { kind: 'task/phase', payload: { phase: 'execute', at: this.clock(), reason: { code: 'USER_RESUME', message: String(reason) } } },
      ])
      this.completionRejections = 0
      this.stopRequest = undefined
      return this.status()
    })
    this.mutationChain = run.then(() => undefined, () => undefined)
    return run
  }

  async run({ signal } = {}) {
    if (this.running) throw new ArchiveError('ALREADY_RUNNING', `task ${this.taskId} is already being driven`)
    // A pause/cancel request from a previous drive must not decide the next
    // deadline or host abort. New user intent arrives through cancel()/pause()
    // after this run starts.
    this.stopRequest = undefined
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
          this.#requestStop('deadline', `explicit deadline ${new Date(this.state.limits.deadline).toISOString()} reached`)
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
          if (this.control?.signal.aborted || this.stopRequest !== undefined) {
            return await this.#stopTerminal()
          }
          if (this.#hasBlockingEvidenceGap()) {
            return await this.#terminal('blocked', {
              code: 'EVIDENCE_GAP',
              message: 'A scope or information-loss gap makes completion unsafe for this revision.',
            })
          }
          continue
        }
        if (this.#limitReached()) {
          return await this.#safeTerminal('limits', {
            code: 'MAX_WORK_UNITS',
            message: `explicit maxWorkUnits=${this.state.limits.maxWorkUnits} reached`,
          })
        }
        await this.#runExecute(pending.unit)
        if (this.control.signal.aborted) return await this.#stopTerminal()
        // A correction may have landed while execute was in flight. Never bind
        // a verify round to a superseded execute result; allocate a fresh unit.
        const justExecuted = this.state.units.at(-1)?.execute?.result
        if (justExecuted !== undefined && justExecuted !== null
          && justExecuted.revision !== this.state.contract.revision) continue
        await this.#runVerify(pending.unit)
        if (this.control.signal.aborted) return await this.#stopTerminal()
      }
    } catch (error) {
    if (error?.code === 'TASK_BLOCKED') {
      if (this.control.signal.aborted || this.stopRequest !== undefined) return await this.#stopTerminal(error)
      let reason = { code: 'EVIDENCED_BLOCK', message: 'Verifier reported an evidenced block.' }
        try { reason = JSON.parse(error.message) } catch { /* keep default */ }
        return await this.#safeTerminal('blocked', reason, error)
      }
      if (this.control.signal.aborted) {
        try {
          return await this.#stopTerminal(error)
        } catch (terminalError) {
          return this.#uncommittedError(error, terminalError)
        }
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
        this.#requestStop('deadline', `explicit deadline ${new Date(deadline).toISOString()} reached`)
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
    if (this.state.forceExecute) {
      return { kind: 'execute', unit: (BigInt(this.state.unitSequence) + 1n).toString(10) }
    }
    if (last.execute?.result !== undefined && last.execute?.result !== null) {
      if (last.execute.result.revision !== this.state.contract.revision) {
        return { kind: 'execute', unit: (BigInt(this.state.unitSequence) + 1n).toString(10) }
      }
      if (last.verify == null || last.verify.verdict === undefined) {
        return { kind: 'verify', unit: last.unit }
      }
    }
    if (last.verify != null && last.verify.verdict === 'pass'
      && last.verify.acceptanceMet === true
      && last.verify.revision === this.state.contract.revision) {
      const blocking = this.state.gaps.filter(gap => gap.severity === 'blocking')
      // Mechanical gaps need another execute/verify unit; verify-declared
      // blocking gaps are reviewed by #tryComplete (and its two-strike bound).
      if (blocking.every(gap => gap.source === 'verify')) return { kind: 'complete', unit: last.unit }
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
      if (this.control.signal.aborted) {
        await this.#recordUnitAborted(unit, round, normalizeReason(this.control.signal))
        throw abortError(this.control.signal)
      }
      if (error?.name === 'AbortError') {
        // A worker/provider abort without an engine stop is infrastructure
        // failure, not a user cancellation.
        if (dispatched) return await this.#recordOutcomeUnknown(unit, round, error)
        await this.#recordUnitAborted(unit, round, { code: 'WORKER_ABORT', message: error?.message ?? 'worker aborted' })
        throw error
      }
      if (!dispatched) {
        // Failure before publication means no external action was started;
        // retrying the same round is safe and bounded by the engine's policy.
        await this.#append([{
          kind: 'decision',
          payload: { kind: 'infrastructure-retry', text: `Round ${round} of unit ${unit} failed before dispatch: ${error?.message ?? error}`, at: this.clock() },
        }])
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
        } catch (retryError) {
          if (this.control.signal.aborted) {
            await this.#recordUnitAborted(unit, round, normalizeReason(this.control.signal))
            throw abortError(this.control.signal)
          }
          if (retryError?.name === 'AbortError') {
            if (dispatched) return await this.#recordOutcomeUnknown(unit, round, retryError)
            await this.#recordUnitAborted(unit, round, { code: 'WORKER_ABORT', message: retryError?.message ?? 'worker aborted' })
            throw retryError
          }
          if (dispatched) return await this.#recordOutcomeUnknown(unit, round, retryError)
          // Both attempts failed before publication: no external action was
          // started, so this is a resumable infrastructure error, not an
          // OUTCOME_UNKNOWN that must be reconciled.
          throw retryError
        }
      } else {
        // The round was published; an external action may have happened. Record
        // OUTCOME_UNKNOWN and let the next fresh unit reconcile reality instead
        // of retrying the same prompt or declaring the whole task failed.
        return await this.#recordOutcomeUnknown(unit, round, error)
      }
    }
    if (this.control.signal.aborted) {
      await this.#recordUnitAborted(unit, round, normalizeReason(this.control.signal))
      throw abortError(this.control.signal)
    }
    return normalizeWorkerResult(raw, round)
  }

  async #recordOutcomeUnknown(unit, round, error) {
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
      gaps: [{
        id: 'outcome-unknown',
        text: `Unit ${unit} ${round} outcome is unknown after dispatch failure.`,
        severity: 'blocking',
        reconcilable: true,
      }],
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
    const scopeViolations = []
    const seenArtifactIds = new Set()
    for (const artifact of result.artifacts) {
      if (artifact === null || typeof artifact !== 'object') continue
      const id = typeof artifact.id === 'string' && artifact.id.length > 0 ? artifact.id : null
      if (id === null) {
        hashErrors.push('artifact without id')
        protocolOk = false
        continue
      }
      if (seenArtifactIds.has(id)) {
        hashErrors.push(`duplicate artifact id ${id}`)
        protocolOk = false
        continue
      }
      seenArtifactIds.add(id)
      if (await this.#violatesScope(artifact.path)) {
        protocolOk = false
        scopeViolations.push({
          artifactId: id,
          path: String(artifact.path ?? ''),
          // The contract may have been corrected while this round ran; a
          // violation detected under the current scopes must remain visible at
          // that current revision.
          revision: this.state.contract.revision,
        })
        hashErrors.push(`artifact ${id} is outside the declared artifact scopes`)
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
        scopeViolations,
        coverageGaps: result.coverageGaps ?? [],
        gaps: result.gaps,
        facts: result.facts,
        evidence: result.evidence,
        outcomeUnknown: result.outcomeUnknown === true,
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
    const badHash = current.filter(artifact => {
      const entry = checked.get(artifact.id)
      return entry !== undefined && entry.hash !== artifact.hash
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
    if (badHash.length > 0) {
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({ id: 'unchecked-artifact-hash', text: `Verifier did not bind the current artifact hash for: ${badHash.map(item => item.id).join(', ')}`, severity: 'blocking' })
    }
    if (!result.protocolOk) {
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({ id: 'verify-protocol', text: 'Verify worker did not return the declared structured protocol.', severity: 'blocking' })
    }
    if (result.blocked) {
      if (revision !== this.state.contract.revision) {
        // A correction landed while the verifier ran; this block is bound to a
        // superseded revision. Let the loop start a fresh execute/verify.
        return
      }
      const attempted = Array.isArray(result.attemptedRoutes) ? result.attemptedRoutes : []
      const distinctAttempts = [...new Set(attempted.map(route => JSON.stringify(route)))]
      if (result.blockReason !== null && distinctAttempts.length >= 2) {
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
              text: `Verifier reports a block after ${distinctAttempts.length} attempted routes: ${typeof result.blockReason?.message === 'string' ? result.blockReason.message : JSON.stringify(result.blockReason)}`,
              severity: 'blocking',
            }],
            coverageGaps: result.coverageGaps ?? [],
            evidence: result.evidence,
            checkedArtifacts: [...checked.values()],
            stream: result.stream ?? null,
            sessionId: result.sessionId,
            route: result.route,
            summary: result.summary,
            outputRef: { hash: output.hash, bytes: output.bytes },
            protocolOk: result.protocolOk,
            executeRevision: this.state.units.at(-1)?.execute?.result?.revision ?? null,
            revision,
            finishedAt: this.clock(),
          },
        }])
        this.#afterRound(false)
        if (revision !== this.state.contract.revision) return
        throw new ArchiveError('TASK_BLOCKED', JSON.stringify({ reason: result.blockReason, attemptedRoutes: attempted, revision }))
      }
      // A block without two distinct attempted routes cannot be honored as a
      // terminal block, but it must never be downgraded to a pass either.
      verdict = 'fail'
      acceptanceMet = false
      gaps.push({
        id: 'unevidenced-block',
        text: 'Verifier declared a block without a block reason and two distinct attempted routes.',
        severity: 'blocking',
      })
    }
    await this.#append([{
      kind: 'unit/verify',
      payload: {
        unit,
        verdict,
        acceptanceMet,
        gaps,
        coverageGaps: result.coverageGaps ?? [],
        evidence: result.evidence,
        evidenceRefs: result.evidence.map(item => item?.id).filter(Boolean),
        checkedArtifacts: [...checked.values()],
        stream: result.stream ?? null,
        sessionId: result.sessionId,
        route: result.route,
        summary: result.summary,
        outputRef: { hash: output.hash, bytes: output.bytes },
        protocolOk: result.protocolOk,
        executeRevision: this.state.units.at(-1)?.execute?.result?.revision ?? null,
        revision,
        finishedAt: this.clock(),
      },
    }])
    this.#afterRound(verdict === 'pass' && acceptanceMet)
  }

  async #isWithinScope(artifactPath, scope) {
    if (typeof artifactPath !== 'string' || artifactPath === '') return false
    if (typeof scope.path !== 'string' || scope.path === '') return false
    const lexical = isAbsolute(artifactPath) ? resolvePath(artifactPath) : resolvePath(this.workspaceRoot ?? process.cwd(), artifactPath)
    const candidate = await realpath(lexical).catch(() => lexical)
    const baseLexical = isAbsolute(scope.path) ? resolvePath(scope.path) : resolvePath(this.workspaceRoot ?? process.cwd(), scope.path)
    const base = await realpath(baseLexical).catch(() => baseLexical)
    const normalize = value => process.platform === 'win32' ? value.toLowerCase() : value
    const normalized = normalize(candidate)
    const rawBase = normalize(base)
    const isRoot = rawBase === sep || /^[A-Za-z]:[\\/]$/.test(rawBase)
    const lower = isRoot ? rawBase : rawBase.replace(/[\\/]+$/, '')
    if (isRoot) return normalized.startsWith(lower)
    return normalized === lower || normalized.startsWith(`${lower}${sep}`)
  }

  async #violatesScope(artifactPath) {
    const scopes = this.state.contract.artifactScopes
    if (scopes.length === 0) return false
    if (typeof artifactPath !== 'string' || artifactPath === '') return false
    for (const scope of scopes) {
      if (await this.#isWithinScope(artifactPath, scope)) return false
    }
    return true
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

  #hasBlockingEvidenceGap() {
    const revision = this.state.contract.revision
    const persistedRejections = this.state.decisions.filter(decision => decision.kind === 'completion-rejected'
      && decision.revision === revision
      && decision.generation === this.state.resumeGeneration).length
    const rejections = Math.max(this.completionRejections, persistedRejections)
    const sticky = this.state.stickyGaps.some(gap => gap.revision === revision)
    return this.state.scopeViolations.some(item => item.revision === revision)
      || this.state.coverageGaps.some(item => item.revision === revision)
      || (sticky && rejections >= 2)
  }

  async #tryComplete(unit) {
    const verify = this.state.units.at(-1)?.verify
    if (verify == null) return null
    const revisionAtCheck = this.state.contract.revision
    const drifted = () => this.state.contract.revision !== revisionAtCheck
      || verify.revision !== revisionAtCheck
    const gaps = []
    // Verify-declared blocking gaps are mechanically reviewed here, so the
    // run loop cannot loop forever on a pass-with-blocking-gap verifier.
    for (const gap of this.state.gaps) {
      if (gap?.severity === 'blocking') {
        gaps.push({
          id: gap.id ?? 'verify-gap',
          text: gap.text ?? 'Verify round left a blocking gap',
          severity: 'blocking',
        })
      }
    }
    if (verify.revision !== this.state.contract.revision) {
      gaps.push({ id: 'revision-changed', text: `Verification covered revision ${verify.revision}, current revision is ${this.state.contract.revision}.`, severity: 'blocking' })
    }
    // Blocking execute gaps are revision-scoped and stay blocking until the
    // contract is corrected; a later clean unit must not erase them.
    for (const unit of this.state.units) {
      const execute = unit.execute?.result
      if (execute === undefined || execute.revision !== this.state.contract.revision) continue
      if (execute.protocolOk === false && execute.outcomeUnknown !== true) {
        gaps.push({ id: `execute-protocol:${unit.unit}`, text: 'Execute worker did not return the declared structured protocol.', severity: 'blocking' })
      }
      const isLatestUnit = unit.unit === this.state.units.at(-1)?.unit
      for (const gap of execute.gaps ?? []) {
        // An OUTCOME_UNKNOWN from an older unit is reconciled by the later unit
        // that the engine deliberately ran; it remains blocking on the latest.
        if (gap?.reconcilable === true && !isLatestUnit) continue
        if (gap?.severity === 'blocking') {
          gaps.push({
            id: `execute-gap:${unit.unit}:${gap.id ?? gap.text ?? 'gap'}`,
            text: `Execute round reported a blocking gap: ${gap.text ?? gap.id ?? 'gap'}`,
            severity: 'blocking',
          })
        }
      }
    }
    const coverageGaps = this.state.coverageGaps.filter(gap => gap.revision === this.state.contract.revision)
    if (coverageGaps.length > 0) {
      gaps.push({ id: 'information-loss', text: coverageGaps.map(gap => gap.text).join(' '), severity: 'blocking' })
    }
    const scopeViolations = this.state.scopeViolations.filter(violation => violation.revision === this.state.contract.revision)
    if (scopeViolations.length > 0) {
      gaps.push({
        id: 'artifact-scope-violation',
        text: `Worker produced artifacts outside the declared scopes: ${scopeViolations.map(violation => `${violation.artifactId} (${violation.path})`).join(', ')}`,
        severity: 'blocking',
      })
    }
    for (const scope of this.state.contract.artifactScopes) {
      if (scope.required === false) continue
      const artifacts = latestArtifacts(this.state)
      let present = false
      for (const artifact of artifacts) {
        if (await this.#isWithinScope(artifact.path, scope)) { present = true; break }
      }
      if (drifted()) return null
      if (!present) {
        gaps.push({
          id: `required-scope:${scope.id}`,
          text: `Required artifact scope ${scope.path} has no recorded artifact.`,
          severity: 'blocking',
        })
      }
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
      if (drifted()) return null
      if (actual.hash !== artifact.hash) {
        gaps.push({ id: `artifact-changed:${artifact.id}`, text: `Artifact ${artifact.id}@${artifact.version} changed after verification (${artifact.hash} -> ${actual.hash}).`, severity: 'blocking' })
      }
    }
    if (drifted()) return null
    const integrity = await this.archive.verify({ blobs: true })
    if (drifted()) return null
    if (!integrity.ok) {
      gaps.push({ id: 'archive-integrity', text: `Archive verification failed: ${integrity.errors.map(error => error.code).join(', ')}`, severity: 'blocking' })
    }
    if (this.archive.uncommittedCount > 0) {
      gaps.push({ id: 'uncommitted-records', text: 'Uncommitted archive records exist; completion cannot be published.', severity: 'blocking' })
    }
    // A control call that landed during the completion checks wins over a
    // completion that has not been committed yet.
    if (this.control?.signal.aborted || this.stopRequest !== undefined) return null
    if (drifted()) return null
    if (gaps.length > 0) {
      this.completionRejections += 1
      await this.#append([
        { kind: 'gap/add', payload: { gaps, sticky: true, revision: this.state.contract.revision, at: this.clock() } },
        {
          kind: 'decision',
          payload: {
            kind: 'completion-rejected',
            revision: this.state.contract.revision,
            generation: this.state.resumeGeneration,
            text: `Completion check rejected after unit ${unit}: ${gaps.map(gap => gap.id).join(', ')}`,
            at: this.clock(),
          },
        },
      ])
      return null
    }
    return await this.#terminal('complete', { code: 'VERIFIED_COMPLETE', message: 'Verify round passed and artifacts re-checked.' }, { expectedRevision: revisionAtCheck })
  }

  async #phase(phase) {
    await this.#append([{ kind: 'task/phase', payload: { phase, at: this.clock() } }])
  }

  async #append(entries) {
    // The archive's append listener applies exactly the newly committed
    // records to this.state. Keeping the single funnel also covers stream,
    // capability, and parent-session appends made outside the engine.
    return this.archive.append(entries)
  }

  async #terminal(kind, reason, { force = false, expectedRevision = null } = {}) {
    if (kind === 'complete' && expectedRevision !== null) {
      const run = this.mutationChain.then(async () => {
        if (this.state.contract.revision !== expectedRevision) return null
        if (this.state.gaps.some(gap => gap?.severity === 'blocking')) return null
        return this.#terminalInternal(kind, reason, { force })
      })
      this.mutationChain = run.then(() => undefined, () => undefined)
      return run
    }
    return this.#terminalInternal(kind, reason, { force })
  }

  async #terminalInternal(kind, reason, { force = false } = {}) {
    if (!force && TERMINAL.has(this.state.phase)) return this.#buildResult(this.state.phase, this.state.phaseReason)
    // Completion is committed on this check; a control landing after the
    // append is a linearization point, not a lost pause/cancel.
    if (kind === 'complete' && (this.control?.signal.aborted || this.stopRequest !== undefined)) {
      return await this.#stopTerminal()
    }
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
    // index.json is derived. A failure to rewrite it must not mislabel a
    // durable terminal append as PERSISTENCE_FAILED.
    try { await this.rebuildIndex() } catch { /* derived index is best-effort */ }
    // A cancel landing during a blocked/limits/paused terminal append wins.
    // Completion is its own linearization point; do not rewrite a committed
    // complete into cancelled. If the override append fails, the first terminal
    // is already durable; report it rather than retrying the terminal path.
    if ((kind === 'blocked' || kind === 'limits' || kind === 'paused')
      && this.stopRequest?.kind === 'cancelled') {
      try {
        return await this.#terminal('cancelled', { code: 'USER_CANCEL', message: this.stopRequest.message ?? 'cancelled' }, { force: true })
      } catch (error) {
        this.logger?.warn?.(`long-crusade: failed to commit cancel override: ${error?.message ?? error}`)
        return {
          ...this.#buildResult(kind, reason),
          committed: true,
          cancelCommitted: false,
          cancelError: error?.message ?? String(error),
          error: { code: 'CANCEL_COMMIT_FAILED', message: error?.message ?? String(error) },
        }
      }
    }
    return this.#buildResult(kind, reason)
  }

  async #stopTerminal(error) {
    const stop = this.stopRequest ?? normalizeReason(this.control?.signal ?? new AbortController().signal)
    let result
    if (stop.kind === 'paused') result = await this.#terminal('paused', { code: 'USER_PAUSE', message: stop.message ?? 'paused' })
    else if (stop.kind === 'deadline') result = await this.#terminal('limits', { code: 'DEADLINE', message: stop.message ?? 'deadline reached' })
    else if (stop.kind === 'blocked') result = await this.#terminal('blocked', stop)
    else {
      const reason = { code: 'USER_CANCEL', message: stop.message ?? 'cancelled' }
      if (typeof error?.message === 'string' && error.message !== '') reason.detail = error.message
      result = await this.#terminal('cancelled', reason)
    }
    // A cancel that arrived while the pause/limits append was in flight wins.
    // The inner terminal override may already have committed it.
    if (stop.kind !== 'cancelled' && result?.status !== 'cancelled'
      && result?.cancelError === undefined
      && this.stopRequest?.kind === 'cancelled') {
      try {
        return await this.#terminal('cancelled', { code: 'USER_CANCEL', message: this.stopRequest.message ?? 'cancelled' }, { force: true })
      } catch (error) {
        return {
          ...this.#buildResult(stop.kind === 'paused' ? 'paused' : stop.kind === 'deadline' ? 'limits' : 'blocked', stop),
          committed: true,
          cancelCommitted: false,
          cancelError: error?.message ?? String(error),
          error: { code: 'CANCEL_COMMIT_FAILED', message: error?.message ?? String(error) },
        }
      }
    }
    return result
  }

  async #safeTerminal(kind, reason, original = undefined) {
    try {
      return await this.#terminal(kind, reason)
    } catch (terminalError) {
      return this.#uncommittedError(original, terminalError)
    }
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
      scopeViolations: this.state.scopeViolations,
      coverageGaps: this.state.coverageGaps,
      stickyGaps: this.state.stickyGaps,
      limits: this.state.limits,
      watermark: this.state.watermark,
      route: last?.verify?.route ?? last?.execute?.result?.route ?? this.state.route,
      reason,
      startedAt: this.state.createdAt,
      finishedAt: this.clock(),
      archive: { dir: this.archive.path, records: this.archive.records.length },
    }
  }
}

export { formatDecimal, parseDecimal }

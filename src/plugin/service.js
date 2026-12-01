/**
 * Host-side task service: one managed task per root Session, durable task
 * archives under a plugin-owned data root, and resumable run promises.
 */
import { mkdir, readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { ManagedEngine } from '../core/engine.js'
import { TaskArchive, listTaskIds } from '../core/archive.js'
import { foldRecords } from '../core/state.js'
import { projectD0 } from '../core/context.js'
import { StreamTee } from '../core/streams.js'
import { DshWorker } from './worker.js'

const TERMINAL = new Set(['complete', 'blocked', 'cancelled', 'error', 'limits'])
const KEEP_LAST = new Set(['paused', 'blocked', 'error', 'limits'])

function resultSummary(result) {
  return {
    taskId: result.taskId,
    status: result.status,
    phase: result.phase,
    contractRevision: result.contractRevision,
    unitSequence: result.unitSequence,
    artifacts: result.artifacts?.map(artifact => ({
      id: artifact.id,
      version: artifact.version,
      path: artifact.path,
      hash: artifact.hash,
      bytes: artifact.bytes,
    })) ?? [],
    gaps: result.gaps ?? [],
    evidenceCount: result.evidence?.length ?? 0,
    watermark: result.watermark,
    archive: result.archive,
    reason: result.reason,
  }
}

export class CrusadeService {
  constructor({ ctx, dataRoot, provider = 'spawn', logger = undefined }) {
    this.ctx = ctx
    this.dataRoot = dataRoot
    this.provider = provider
    this.logger = logger ?? ctx.logger
    /** Session id -> promise that settles when start/resume leaves the pre-active phase. */
    this.starting = new Map()
    /** Bounded retries for a D0 scan that could not read a task archive. */
    this.restoreAttempts = new Map()
    /** sessionId -> { engine, worker, promise, taskId, status, signal } */
    this.active = new Map()
    /** sessionId -> { taskId, status, d0, result } for paused/blocked/error/limits */
    this.last = new Map()
    /** taskId -> last result summary */
    this.lastByTask = new Map()
    /** agentId -> terminal status awaiting a pre-step reject (headless only) */
    this.terminalBlocks = new Map()
    /** Session ids whose archive has already been scanned for D0 restore. */
    this.restored = new Set()
    /** child session id -> live StreamTee */
    this.streamTees = new Map()
    /** parent Session id -> the next worker round awaiting a published child */
    this.pendingStreams = new Map()
    this.stopping = false
    this.initialized = false
  }

  async init() {
    if (this.initialized) return
    await mkdir(this.dataRoot, { recursive: true, mode: 0o700 })
    this.initialized = true
  }

  #assertNotStopping() {
    if (this.stopping) throw new Error('long-crusade plugin is stopping')
  }

  #withTimeout(promise, ms, label) {
    let timer
    const timeout = new Promise(resolve => {
      timer = setTimeout(() => {
        this.logger?.warn?.(`long-crusade: ${label} wait timed out after ${ms}ms`)
        resolve('timeout')
      }, ms)
      timer.unref?.()
    })
    return Promise.race([promise, timeout]).finally(() => {
      if (timer !== undefined) clearTimeout(timer)
    })
  }

  /** True in a one-shot headless run; used to convert a non-complete result into a blocked turn. */
  isHeadless() {
    // The headless template provides this startup service; other transports do
    // not. Do not turn a non-complete Web result into a blocked turn.
    return this.ctx.get('headlessStartup') !== undefined
  }

  markTerminalBlock(agent, status) {
    if (!this.isHeadless()) return
    const reason = status === 'limits' ? 'limits' : status
    this.terminalBlocks.set(agent.id, reason)
  }

  takeTerminalBlock(agent) {
    const reason = this.terminalBlocks.get(agent.id)
    if (reason === undefined) return undefined
    this.terminalBlocks.delete(agent.id)
    return reason
  }

  /**
   * Re-project the D0 contract for an adopted Session after a process restart.
   * Called once per Session from the pre-step hook before context assembly.
   */
  async restoreD0(agent) {
    const sessionId = agent.session.id
    if (this.restored.has(sessionId)) return
    // Worker subagents never own a managed task; do not scan the archive for
    // every child Session on its first step.
    try {
      const header = agent.session.header
      if (header?.origin === 'subagent' || (header?.delegationDepth ?? 0) > 0) {
        this.restored.add(sessionId)
        return
      }
    } catch { /* fall through and scan */ }
    if (this.active.has(sessionId) || this.last.has(sessionId)) {
      this.restored.add(sessionId)
      return
    }
    try {
      const ids = await listTaskIds(this.dataRoot)
      let best
      let readable = 0
      let failures = 0
      for (const id of ids) {
        try {
          const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id, mode: 'read' })
          try {
            const state = foldRecords(id, archive.records)
            if (state.rootSessionId !== sessionId) continue
            readable += 1
            if (!['execute', 'paused', 'blocked', 'error', 'limits'].includes(state.phase)) continue
            if (best === undefined || (state.updatedAt ?? 0) > best.at) {
              best = { id, at: state.updatedAt ?? 0, state }
            }
          } finally {
            await archive.close()
          }
        } catch (error) {
          failures += 1
          this.logger?.warn?.(`long-crusade: D0 restore skipped ${id}: ${error?.message ?? error}`)
        }
      }
      if (best !== undefined) {
        this.last.set(sessionId, {
          taskId: best.id,
          status: best.state.phase,
          d0: projectD0(best.state),
          result: null,
        })
      }
      // Mark a completed scan even for a foreign/no-task session so every
      // pre-step does not re-read the whole data root. Retry only when at least
      // one archive was unreadable and no owned task was read.
      if (ids.length === 0 || readable > 0 || failures === 0) {
        this.restored.add(sessionId)
        this.restoreAttempts.delete(sessionId)
      } else {
        // Do not reread the whole data root on every pre-step after a
        // persistent unreadable archive; retry a bounded number of times.
        const attempts = (this.restoreAttempts.get(sessionId) ?? 0) + 1
        this.restoreAttempts.set(sessionId, attempts)
        if (attempts >= 3) {
          this.restored.add(sessionId)
          this.restoreAttempts.delete(sessionId)
        }
      }
    } catch (error) {
      this.logger?.warn?.(`long-crusade: D0 restore failed: ${error?.message ?? error}`)
      const attempts = (this.restoreAttempts.get(sessionId) ?? 0) + 1
      this.restoreAttempts.set(sessionId, attempts)
      if (attempts >= 3) {
        this.restored.add(sessionId)
        this.restoreAttempts.delete(sessionId)
      }
    }
  }

  /** Register the round before startActivation, so subagent/start can attach first. */
  expectStream({ parentSessionId, unit, round, archive, expectedChildId }) {
    if (parentSessionId === undefined || archive === undefined) return
    this.pendingStreams.set(parentSessionId, { unit, round, archive, expectedChildId })
  }

  cancelExpectStream(parentSessionId) {
    this.pendingStreams.delete(parentSessionId)
  }

  /** `subagent/start` is emitted when the child is published, before its first model frame. */
  onSubagentStart(info) {
    if (info === undefined) return
    const pending = this.pendingStreams.get(info.parentSessionId)
    if (pending === undefined) return
    // Never attach another child's frames to a managed unit. The worker asks
    // for an explicit child id before startActivation, so an unrelated child
    // of the same parent cannot steal the tee.
    if (pending.expectedChildId !== undefined && info.id !== pending.expectedChildId) return
    this.pendingStreams.delete(info.parentSessionId)
    this.#createStream({ sessionId: info.id, ...pending })
  }

  takeStream(sessionId) {
    return this.streamTees.get(sessionId)
  }

  #createStream({ sessionId, unit, round, archive }) {
    if (sessionId === undefined || archive === undefined) return undefined
    const existing = this.streamTees.get(sessionId)
    if (existing !== undefined) return existing
    const tee = new StreamTee({
      archive,
      taskId: archive.taskId,
      sessionId,
      unit,
      round,
      logger: this.logger,
    })
    this.streamTees.set(sessionId, tee)
    return tee
  }

  /** Fallback when no subagent/start observer ran. */
  openStream({ sessionId, unit, round, archive }) {
    return this.#createStream({ sessionId, unit, round, archive })
  }

  /** Agent-scoped assistant-stream frames are routed by child Session id. */
  onAssistantStream(agent, frame) {
    if (agent === undefined || frame === undefined) return
    const tee = this.streamTees.get(agent.id)
    if (tee !== undefined) tee.push(frame)
  }

  closeStream(sessionId) {
    this.streamTees.delete(sessionId)
  }

  d0For(agent) {
    const entry = this.active.get(agent.session.id)
    if (entry !== undefined && entry.engine !== undefined) {
      try { return entry.engine.d0() } catch { return '' }
    }
    return this.last.get(agent.session.id)?.d0 ?? ''
  }

  workspaceRoot(agent) {
    try {
      return this.ctx.get?.('workingDirectory')?.get?.(agent.session) ?? process.cwd()
    } catch {
      return process.cwd()
    }
  }

  async #capabilities(agent, workspaceRoot, signal) {
    const skills = this.ctx.get?.('skills')
    if (skills === undefined || typeof skills.snapshot !== 'function') {
      return { skills: [], skillsComplete: false, note: 'skills service unavailable' }
    }
    try {
      const snapshot = await skills.snapshot({ cwd: workspaceRoot, ...(signal === undefined ? {} : { signal }) })
      return {
        skills: snapshot.skills.map(skill => ({ name: skill.name, description: skill.description, source: skill.source })),
        skillsComplete: snapshot.complete === true,
        note: snapshot.complete === true ? 'complete catalog' : 'provider discovery incomplete or disconnected',
      }
    } catch (error) {
      return { skills: [], skillsComplete: false, note: `skills snapshot failed: ${error?.message ?? error}` }
    }
  }

  async #archiveParentSession(engine, agent, phase, source) {
    const query = this.ctx.get?.('sessionQuery')
    if (query === undefined || typeof query.readSession !== 'function') return
    let flushParticipated = false
    try {
      const sessions = this.ctx.get?.('sessions')
      if (typeof sessions?.flush === 'function') flushParticipated = await sessions.flush(agent.session)
    } catch (error) {
      // A flush failure is a durability fact, not a reason to skip the copy.
      try {
        await engine.archive.append([{
          kind: 'decision',
          payload: {
            kind: 'session-flush-failed',
            text: `Parent session flush failed before archival: ${error?.message ?? error}`,
            at: Date.now(),
          },
        }])
      } catch { /* archive may be unwritable */ }
    }
    try {
      const snapshot = await query.readSession(agent.session.id)
      const payload = {
        phase,
        at: Date.now(),
        sessionId: agent.session.id,
        coverageStart: source?.startSeq ?? null,
        coverageEnd: agent.session.seq,
        events: snapshot.events.length,
        inheritedEventCount: snapshot.inheritedEventCount,
        flushParticipated,
      }
      await engine.archive.append([{
        kind: 'archive/parent-session',
        payload,
        blob: {
          data: JSON.stringify({ kind: 'long-crusade-parent-session', ...payload, snapshot }),
          mediaType: 'application/json',
        },
      }])
    } catch (error) {
      // The parent log is owned by DSH; a read failure is recorded as a
      // diagnostic decision, not silently ignored.
      try {
        await engine.archive.append([{
          kind: 'decision',
          payload: {
            kind: 'parent-session-archive-failed',
            text: `Could not archive the parent session: ${error?.message ?? error}`,
            at: Date.now(),
          },
        }])
      } catch { /* archive may already be unwritable */ }
    }
  }

  async #loadTask(taskId, mode = 'write') {
    const worker = {
      attach: () => undefined,
      runUnit: async () => { throw new Error('inspection worker cannot run units') },
    }
    const engine = await ManagedEngine.load({ dataRoot: this.dataRoot, taskId, worker, logger: this.logger, mode })
    return engine
  }


  async start({ agent, objective, constraints = [], artifactScopes = [], limits = {}, authorizationRef, source, signal }) {
    this.#assertNotStopping()
    await this.init()
    const sessionId = agent.session.id
    const existing = this.active.get(sessionId)
    if (existing !== undefined || this.starting.has(sessionId)) {
      throw new Error(`a managed task is already active in this session: ${existing?.taskId ?? 'starting'}`)
    }
    let finishStarting
    const startingDone = new Promise(resolve => { finishStarting = resolve })
    this.starting.set(sessionId, startingDone)
    try {
    const workspaceRoot = this.workspaceRoot(agent)
    const route = DshWorker.routeOf(agent)
    const worker = new DshWorker({
      ctx: this.ctx,
      agent,
      route,
      workspaceRoot,
      provider: this.provider,
      logger: this.logger,
      streamService: this,
    })
    const capabilities = await this.#capabilities(agent, workspaceRoot, signal)
    this.#assertNotStopping()
    const engine = await ManagedEngine.create({
      dataRoot: this.dataRoot,
      contract: { objective, constraints, artifactScopes },
      limits: { maxWorkUnits: limits.maxWorkUnits ?? null, deadline: limits.deadline ?? null },
      rootSessionId: sessionId,
      authorizationRef: authorizationRef ?? null,
      source: { kind: source?.kind ?? 'tool', ...source },
      worker,
      capabilities,
      workspaceRoot,
      logger: this.logger,
    })
    try {
      await engine.archive.append([{
        kind: 'capability/snapshot',
        payload: {
          at: Date.now(),
          skills: capabilities.skills,
          skillsComplete: capabilities.skillsComplete,
          note: capabilities.note,
          route,
          provider: this.provider,
        },
      }])
    } catch (error) {
      this.logger?.warn?.(`long-crusade: capability snapshot not archived: ${error?.message ?? error}`)
    }
    try { this.#assertNotStopping() } catch (error) {
      try { await engine.cancel('start aborted by shutdown') } catch { /* best effort */ }
      await engine.archive.close()
      throw error
    }
    await this.#archiveParentSession(engine, agent, 'start', source)
    try { this.#assertNotStopping() } catch (error) {
      try { await engine.cancel('start aborted by shutdown') } catch { /* best effort */ }
      await engine.archive.close()
      throw error
    }
    const entry = {
      engine,
      worker,
      streamService: this,
      taskId: engine.taskId,
      status: 'execute',
      signal,
      promise: undefined,
    }
    // Publish the active entry BEFORE any await in the driver, so a concurrent
    // control call cannot race an unowned run.
    // A newly started task becomes the session's current D0/control target;
    // do not leave a paused predecessor as the no-id target.
    this.last.delete(sessionId)
    this.active.set(sessionId, entry)
    entry.promise = this.#drive(entry, agent)
    return { taskId: engine.taskId, promise: entry.promise }
    } finally {
      finishStarting()
      this.starting.delete(sessionId)
    }
  }

  async #drive(entry, agent) {
    const { engine, worker } = entry
    let result
    try {
      result = await engine.run({ signal: entry.signal })
      await this.#archiveParentSession(engine, agent, result.status, { startSeq: undefined })
      // A pause/cancel/correct can commit during the parent-session snapshot;
      // cache and return the phase that is actually committed now. A failed
      // terminal commit is never rewritten to the in-memory execute phase.
      const persisted = result.committed !== false
      const currentPhase = persisted ? engine.state.phase : result.status
      if (persisted && currentPhase !== result.status) result = engine.snapshotResult(currentPhase, engine.state.phaseReason)
      entry.status = currentPhase
      const summary = resultSummary(result)
      this.lastByTask.set(summary.taskId, { ...summary, at: Date.now() })
      const previousLast = this.last.get(agent.session.id)
      if (!persisted) {
        if (previousLast === undefined || previousLast.taskId === summary.taskId) this.last.delete(agent.session.id)
      } else if (previousLast === undefined || previousLast.taskId === summary.taskId) {
        if (KEEP_LAST.has(currentPhase) || currentPhase === 'execute') {
          this.last.set(agent.session.id, {
            taskId: summary.taskId,
            status: currentPhase,
            d0: projectD0(engine.state),
            result: summary,
          })
        } else if (TERMINAL.has(currentPhase)) {
          this.last.delete(agent.session.id)
        }
      }
      return result
    } finally {
      try {
        try { await worker.dispose() } catch { /* already gone */ }
        try { await engine.archive.close() } catch { /* already closed */ }
      } finally {
        // Keep the entry visible to shutdown until the archive lease is gone.
        if (this.active.get(agent.session.id) === entry) this.active.delete(agent.session.id)
      }
    }
  }

  #entryFor(agent, taskId) {
    const active = this.active.get(agent.session.id)
    if (active !== undefined && (taskId === undefined || active.taskId === taskId)) return active
    return undefined
  }

  async #ensureOwned(agent, taskId, mode = 'write') {
    if (typeof taskId !== 'string' || taskId === '') throw new Error('task id is required')
    const engine = await this.#loadTask(taskId, mode)
    try {
      if (engine.state.rootSessionId !== agent.session.id) {
        throw new Error(`task ${taskId} belongs to session ${engine.state.rootSessionId}, not ${agent.session.id}`)
      }
      return engine
    } catch (error) {
      // Ownership rejection must release the writer lease acquired by load().
      await engine.archive.close()
      throw error
    }
  }

  async #resolveTaskId(agent, taskId) {
    if (typeof taskId === 'string' && taskId !== '') return taskId
    const active = this.active.get(agent.session.id)?.taskId
    if (active !== undefined) return active
    const last = this.last.get(agent.session.id)?.taskId
    if (last !== undefined) return last
    return this.#latestForSession(agent.session.id)
  }

  async resume({ agent, taskId, signal }) {
    this.#assertNotStopping()
    await this.init()
    const active = this.active.get(agent.session.id)
    if (active !== undefined || this.starting.has(agent.session.id)) {
      throw new Error(`a managed task is already active in this session: ${active?.taskId ?? 'starting'}`)
    }
    let finishStarting
    const startingDone = new Promise(resolve => { finishStarting = resolve })
    this.starting.set(agent.session.id, startingDone)
    try {
    const workspaceRoot = this.workspaceRoot(agent)
    const worker = new DshWorker({
      ctx: this.ctx,
      agent,
      route: DshWorker.routeOf(agent),
      workspaceRoot,
      provider: this.provider,
      logger: this.logger,
      streamService: this,
    })
    // Load with the REAL worker, not the inspection stub: the engine stores the
    // worker it will call for every unit.
    const engine = await ManagedEngine.load({
      dataRoot: this.dataRoot,
      taskId,
      worker,
      workspaceRoot,
      logger: this.logger,
    })
    try { this.#assertNotStopping() } catch (error) { await engine.archive.close(); throw error }
    if (engine.state.rootSessionId !== agent.session.id) {
      await engine.archive.close()
      throw new Error(`task ${taskId} belongs to session ${engine.state.rootSessionId}, not ${agent.session.id}`)
    }
    if (engine.state.phase === 'complete') {
      await engine.archive.close()
      throw new Error(`task ${taskId} is complete; start a new task`)
    }
    if (engine.state.phase === 'cancelled') {
      await engine.archive.close()
      throw new Error(`task ${taskId} is cancelled`)
    }
    if (['blocked', 'error', 'limits'].includes(engine.state.phase)) {
      try {
        await engine.reopen('user resume')
      } catch (error) {
        await engine.archive.close()
        throw error
      }
    }
    try { this.#assertNotStopping() } catch (error) { await engine.archive.close(); throw error }
    worker.attach({ engine, archive: engine.archive })
    const entry = { engine, worker, taskId: engine.taskId, status: 'execute', signal, promise: undefined }
    // Resuming a task makes it the session's current projection.
    this.last.delete(agent.session.id)
    this.active.set(agent.session.id, entry)
    entry.promise = this.#drive(entry, agent)
    return { taskId: entry.taskId, promise: entry.promise }
    } finally {
      finishStarting()
      this.starting.delete(agent.session.id)
    }
  }

  async pause({ agent, taskId, reason = 'user pause' }) {
    this.#assertNotStopping()
    if (this.starting.has(agent.session.id)) throw new Error('managed task is starting; retry after it becomes active')
    taskId = await this.#resolveTaskId(agent, taskId)
    if (taskId === undefined) throw new Error('no task id supplied and no recent task in this session')
    const entry = this.#entryFor(agent, taskId)
    if (entry === undefined) {
      const engine = await this.#ensureOwned(agent, taskId)
      try {
        const result = await engine.pause(reason)
        if (!this.active.has(agent.session.id) && (KEEP_LAST.has(engine.state.phase) || engine.state.phase === 'execute')) {
          this.last.set(agent.session.id, {
            taskId: engine.taskId,
            status: engine.state.phase,
            d0: projectD0(engine.state),
            result: this.last.get(agent.session.id)?.result ?? null,
          })
        } else if (this.last.get(agent.session.id)?.taskId === engine.taskId) {
          this.last.delete(agent.session.id)
        }
        return result
      } finally {
        await engine.archive.close()
      }
    }
    const wasRunning = entry.engine.running
    const result = await entry.engine.pause(reason)
    // If the drive already settled, its promise resolves with the pre-pause
    // result; return the committed pause/cancel result instead.
    const settled = wasRunning ? await entry.promise : result
    if (settled.committed === false) return settled
    if (entry.engine.state.phase !== settled.status) {
      const snapshot = entry.engine.snapshotResult(entry.engine.state.phase, entry.engine.state.phaseReason)
      if (settled.cancelError !== undefined) snapshot.cancelError = settled.cancelError
      return snapshot
    }
    return settled
  }

  async cancel({ agent, taskId, reason = 'user cancel' }) {
    this.#assertNotStopping()
    if (this.starting.has(agent.session.id)) throw new Error('managed task is starting; retry after it becomes active')
    taskId = await this.#resolveTaskId(agent, taskId)
    if (taskId === undefined) throw new Error('no task id supplied and no recent task in this session')
    const entry = this.#entryFor(agent, taskId)
    if (entry === undefined) {
      const engine = await this.#ensureOwned(agent, taskId)
      try {
        const result = await engine.cancel(reason)
        if (this.last.get(agent.session.id)?.taskId === engine.taskId) this.last.delete(agent.session.id)
        return result
      } finally {
        await engine.archive.close()
      }
    }
    const wasRunning = entry.engine.running
    const result = await entry.engine.cancel(reason)
    const settled = wasRunning ? await entry.promise : result
    if (settled.committed === false) return settled
    if (entry.engine.state.phase !== settled.status) {
      const snapshot = entry.engine.snapshotResult(entry.engine.state.phase, entry.engine.state.phaseReason)
      if (settled.cancelError !== undefined) snapshot.cancelError = settled.cancelError
      return snapshot
    }
    return settled
  }

  async correct({ agent, taskId, changes, reason, reopen = true }) {
    this.#assertNotStopping()
    if (this.starting.has(agent.session.id)) throw new Error('managed task is starting; retry after it becomes active')
    taskId = await this.#resolveTaskId(agent, taskId)
    if (taskId === undefined) throw new Error('no task id supplied and no recent task in this session')
    const entry = this.#entryFor(agent, taskId)
    if (entry !== undefined && entry.engine.running === false) {
      throw new Error('task run is settling; retry the correction after it becomes idle')
    }
    const engine = entry?.engine ?? await this.#ensureOwned(agent, taskId)
    let correctionCommitted = false
    try {
      await engine.correct({ changes, reason })
      correctionCommitted = true
      if (reopen && ['blocked', 'error', 'limits'].includes(engine.state.phase)) {
        await engine.reopen('user correction')
        try { await engine.rebuildIndex() } catch { /* derived index is best-effort */ }
      }
      return engine.status()
    } finally {
      // Refresh the D0 cache even if reopen/rebuild throws after the correction
      // was committed. D0 is served from this cache (or the active engine).
      if (correctionCommitted && !this.active.has(agent.session.id)) {
        this.last.set(agent.session.id, {
          taskId: engine.taskId,
          status: engine.state.phase,
          d0: projectD0(engine.state),
          result: this.last.get(agent.session.id)?.result ?? null,
        })
      }
      if (entry === undefined) await engine.archive.close()
    }
  }

  async status({ agent, taskId, view = 'status' }) {
    if (taskId === undefined && this.starting.has(agent.session.id)) {
      return { taskId: null, phase: 'starting', message: 'managed task is starting' }
    }
    const entry = this.#entryFor(agent, taskId)
    if (entry !== undefined) {
      if (view === 'd0') return { taskId: entry.taskId, text: entry.engine.d0() }
      if (view === 'coverage') return entry.engine.coverage()
      return entry.engine.status()
    }
    const resolved = taskId ?? this.last.get(agent.session.id)?.taskId ?? await this.#latestForSession(agent.session.id)
    if (resolved === undefined) return { taskId: null, phase: 'none', message: 'no managed task in this session' }
    const engine = await this.#ensureOwned(agent, resolved, 'read')
    try {
      if (view === 'd0') return { taskId: resolved, text: engine.d0() }
      if (view === 'coverage') return engine.coverage()
      return engine.status()
    } finally {
      await engine.archive.close()
    }
  }

  async #latestForSession(sessionId) {
    const ids = await listTaskIds(this.dataRoot)
    let best
    for (const id of ids) {
      try {
        const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id, mode: 'read' })
        try {
          const state = foldRecords(id, archive.records)
          if (state.rootSessionId !== sessionId) continue
          const at = state.updatedAt ?? 0
          if (best === undefined || at > best.at) best = { id, at }
        } finally {
          await archive.close()
        }
      } catch { /* skip unreadable task */ }
    }
    return best?.id
  }

  async list({ agent, limit = 20 } = {}) {
    const ids = await listTaskIds(this.dataRoot)
    const rows = []
    for (const id of ids) {
      try {
        const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id, mode: 'read' })
        try {
          const state = foldRecords(id, archive.records)
          if (agent !== undefined && state.rootSessionId !== agent.session.id) continue
          rows.push({
            taskId: id,
            phase: state.phase,
            revision: state.contract.revision,
            units: state.units.length,
            objective: state.contract.objective.slice(0, 160),
            updatedAt: state.updatedAt,
          })
        } finally {
          await archive.close()
        }
      } catch { /* skip unreadable task */ }
    }
    rows.sort((left, right) => (right.updatedAt ?? 0) - (left.updatedAt ?? 0))
    return rows.slice(0, limit)
  }

  async verify({ agent, taskId }) {
    if (taskId === undefined && this.starting.has(agent.session.id)) throw new Error('managed task is starting; retry after it becomes active')
    const resolved = await this.#resolveTaskId(agent, taskId)
    if (resolved === undefined) throw new Error('no task id supplied and no recent task in this session')
    const active = this.#entryFor(agent, resolved)
    if (active !== undefined) {
      const report = await active.engine.archive.verify({ blobs: true })
      try {
        await active.engine.rebuildIndex()
      } catch (error) {
        return { ...report, indexRebuildSkipped: true, indexError: error.message }
      }
      return report
    }
    let engine
    try {
      engine = await this.#ensureOwned(agent, resolved, 'write')
    } catch (error) {
      if (error?.code !== 'ARCHIVE_LOCKED') throw error
      const reader = await this.#ensureOwned(agent, resolved, 'read')
      try {
        const report = await reader.archive.verify({ blobs: true })
        return { ...report, indexRebuildSkipped: true, lockError: error.message }
      } finally {
        await reader.archive.close()
      }
    }
    try {
      const report = await engine.archive.verify({ blobs: true })
      try {
        await engine.rebuildIndex()
      } catch (error) {
        return { ...report, indexRebuildSkipped: true, indexError: error.message }
      }
      return report
    } finally {
      await engine.archive.close()
    }
  }

  async read({ agent, taskId, recordId, blobHash, maxBytes = 65536, offset = 0, limit = 50, index = false }) {
    if (taskId === undefined && this.starting.has(agent.session.id)) throw new Error('managed task is starting; retry after it becomes active')
    const resolved = await this.#resolveTaskId(agent, taskId)
    if (resolved === undefined) throw new Error('no task id supplied and no recent task in this session')
    const active = this.#entryFor(agent, resolved)
    const owned = active === undefined ? await this.#ensureOwned(agent, resolved, 'read') : undefined
    const archive = active === undefined ? owned.archive : active.engine.archive
    try {
      if (index === true) return { taskId: resolved, index: await archive.readIndex() ?? null }
      if (typeof blobHash === 'string') {
        const range = await archive.readBlobRange(blobHash, { offset, length: maxBytes })
        const isText = isProbablyText(range.data)
        return {
          taskId: resolved,
          blobHash,
          bytes: range.bytes,
          offset: range.offset,
          length: range.length,
          truncated: !range.eof,
          encoding: isText ? 'utf8' : 'base64',
          text: isText ? range.data.toString('utf8') : range.data.toString('base64'),
        }
      }
      if (typeof recordId === 'string') {
        const record = await archive.readRecord(recordId)
        if (record === null) throw new Error(`record ${recordId} not found in task ${resolved}`)
        let blob
        if (record.blob !== undefined) {
          const range = await archive.readBlobRange(record.blob.hash, { offset: 0, length: maxBytes })
          blob = {
            hash: record.blob.hash,
            bytes: range.bytes,
            mediaType: record.blob.mediaType,
            text: range.data.toString('utf8'),
            truncated: !range.eof,
          }
        }
        return { taskId: resolved, record: { ...record, payload: record.payload }, blob }
      }
      const total = archive.records.length
      const take = Math.max(1, Math.min(200, Number.isSafeInteger(limit) ? limit : 50))
      const skip = Math.max(0, Number.isSafeInteger(offset) ? offset : 0)
      const end = Math.max(0, total - skip)
      const start = Math.max(0, end - take)
      const records = archive.records.slice(start, end).map(record => ({
        id: record.id,
        seq: record.seq,
        kind: record.kind,
        time: record.time,
        blob: record.blob ?? null,
      }))
      return { taskId: resolved, count: total, offset: skip, limit: take, records }
    } finally {
      if (owned !== undefined) await owned.archive.close()
    }
  }

  /** A disposed root Session must not leave a detached managed run behind. */
  onAgentDisposed(agent) {
    const entry = this.active.get(agent.session.id)
    if (entry === undefined) return
    void entry.engine.pause('root agent disposed').catch(error => {
      this.logger?.warn?.(`long-crusade: pause on agent dispose failed: ${error?.message ?? error}`)
    })
  }

  async shutdown() {
    this.stopping = true
    this.restored.clear()
    // Let in-flight start/resume operations observe stopping and release any
    // archive they acquired before the active map is used as the barrier. The
    // promise settles in the operation's finally; the timeout is only a guard
    // against an operation wedged in a filesystem call.
    await this.#withTimeout(Promise.allSettled([...this.starting.values()]), 30_000, 'starting')
    const waits = []
    for (const entry of this.active.values()) {
      const settle = (async () => {
        try {
          await entry.engine.pause('plugin unload')
          await entry.promise
        } catch (error) {
          this.logger?.warn?.(`long-crusade: shutdown pause failed: ${error?.message ?? error}`)
        } finally {
          try { await entry.worker.dispose() } catch { /* gone */ }
          try { await entry.engine.archive.close() } catch { /* gone */ }
        }
      })()
      waits.push(this.#withTimeout(settle, 30_000, 'active run'))
    }
    await Promise.allSettled(waits)
    this.pendingStreams.clear()
    for (const [sessionId, tee] of this.streamTees) {
      try { await tee.finish() } catch { /* archive may be closing */ }
      this.streamTees.delete(sessionId)
    }
    this.restoreAttempts.clear()
    for (const entry of this.active.values()) {
      try { await entry.worker.dispose() } catch { /* gone */ }
      try { await entry.engine.archive.close() } catch { /* gone */ }
    }
    this.active.clear()
  }
}

function isProbablyText(buffer) {
  if (buffer.length === 0) return true
  let control = 0
  for (const byte of buffer) {
    if (byte === 0) return false
    if (byte < 9 || (byte > 13 && byte < 32)) control += 1
  }
  return control / buffer.length < 0.02
}

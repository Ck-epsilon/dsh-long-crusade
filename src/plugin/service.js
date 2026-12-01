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
    this.restored.add(sessionId)
    if (this.active.has(sessionId) || this.last.has(sessionId)) return
    try {
      const ids = await listTaskIds(this.dataRoot)
      let best
      for (const id of ids) {
        const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id })
        try {
          const state = foldRecords(id, archive.records)
          if (state.rootSessionId !== sessionId) continue
          if (!['execute', 'paused', 'blocked', 'error', 'limits'].includes(state.phase)) continue
          if (best === undefined || (state.updatedAt ?? 0) > best.at) {
            best = { id, at: state.updatedAt ?? 0, state }
          }
        } finally {
          await archive.close()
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
    } catch (error) {
      this.logger?.warn?.(`long-crusade: D0 restore failed: ${error?.message ?? error}`)
    }
  }

  /** Register the round before startActivation, so subagent/start can attach first. */
  expectStream({ parentSessionId, unit, round, archive }) {
    if (parentSessionId === undefined || archive === undefined) return
    this.pendingStreams.set(parentSessionId, { unit, round, archive })
  }

  cancelExpectStream(parentSessionId) {
    this.pendingStreams.delete(parentSessionId)
  }

  /** `subagent/start` is emitted when the child is published, before its first model frame. */
  onSubagentStart(info) {
    if (info === undefined) return
    const pending = this.pendingStreams.get(info.parentSessionId)
    if (pending === undefined) return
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

  async #loadTask(taskId) {
    const worker = {
      attach: () => undefined,
      runUnit: async () => { throw new Error('inspection worker cannot run units') },
    }
    const engine = await ManagedEngine.load({ dataRoot: this.dataRoot, taskId, worker, logger: this.logger })
    return engine
  }


  async start({ agent, objective, constraints = [], artifactScopes = [], limits = {}, authorizationRef, source, signal }) {
    if (this.stopping) throw new Error('long-crusade plugin is stopping')
    await this.init()
    const sessionId = agent.session.id
    const existing = this.active.get(sessionId)
    if (existing !== undefined) {
      throw new Error(`a managed task is already active in this session: ${existing.taskId}`)
    }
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
    const engine = await ManagedEngine.create({
      dataRoot: this.dataRoot,
      contract: { objective, constraints, artifactScopes },
      limits: { maxWorkUnits: limits.maxWorkUnits ?? null, deadline: limits.deadline ?? null },
      rootSessionId: sessionId,
      authorizationRef: authorizationRef ?? null,
      source: { kind: source?.kind ?? 'tool', ...source },
      worker,
      capabilities,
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
    await this.#archiveParentSession(engine, agent, 'start', source)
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
    this.active.set(sessionId, entry)
    entry.promise = this.#drive(entry, agent)
    return { taskId: engine.taskId, promise: entry.promise }
  }

  async #drive(entry, agent) {
    const { engine, worker } = entry
    let result
    try {
      result = await engine.run({ signal: entry.signal })
      entry.status = result.status
      await this.#archiveParentSession(engine, agent, result.status, { startSeq: undefined })
      const summary = resultSummary(result)
      this.lastByTask.set(summary.taskId, { ...summary, at: Date.now() })
      if (KEEP_LAST.has(result.status)) {
        this.last.set(agent.session.id, {
          taskId: summary.taskId,
          status: result.status,
          d0: projectD0(engine.state),
          result: summary,
        })
      } else if (TERMINAL.has(result.status)) {
        this.last.delete(agent.session.id)
      }
      return result
    } finally {
      this.active.delete(agent.session.id)
      try { await worker.dispose() } catch { /* already gone */ }
      try { await engine.archive.close() } catch { /* already closed */ }
    }
  }

  #entryFor(agent, taskId) {
    const active = this.active.get(agent.session.id)
    if (active !== undefined && (taskId === undefined || active.taskId === taskId)) return active
    return undefined
  }

  async #ensureOwned(agent, taskId) {
    const engine = await this.#loadTask(taskId)
    if (engine.state.rootSessionId !== agent.session.id) {
      throw new Error(`task ${taskId} belongs to session ${engine.state.rootSessionId}, not ${agent.session.id}`)
    }
    return engine
  }

  async resume({ agent, taskId, signal }) {
    await this.init()
    const active = this.active.get(agent.session.id)
    if (active !== undefined) throw new Error(`a managed task is already active in this session: ${active.taskId}`)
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
      logger: this.logger,
    })
    if (engine.state.rootSessionId !== agent.session.id) {
      await engine.archive.close()
      throw new Error(`task ${taskId} belongs to session ${engine.state.rootSessionId}, not ${agent.session.id}`)
    }
    if (engine.state.phase === 'complete') {
      await engine.archive.close()
      throw new Error(`task ${taskId} is complete; start a new task or correct it into a new revision`)
    }
    if (engine.state.phase === 'cancelled') {
      await engine.archive.close()
      throw new Error(`task ${taskId} is cancelled`)
    }
    worker.attach({ engine, archive: engine.archive })
    const entry = { engine, worker, taskId: engine.taskId, status: 'execute', signal, promise: undefined }
    entry.promise = this.#drive(entry, agent)
    this.active.set(agent.session.id, entry)
    return { taskId: entry.taskId, promise: entry.promise }
  }

  async pause({ agent, taskId, reason = 'user pause' }) {
    const entry = this.#entryFor(agent, taskId)
    if (entry === undefined) {
      const engine = await this.#ensureOwned(agent, taskId)
      const result = await engine.pause(reason)
      await engine.archive.close()
      return result
    }
    await entry.engine.pause(reason)
    return entry.promise
  }

  async cancel({ agent, taskId, reason = 'user cancel' }) {
    const entry = this.#entryFor(agent, taskId)
    if (entry === undefined) {
      const engine = await this.#ensureOwned(agent, taskId)
      const result = await engine.cancel(reason)
      await engine.archive.close()
      return result
    }
    await entry.engine.cancel(reason)
    return entry.promise
  }

  async correct({ agent, taskId, changes, reason, reopen = true }) {
    const entry = this.#entryFor(agent, taskId)
    const engine = entry?.engine ?? await this.#ensureOwned(agent, taskId)
    try {
      await engine.correct({ changes, reason })
      if (reopen && ['blocked', 'error', 'limits', 'paused'].includes(engine.state.phase)) {
        await engine.archive.append([{
          kind: 'task/phase',
          payload: { phase: 'execute', at: Date.now(), reason: { code: 'USER_CORRECTION', message: reason ?? 'contract corrected' } },
        }])
        engine.refresh()
      }
      return engine.status()
    } finally {
      if (entry === undefined) await engine.archive.close()
    }
  }

  async status({ agent, taskId, view = 'status' }) {
    const entry = this.#entryFor(agent, taskId)
    if (entry !== undefined) {
      if (view === 'd0') return { taskId: entry.taskId, text: entry.engine.d0() }
      if (view === 'coverage') return entry.engine.coverage()
      return entry.engine.status()
    }
    const resolved = taskId ?? this.last.get(agent.session.id)?.taskId ?? await this.#latestForSession(agent.session.id)
    if (resolved === undefined) return { taskId: null, phase: 'none', message: 'no managed task in this session' }
    const engine = await this.#ensureOwned(agent, resolved)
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
        const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id })
        const state = foldRecords(id, archive.records)
        await archive.close()
        if (state.rootSessionId !== sessionId) continue
        const at = state.updatedAt ?? 0
        if (best === undefined || at > best.at) best = { id, at }
      } catch { /* skip unreadable task */ }
    }
    return best?.id
  }

  async list({ agent, limit = 20 } = {}) {
    const ids = await listTaskIds(this.dataRoot)
    const rows = []
    for (const id of ids) {
      try {
        const archive = await TaskArchive.open({ dir: join(this.dataRoot, 'tasks', id), taskId: id })
        const state = foldRecords(id, archive.records)
        await archive.close()
        if (agent !== undefined && state.rootSessionId !== agent.session.id) continue
        rows.push({
          taskId: id,
          phase: state.phase,
          revision: state.contract.revision,
          units: state.units.length,
          objective: state.contract.objective.slice(0, 160),
          updatedAt: state.updatedAt,
        })
      } catch { /* skip unreadable task */ }
    }
    rows.sort((left, right) => (right.updatedAt ?? 0) - (left.updatedAt ?? 0))
    return rows.slice(0, limit)
  }

  async verify({ agent, taskId }) {
    const resolved = taskId ?? this.last.get(agent.session.id)?.taskId
    if (resolved === undefined) throw new Error('no task id supplied and no recent task in this session')
    const engine = await this.#ensureOwned(agent, resolved)
    try {
      const report = await engine.archive.verify({ blobs: true })
      await engine.archive.writeIndex({
        schemaVersion: 1,
        taskId: resolved,
        ...engine.status(),
        generatedAt: Date.now(),
      })
      return report
    } finally {
      await engine.archive.close()
    }
  }

  async read({ agent, taskId, recordId, blobHash, maxBytes = 65536 }) {
    const resolved = taskId ?? this.last.get(agent.session.id)?.taskId
    if (resolved === undefined) throw new Error('no task id supplied and no recent task in this session')
    const owned = await this.#ensureOwned(agent, resolved)
    try {
      if (typeof blobHash === 'string') {
        const data = await owned.archive.readBlob(blobHash)
        const truncated = data.length > maxBytes
        const slice = truncated ? data.subarray(0, maxBytes) : data
        const isText = isProbablyText(slice)
        return {
          taskId: resolved,
          blobHash,
          bytes: data.length,
          truncated,
          encoding: isText ? 'utf8' : 'base64',
          text: isText ? slice.toString('utf8') : slice.toString('base64'),
        }
      }
      if (typeof recordId === 'string') {
        const record = owned.archive.records.find(item => item.id === recordId)
        if (record === undefined) throw new Error(`record ${recordId} not found in task ${resolved}`)
        let blob
        if (record.blob !== undefined) {
          const data = await owned.archive.readBlob(record.blob.hash)
          blob = {
            hash: record.blob.hash,
            bytes: record.blob.bytes,
            mediaType: record.blob.mediaType,
            text: data.length <= maxBytes ? data.toString('utf8') : undefined,
            truncated: data.length > maxBytes,
          }
        }
        return { taskId: resolved, record: { ...record, payload: record.payload }, blob }
      }
      const records = owned.archive.records.slice(-50).map(record => ({
        id: record.id,
        seq: record.seq,
        kind: record.kind,
        time: record.time,
        blob: record.blob ?? null,
      }))
      return { taskId: resolved, count: owned.archive.records.length, records }
    } finally {
      await owned.archive.close()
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
    this.pendingStreams.clear()
    this.streamTees.clear()
    const waits = []
    for (const entry of this.active.values()) {
      waits.push((async () => {
        try {
          await entry.engine.pause('plugin unload')
          await entry.promise
        } catch (error) {
          this.logger?.warn?.(`long-crusade: shutdown pause failed: ${error?.message ?? error}`)
        } finally {
          try { await entry.worker.dispose() } catch { /* gone */ }
          try { await entry.engine.archive.close() } catch { /* gone */ }
        }
      })())
    }
    await Promise.allSettled(waits)
    for (const entry of this.active.values()) {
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

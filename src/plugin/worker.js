/**
 * DSH adapter: one managed caller-owned subagent per execute/verify round.
 *
 * This file intentionally imports only Node built-ins. A profile-installed
 * bundle is linked without its own node_modules, so bare `@deepseek-ai/*`
 * imports are not a reliable runtime dependency. The Host contracts arrive
 * through `ctx` services instead.
 */
import { randomUUID } from 'node:crypto'
import { resolve as resolvePath } from 'node:path'
import { buildExecutePrompt, buildVerifyPrompt } from './prompts.js'

const PROTOCOL_PREFIX = 'long-crusade/'

function abortError() {
  return Object.assign(new Error('managed worker aborted'), { name: 'AbortError', code: 'ABORT_ERR' })
}

function isAbort(error) {
  return error?.name === 'AbortError' || error?.code === 'ABORT_ERR'
}

function textOfOutput(output) {
  if (!Array.isArray(output)) return ''
  return output
    .filter(block => block?.type === 'text' && typeof block.text === 'string')
    .map(block => block.text)
    .join('\n')
}

function parseEnvelopeText(text) {
  if (typeof text !== 'string' || text.trim() === '') return undefined
  const candidates = []
  for (const match of text.matchAll(/```(?:json)?\s*([\s\S]*?)```/gi)) candidates.push(match[1])
  const first = text.indexOf('{')
  const last = text.lastIndexOf('}')
  if (first !== -1 && last > first) candidates.push(text.slice(first, last + 1))
  for (let index = candidates.length - 1; index >= 0; index--) {
    try {
      const value = JSON.parse(candidates[index])
      if (value !== null && typeof value === 'object' && !Array.isArray(value)) return value
    } catch { /* try the next candidate */ }
  }
  return undefined
}

function sanitizeJson(value, depth = 0) {
  if (depth > 12) return undefined
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return value
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value)
  if (Array.isArray(value)) {
    return value.slice(0, 200).map(item => sanitizeJson(item, depth + 1)).filter(item => item !== undefined)
  }
  if (typeof value === 'object') {
    const out = {}
    for (const [key, child] of Object.entries(value)) {
      const clean = sanitizeJson(child, depth + 1)
      if (clean !== undefined) out[key] = clean
    }
    return out
  }
  return undefined
}

function normalizeArtifactPath(artifact, workspaceRoot) {
  if (artifact === null || typeof artifact !== 'object') return artifact
  if (typeof artifact.path !== 'string' || artifact.path.length === 0) return artifact
  return { ...artifact, path: resolvePath(workspaceRoot, artifact.path) }
}

function normalizeGaps(gaps) {
  if (!Array.isArray(gaps)) return []
  return gaps.slice(0, 100).map((gap, index) => {
    if (typeof gap === 'string') return { id: `gap-${index + 1}`, text: gap, severity: 'blocking' }
    if (gap === null || typeof gap !== 'object' || Array.isArray(gap)) {
      return { id: `gap-${index + 1}`, text: String(gap ?? 'invalid gap'), severity: 'blocking' }
    }
    return {
      id: typeof gap.id === 'string' ? gap.id : `gap-${index + 1}`,
      text: typeof gap.text === 'string' ? gap.text : JSON.stringify(gap),
      severity: typeof gap.severity === 'string' ? gap.severity : 'blocking',
    }
  })
}

function normalizeProtocol(value, round) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return {
      protocolOk: false,
      error: { code: 'WORKER_PROTOCOL', message: 'worker returned no structured protocol object' },
      output: '',
      summary: '',
      artifacts: [],
      facts: [],
      evidence: [],
      verdict: 'fail',
      acceptanceMet: false,
      gaps: [{ id: 'worker-protocol', text: 'worker returned no structured protocol object', severity: 'blocking' }],
      coverageGaps: [],
      checkedArtifacts: [],
      blocked: false,
      blockReason: null,
      attemptedRoutes: [],
      stopReason: 'error',
      sessionId: null,
      route: null,
      usage: null,
    }
  }
  const protocolOk = value.protocol === `${PROTOCOL_PREFIX}1` && value.round === round
  return {
    protocolOk,
    error: protocolOk ? null : { code: 'WORKER_PROTOCOL', message: `worker envelope does not declare ${PROTOCOL_PREFIX}1 for round ${round}` },
    output: '',
    summary: typeof value.summary === 'string' ? value.summary : '',
    artifacts: Array.isArray(value.artifacts) ? value.artifacts : [],
    facts: Array.isArray(value.facts) ? value.facts : [],
    evidence: Array.isArray(value.evidence) ? value.evidence : [],
    verdict: value.verdict === 'pass' ? 'pass' : 'fail',
    acceptanceMet: value.acceptanceMet === true,
    gaps: normalizeGaps(value.gaps),
    coverageGaps: [],
    checkedArtifacts: Array.isArray(value.checkedArtifacts) ? value.checkedArtifacts : [],
    blocked: value.blocked === true,
    blockReason: value.blockReason ?? null,
    attemptedRoutes: Array.isArray(value.attemptedRoutes) ? value.attemptedRoutes.slice(0, 20) : [],
    stopReason: 'completed',
    sessionId: null,
    route: null,
    usage: null,
  }
}

/** One task's worker factory: captures the frozen route and archive binding. */
export class DshWorker {
  constructor({ ctx, agent, route, workspaceRoot, provider = 'spawn', logger = undefined, streamService = undefined }) {
    this.ctx = ctx
    this.agent = agent
    this.route = route ?? null
    this.workspaceRoot = workspaceRoot
    this.provider = provider
    this.logger = logger ?? ctx.logger
    this.streamService = streamService
    this.archive = undefined
    this.engine = undefined
    this.active = new Set()
    this.tee = undefined
    this.disposed = false
  }

  attach({ engine, archive }) {
    this.engine = engine
    this.archive = archive
  }

  /** Read the calling agent's current route without importing dsh packages. */
  static routeOf(agent) {
    try {
      const current = agent?.model?.current?.()
      if (current !== undefined) {
        return {
          provider: current.provider,
          model: current.model,
          ...(current.reasoningEffort === undefined ? {} : { reasoningEffort: current.reasoningEffort }),
        }
      }
    } catch { /* fall through to the request header */ }
    try {
      const config = agent?.session?.requestHeader?.()?.config
      if (config !== undefined) {
        return {
          provider: config.provider,
          model: config.model,
          ...(config.reasoningEffort === undefined ? {} : { reasoningEffort: config.reasoningEffort }),
        }
      }
    } catch { /* no route available */ }
    return null
  }

  async runUnit({ taskId, unit, round, context, signal, onDispatch }) {
    if (this.disposed) throw abortError()
    if (signal.aborted) throw abortError()
    const subagents = this.ctx.get?.('subagents')
    if (subagents === undefined) throw new Error('long-crusade: the subagents service is unavailable in this profile')
    const provider = subagents.getProvider?.(this.provider)
    if (provider === undefined) {
      throw new Error(`long-crusade: subagent provider "${this.provider}" is not registered in this profile`)
    }
    const prompt = round === 'execute'
      ? buildExecutePrompt(context, { workspaceRoot: this.workspaceRoot, route: this.route })
      : buildVerifyPrompt(context, { workspaceRoot: this.workspaceRoot, route: this.route })
    const agentOptions = this.route !== null && typeof this.route.provider === 'string' && typeof this.route.model === 'string'
      ? {
        provider: this.route.provider,
        model: this.route.model,
        ...(this.route.reasoningEffort === undefined ? {} : { reasoningEffort: this.route.reasoningEffort }),
      }
      : undefined
    const maxDepth = typeof subagents.resolveMaxDepth === 'function'
      ? subagents.resolveMaxDepth()
      : undefined
    let started
    const onAbort = () => {
      if (started !== undefined) void started.dispose().catch(() => undefined)
    }
    signal.addEventListener('abort', onAbort, { once: true })
    const expectedChildId = `session-${randomUUID()}`
    this.streamService?.expectStream({
      parentSessionId: this.agent.session.id,
      unit,
      round,
      archive: this.archive,
      expectedChildId,
    })
    try {
      started = await subagents.startActivation({
        provider: this.provider,
        label: `long-crusade ${taskId.slice(-8)} u${unit} ${round}`,
        prompt: [{ type: 'text', text: prompt }],
        parent: this.agent,
        signal,
        delivery: 'caller',
        childId: expectedChildId,
        outputSchema: verifyProtocolSchema(round),
        ...(agentOptions === undefined ? {} : { agentOptions }),
        ...(typeof maxDepth === 'number' ? { maxDepth } : {}),
      })
      this.active.add(started)
      // `subagent/start` should already have attached the tee before the first
      // model frame. The post-publication path is a fallback only; if a
      // provider ignored the explicit child id, never attach a foreign tee.
      const childIdMismatch = started.childId !== expectedChildId
      if (childIdMismatch) {
        this.streamService?.cancelExpectStream(this.agent.session.id)
        const orphan = this.streamService?.takeStream(expectedChildId)
        if (orphan !== undefined) {
          this.streamService?.closeStream(expectedChildId)
          try { await orphan.finish() } catch { /* already gone */ }
        }
      }
      this.tee = this.streamService?.takeStream(started.childId)
        ?? this.streamService?.openStream({
          sessionId: started.childId,
          unit,
          round,
          archive: this.archive,
        })
      if (signal.aborted) {
        void started.dispose().catch(() => undefined)
        throw abortError()
      }
      try {
        await onDispatch({ sessionId: started.childId, route: this.route })
      } catch (error) {
        // The dispatch record could not be committed; do not leave the child
        // running without an owner.
        await started.dispose().catch(() => undefined)
        throw error
      }
      let result
      try {
        result = await started.result
      } catch (error) {
        if (signal.aborted || isAbort(error)) throw abortError()
        throw error
      }
      if (signal.aborted) throw abortError()
      const captured = await this.#capture(taskId, unit, round, started, result)
      if (childIdMismatch) {
        captured.stream = {
          ...(captured.stream ?? {}),
          durable: false,
          warning: 'provider did not honor the requested child id; frames between child publication and tee attachment may be missing',
        }
        captured.evidence = [
          ...captured.evidence,
          {
            id: `stream-gap:${started.childId}`,
            kind: 'diagnostic',
            claim: 'stream tee fallback after child-id mismatch',
            result: 'pre-attachment frames may be missing; stream is not claimed durable',
            artifactVersions: {},
            details: { expectedChildId, actualChildId: started.childId },
          },
        ]
      }
      return captured
    } finally {
      signal.removeEventListener('abort', onAbort)
      // The tee is attached (by subagent/start or the post-publication fallback)
      // before this point; any leftover expectation must not survive the round.
      this.streamService?.cancelExpectStream(this.agent.session.id)
      if (started === undefined) {
        // startActivation can fail after the expected child was published;
        // close any pre-attached tee so it cannot leak or flush unowned.
        const orphan = this.streamService?.takeStream(expectedChildId)
        if (orphan !== undefined) {
          this.streamService?.closeStream(expectedChildId)
          try { await orphan.finish() } catch { /* already gone */ }
        }
      }
      if (started !== undefined) {
        this.active.delete(started)
        if (this.tee !== undefined) {
          const tee = this.tee
          this.tee = undefined
          try { await tee.finish() } catch (error) {
            this.logger?.warn?.(`long-crusade: stream tee finish failed: ${error?.message ?? error}`)
          }
          this.streamService?.closeStream(started.childId)
        }
        if (signal.aborted) await started.dispose().catch(() => undefined)
      }
    }
  }

  async #capture(taskId, unit, round, started, result) {
    const sessionId = started.childId
    const outputText = textOfOutput(result.output)
    const diagnostics = []
    // The child's final structured value is the declared protocol. Text is a
    // compatibility fallback only; a malformed envelope is never executed.
    let structured = result.structured
    if (structured === undefined) structured = parseEnvelopeText(outputText)
    const normalized = normalizeProtocol(structured, round)
    normalized.output = outputText
    normalized.sessionId = sessionId
    normalized.route = this.route
    normalized.usage = result.usage ?? null
    let childArchived = false
    if (result.stopReason !== 'completed') {
      normalized.protocolOk = false
      normalized.stopReason = result.stopReason
      diagnostics.push(`worker stop reason: ${result.stopReason}${result.diagnostic ? ` (${result.diagnostic})` : ''}`)
    }
    if (result.diagnostic !== undefined) diagnostics.push(`worker diagnostic: ${result.diagnostic}`)

    // Normalize artifact paths relative to the workspace and record a durable
    // copy of the child session log before the context is gone.
    normalized.artifacts = normalized.artifacts.map(artifact => normalizeArtifactPath(artifact, this.workspaceRoot))
    if (this.archive !== undefined) {
      try {
        const query = this.ctx.get?.('sessionQuery')
        if (query === undefined || typeof query.readSession !== 'function') throw new Error('sessionQuery service is unavailable')
        const snapshot = await query.readSession(sessionId)
        const body = JSON.stringify({ kind: 'long-crusade-child-session', sessionId, taskId, unit, round, snapshot })
        const blob = await this.archive.putBlob(body, 'application/json')
        normalized.evidence = [
          ...normalized.evidence,
          {
            id: `session:${sessionId}`,
            kind: 'session-log',
            claim: `full committed child session log for unit ${unit} ${round}`,
            result: 'archived',
            artifactVersions: {},
            details: { blob: blob.hash, bytes: blob.bytes, sessionId, events: snapshot.events.length },
          },
        ]
        childArchived = true
      } catch (error) {
        diagnostics.push(`child session archive unavailable: ${error?.message ?? error}`)
      }
    } else {
      diagnostics.push('archive binding missing; child session log was not copied')
    }
    let stream = null
    if (this.tee !== undefined) {
      const tee = this.tee
      this.tee = undefined
      try {
        stream = await tee.finish()
      } catch (error) {
        stream = tee.summary(error)
      } finally {
        this.streamService?.closeStream(sessionId)
      }
      normalized.stream = stream
      if (stream?.error !== undefined || (stream?.uncommittedFrames ?? 0) > 0) {
        diagnostics.push(`stream tee incomplete: committed ${stream?.committedFrames ?? 0}/${stream?.receivedFrames ?? 0}, uncommitted ${stream?.uncommittedFrames ?? 'unknown'}`)
      }
    }
    if (!childArchived && (stream === null || stream?.error !== undefined || (stream?.uncommittedFrames ?? 0) > 0)) {
      normalized.coverageGaps = [{
        id: `information-loss:${unit}:${round}`,
        text: 'The child session log was not archived and the stream tee is missing or incomplete.',
        severity: 'blocking',
      }]
    }
    if (diagnostics.length > 0) {
      normalized.evidence = [
        ...normalized.evidence,
        {
          id: `worker-diagnostics:${sessionId}:${round}`,
          kind: 'diagnostic',
          claim: 'worker round diagnostics',
          result: diagnostics.join(' | '),
          artifactVersions: {},
          details: { diagnostics },
        },
      ]
    }
    return normalized
  }

  async dispose() {
    this.disposed = true
    if (this.tee !== undefined) {
      const tee = this.tee
      this.tee = undefined
      try { await tee.finish() } catch { /* archive may be closing */ }
      this.streamService?.closeStream(tee.sessionId)
    }
    for (const started of this.active) {
      await started.dispose().catch(() => undefined)
    }
    this.active.clear()
  }
}

/** Object-rooted schema for the child's structured_output call. */
export function verifyProtocolSchema(round) {
  return {
    type: 'object',
    additionalProperties: true,
    required: ['protocol', 'round', 'summary'],
    properties: {
      protocol: { type: 'string' },
      round: { type: 'string' },
      summary: { type: 'string' },
      artifacts: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: true,
          properties: {
            id: { type: 'string' },
            path: { type: 'string' },
            hash: { type: 'string' },
            version: { type: 'string' },
            mediaType: { type: 'string' },
          },
        },
      },
      facts: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: true,
          properties: { id: { type: 'string' }, text: { type: 'string' } },
        },
      },
      evidence: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: true,
          properties: {
            id: { type: 'string' },
            kind: { type: 'string' },
            claim: { type: 'string' },
            result: { type: 'string' },
            details: { type: 'string' },
          },
        },
      },
      verdict: { type: 'string', enum: ['pass', 'fail'] },
      acceptanceMet: { type: 'boolean' },
      gaps: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: true,
          properties: {
            id: { type: 'string' },
            text: { type: 'string' },
            severity: { type: 'string' },
          },
        },
      },
      checkedArtifacts: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: true,
          properties: {
            id: { type: 'string' },
            version: { type: 'string' },
            hash: { type: 'string' },
          },
        },
      },
      blocked: { type: 'boolean' },
      blockReason: { type: 'string' },
      attemptedRoutes: { type: 'array', items: { type: 'string' } },
    },
  }
}

export { sanitizeJson, parseEnvelopeText }

/**
 * Model-facing tools. The tools are the primary entry point: a single awaited
 * `long_crusade_start`/`long_crusade_resume` call holds the managed run so a
 * headless turn cannot finish before the run settles.
 */
import { compactJson } from './prompts.js'

function clip(value, max) {
  const text = String(value ?? '')
  return text.length <= max ? text : `${text.slice(0, max - 1)}…`
}

function compactManagedResult(value) {
  return {
    schemaVersion: value.schemaVersion,
    taskId: value.taskId,
    contractRevision: value.contractRevision,
    status: value.status,
    phase: value.phase,
    committed: value.committed,
    error: value.error,
    cancelError: value.cancelError,
    rootSessionId: value.rootSessionId,
    unitSequence: value.unitSequence,
    objective: clip(value.objective, 500),
    constraints: (value.constraints ?? []).map(constraint => ({ id: constraint.id, text: clip(constraint.text, 300) })),
    artifacts: value.artifacts ?? [],
    evidence: (value.evidence ?? []).slice(0, 16).map(item => ({
      id: item.id,
      kind: item.kind,
      claim: clip(item.claim, 240),
      result: clip(item.result, 300),
      artifactVersions: item.artifactVersions,
    })),
    gaps: value.gaps ?? [],
    limits: value.limits,
    watermark: value.watermark,
    route: value.route,
    reason: value.reason,
    startedAt: value.startedAt,
    finishedAt: value.finishedAt,
    archive: value.archive,
  }
}

function render(_args, value) {
  const shown = value !== null && typeof value === 'object' && typeof value.taskId === 'string' && typeof value.status === 'string'
    ? compactManagedResult(value)
    : value
  return [{ type: 'text', text: compactJson(shown) }]
}

function output() {
  return { schema: { type: 'object' }, render }
}

function requireAgent(exec) {
  if (exec.agent === undefined) throw new Error('long-crusade tools require a calling agent')
  return exec.agent
}

function asConstraintList(value) {
  if (value === undefined || value === null) return []
  if (!Array.isArray(value)) throw new Error('constraints must be an array of strings or {id,text} objects')
  return value.map((item, index) => {
    if (typeof item === 'string') return { id: `C${index + 1}`, text: item }
    if (item !== null && typeof item === 'object' && typeof item.text === 'string') {
      return { id: typeof item.id === 'string' ? item.id : `C${index + 1}`, text: item.text }
    }
    throw new Error('constraint entries must be strings or {id,text} objects')
  })
}

function asScopeList(value) {
  if (value === undefined || value === null) return []
  if (!Array.isArray(value)) throw new Error('artifact_scopes must be an array of paths')
  return value.map((item, index) => {
    if (typeof item === 'string' && item.trim() !== '') return { id: item, path: item, required: true }
    if (item !== null && typeof item === 'object' && typeof item.path === 'string' && item.path.trim() !== '') {
      return { id: typeof item.id === 'string' ? item.id : item.path, path: item.path, required: item.required !== false }
    }
    throw new Error('artifact scope entries must be non-empty path strings or {path} objects')
  })
}

function asLimit(value) {
  if (value === undefined || value === null) return null
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) throw new Error('max_work_units must be a non-negative integer')
    return String(value)
  }
  if (typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value)) return value
  throw new Error('max_work_units must be a non-negative integer or decimal string')
}

function statusTool(service) {
  return {
    name: 'long_crusade_status',
    description: 'Read the current managed task state, its D0 contract projection, or its full coverage view. Read-only.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        task_id: { type: 'string', description: 'Managed task id; omit for the latest task in this session.' },
        view: { type: 'string', enum: ['status', 'd0', 'coverage'], description: 'Projection to return; defaults to status.' },
      },
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      return service.status({ agent, taskId: args.task_id, view: args.view ?? 'status' })
    },
  }
}

export function registerTools(ctx, service) {
  const disposers = []
  const register = definition => disposers.push(ctx.tools.register(definition))

  register({
    name: 'long_crusade_start',
    description: 'Start a durable long-running managed task in this session and drive it to a verified terminal result. It uses two-round work units (execute + independent verify), keeps an append-only archive, and has NO default work-unit cap: only your explicit max_work_units/deadline, pause, cancel, verified completion, or an evidenced block stops it. This call stays open for the whole run and returns the managed result. Do not wrap it in run_code.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        objective: { type: 'string', description: 'The user objective and acceptance target; quoted from the user where possible.' },
        constraints: {
          type: 'array',
          description: 'Immutable user constraints. Strings or {id, text}. Corrections later create a new revision.',
          items: { oneOf: [{ type: 'string' }, { type: 'object', additionalProperties: false, properties: { id: { type: 'string' }, text: { type: 'string' } }, required: ['text'] }] },
        },
        artifact_scopes: {
          type: 'array',
          description: 'Files/directories the workers may modify (absolute or workspace-relative).',
          items: { oneOf: [{ type: 'string' }, { type: 'object', additionalProperties: false, properties: { path: { type: 'string' }, required: { type: 'boolean' } }, required: ['path'] }] },
        },
        max_work_units: { oneOf: [{ type: 'integer' }, { type: 'string' }], description: 'Explicit user budget. Omit for no cap.' },
        deadline: { oneOf: [{ type: 'string' }, { type: 'integer' }], description: 'Explicit user deadline (ISO timestamp or epoch ms). Omit for none.' },
        authorization_ref: { type: 'string', description: 'Optional host grant reference; defaults to this tool call identity.' },
      },
      required: ['objective'],
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      const started = await service.start({
        agent,
        objective: args.objective,
        constraints: asConstraintList(args.constraints),
        artifactScopes: asScopeList(args.artifact_scopes),
        limits: { maxWorkUnits: asLimit(args.max_work_units), deadline: args.deadline ?? null },
        authorizationRef: args.authorization_ref ?? `tool:${String(exec.callId)}`,
        source: { kind: 'tool', callId: String(exec.callId), startSeq: agent.session.seq },
        signal: exec.signal,
      })
      const result = await started.promise
      if (result.status !== 'complete' && !exec.signal.aborted) service.markTerminalBlock(agent, result.status)
      return result
    },
  })

  register({
    name: 'long_crusade_resume',
    description: 'Resume a paused or blocked managed task from its committed archive and drive it to a terminal result. This call holds the run.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: { task_id: { type: 'string', description: 'Managed task id to resume.' } },
      required: ['task_id'],
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      const started = await service.resume({ agent, taskId: args.task_id, signal: exec.signal })
      const result = await started.promise
      if (result.status !== 'complete' && !exec.signal.aborted) service.markTerminalBlock(agent, result.status)
      return result
    },
  })

  const simpleControl = ({ name, description, run }) => register({
    name,
    description,
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: { task_id: { type: 'string', description: 'Managed task id; omit for the active task in this session.' } },
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      const result = await run({ agent, taskId: args.task_id })
      if (result?.status !== undefined && result.status !== 'complete' && !exec.signal.aborted) {
        service.markTerminalBlock(agent, result.status)
      }
      return result
    },
  })

  simpleControl({
    name: 'long_crusade_pause',
    description: 'Pause the active managed task after disposing its worker and committing a resumable state.',
    run: ({ agent, taskId }) => service.pause({ agent, taskId }),
  })
  simpleControl({
    name: 'long_crusade_cancel',
    description: 'Cancel the active managed task, stop its worker, and commit a cancellation receipt. Cancellation is final for that task.',
    run: ({ agent, taskId }) => service.cancel({ agent, taskId }),
  })

  register({
    name: 'long_crusade_correct',
    description: 'Apply a user correction to a task contract. Bumps contractRevision and invalidates evidence bound to the old revision. A blocked/error/paused task can be corrected and then resumed.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        task_id: { type: 'string', description: 'Managed task id.' },
        reason: { type: 'string', description: 'Why the contract changed.' },
        objective: { type: 'string', description: 'Replacement objective.' },
        add_constraints: { type: 'array', items: { type: 'object', additionalProperties: false, properties: { id: { type: 'string' }, text: { type: 'string' } }, required: ['text'] } },
        remove_constraints: { type: 'array', items: { type: 'string' } },
        max_work_units: { type: 'string', description: 'New explicit work-unit budget (decimal string) or "none" to remove the budget.' },
        deadline: { type: 'string', description: 'New explicit deadline (ISO timestamp) or "none" to remove the deadline.' },
        reopen: { type: 'boolean', description: 'Reopen a blocked/error/limits task into execute phase; default true.' },
      },
      required: ['task_id', 'reason'],
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      const changes = {}
      if (typeof args.objective === 'string') changes.objective = args.objective
      if (Array.isArray(args.add_constraints)) changes.addConstraints = args.add_constraints
      if (Array.isArray(args.remove_constraints)) changes.removeConstraints = args.remove_constraints
      const limits = {}
      if (typeof args.max_work_units === 'string') {
        limits.maxWorkUnits = args.max_work_units.trim() === '' || args.max_work_units.trim().toLowerCase() === 'none'
          ? null
          : args.max_work_units.trim()
      }
      if (typeof args.deadline === 'string') {
        limits.deadline = args.deadline.trim() === '' || args.deadline.trim().toLowerCase() === 'none'
          ? null
          : args.deadline.trim()
      }
      if (Object.keys(limits).length > 0) changes.limits = limits
      return service.correct({
        agent,
        taskId: args.task_id,
        changes,
        reason: args.reason,
        reopen: args.reopen !== false,
      })
    },
  })

  register(statusTool(service))

  register({
    name: 'long_crusade_read',
    description: 'Read committed archive records, a content-addressed blob, or the derived index. Used when the D0 projection is insufficient or a disputed claim needs the original.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        task_id: { type: 'string', description: 'Managed task id; omit for the latest task in this session.' },
        record_id: { type: 'string', description: 'Committed record id to read.' },
        blob_hash: { type: 'string', description: 'SHA-256 blob hash to read.' },
        max_bytes: { type: 'integer', description: 'Maximum bytes returned for text/base64; defaults to 65536.' },
        offset: { type: 'integer', description: 'Blob byte offset or number of newest records to skip.' },
        limit: { type: 'integer', description: 'Maximum records to return (default 50, max 200).' },
        index: { type: 'boolean', description: 'Return the derived index instead of records.' },
      },
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      return service.read({
        agent,
        taskId: args.task_id,
        recordId: args.record_id,
        blobHash: args.blob_hash,
        maxBytes: Number.isSafeInteger(args.max_bytes) && args.max_bytes > 0 ? args.max_bytes : 65536,
        offset: Number.isSafeInteger(args.offset) && args.offset >= 0 ? args.offset : 0,
        limit: Number.isSafeInteger(args.limit) && args.limit > 0 ? Math.min(200, args.limit) : 50,
        index: args.index === true,
      })
    },
  })

  register({
    name: 'long_crusade_verify',
    description: 'Mechanically verify the task archive hash chain and every referenced blob, then rebuild the derived index from the records. Read-only for original records.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: { task_id: { type: 'string', description: 'Managed task id; omit for the latest task in this session.' } },
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      return service.verify({ agent, taskId: args.task_id })
    },
  })

  register({
    name: 'long_crusade_list',
    description: 'List managed tasks for this session (or this workspace) with phase, revision, unit count and objective.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        limit: { type: 'integer', description: 'Maximum rows; defaults to 20.' },
        all_sessions: { type: 'boolean', description: 'List every task under the data root, not just this session.' },
      },
    },
    output: output(),
    async execute(args = {}, exec) {
      const agent = requireAgent(exec)
      return {
        tasks: await service.list({
          agent: args.all_sessions === true ? undefined : agent,
          limit: Number.isSafeInteger(args.limit) && args.limit > 0 ? Math.min(args.limit, 200) : 20,
        }),
      }
    },
  })

  return disposers
}

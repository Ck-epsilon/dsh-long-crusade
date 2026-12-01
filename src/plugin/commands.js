/**
 * Human entry point. Web routes an argued `/long-crusade ...` to this handler
 * only because `input` is declared; headless does not parse slash commands, so
 * the model-facing tools remain the headless path.
 */
import { compactJson } from './prompts.js'

function splitArgs(raw) {
  const text = String(raw ?? '').trim()
  if (text === '') return []
  const out = []
  const pattern = /"([^"]*)"|'([^']*)'|(\S+)/g
  for (const match of text.matchAll(pattern)) out.push(match[1] ?? match[2] ?? match[3])
  return out
}

function text(value) {
  return { kind: 'success', text: compactJson(value, 6000) }
}

export function registerCommands(ctx, service) {
  return ctx.commands.register({
    name: 'long-crusade',
    description: 'Start, inspect, pause, resume, correct, cancel or verify a durable long-running managed task.',
    input: {
      hint: 'start "<objective>" | status [taskId] | pause [taskId] | resume <taskId> | cancel [taskId] | correct <taskId> "<reason>" | verify [taskId] | list | help',
    },
    async handler(invocation) {
      const agent = invocation.agent
      const [command = 'help', ...rest] = splitArgs(invocation.rawInput)
      try {
        switch (command) {
          case 'start': {
            const objective = rest.join(' ').trim()
            if (objective === '') return { kind: 'error', text: 'usage: /long-crusade start "<objective>"' }
            const started = await service.start({
              agent,
              objective,
              constraints: [],
              artifactScopes: [],
              limits: { maxWorkUnits: null, deadline: null },
              authorizationRef: `command:${String(invocation.commandId)}`,
              source: { kind: 'command', commandId: String(invocation.commandId), startSeq: agent.session.seq },
              signal: invocation.signal,
            })
            const result = await started.promise
            return text({
              taskId: result.taskId,
              status: result.status,
              committed: result.committed,
              error: result.error,
              cancelError: result.cancelError,
              revision: result.contractRevision,
              units: result.unitSequence,
              gaps: result.gaps,
              watermark: result.watermark,
              archive: result.archive,
            })
          }
          case 'status': {
            const status = await service.status({ agent, taskId: rest[0], view: 'status' })
            return text(status)
          }
          case 'd0': {
            const d0 = await service.status({ agent, taskId: rest[0], view: 'd0' })
            return text(d0)
          }
          case 'coverage': {
            const coverage = await service.status({ agent, taskId: rest[0], view: 'coverage' })
            return text(coverage)
          }
          case 'pause': {
            const result = await service.pause({ agent, taskId: rest[0], reason: 'user command' })
            return text({ status: result.status, taskId: result.taskId, committed: result.committed, error: result.error, cancelError: result.cancelError, watermark: result.watermark })
          }
          case 'resume': {
            if (rest[0] === undefined) return { kind: 'error', text: 'usage: /long-crusade resume <taskId>' }
            const started = await service.resume({ agent, taskId: rest[0], signal: invocation.signal })
            const result = await started.promise
            return text({ taskId: result.taskId, status: result.status, committed: result.committed, error: result.error, gaps: result.gaps, watermark: result.watermark })
          }
          case 'cancel': {
            const result = await service.cancel({ agent, taskId: rest[0], reason: 'user command' })
            return text({ status: result.status, taskId: result.taskId, committed: result.committed, error: result.error, cancelError: result.cancelError, watermark: result.watermark })
          }
          case 'correct': {
            const taskId = rest[0]
            const reason = rest.slice(1).join(' ').trim()
            if (taskId === undefined || reason === '') {
              return { kind: 'error', text: 'usage: /long-crusade correct <taskId> "<reason>" (use long_crusade_correct for structured changes)' }
            }
            const status = await service.correct({ agent, taskId, changes: {}, reason })
            return text({ taskId, revision: status.contractRevision, phase: status.phase, gaps: status.gaps })
          }
          case 'verify': {
            const report = await service.verify({ agent, taskId: rest[0] })
            return text(report)
          }
          case 'list': {
            return text({ tasks: await service.list({ agent }) })
          }
          case 'read': {
            const taskId = rest[0]
            const target = rest[1]
            if (taskId === undefined || target === undefined) {
              return { kind: 'error', text: 'usage: /long-crusade read <taskId> <recordId|blob:hash>' }
            }
            const value = target.startsWith('blob:')
              ? await service.read({ agent, taskId, blobHash: target.slice(5) })
              : await service.read({ agent, taskId, recordId: target })
            return text(value)
          }
          case 'help':
          default:
            return {
              kind: 'success',
              text: [
                '/long-crusade start "<objective>"',
                '/long-crusade status [taskId] | d0 [taskId] | coverage [taskId]',
                '/long-crusade pause [taskId] | resume <taskId> | cancel [taskId]',
                '/long-crusade correct <taskId> "<reason>"',
                '/long-crusade verify [taskId] | list | read <taskId> <recordId|blob:hash>',
              ].join('\n'),
            }
        }
      } catch (error) {
        return { kind: 'error', text: `long-crusade: ${error?.message ?? error}` }
      }
    },
  })
}

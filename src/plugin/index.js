/**
 * Host half of dsh-long-crusade.
 *
 * Zero external imports: a profile-installed bundle is linked without its own
 * node_modules, so every Harness capability is reached through `ctx`.
 */
import { homedir } from 'node:os'
import { isAbsolute, join, resolve } from 'node:path'
import { CrusadeService } from './service.js'
import { registerTools } from './tools.js'
import { registerCommands } from './commands.js'

export const inject = ['tools', 'commands']

function resolveDshHome() {
  const configured = process.env.DSH_HOME?.trim()
  return resolve(configured !== undefined && configured !== '' ? configured : join(homedir(), '.dsh'))
}

function resolveDataRoot(configured) {
  const value = typeof configured === 'string' && configured.trim() !== ''
    ? configured
    : join(resolveDshHome(), 'long-crusade')
  return isAbsolute(value) ? resolve(value) : resolve(process.cwd(), value)
}

export function apply(ctx, config = {}) {
  const dataRoot = resolveDataRoot(config.root)
  const provider = typeof config.provider === 'string' && config.provider !== '' ? config.provider : 'spawn'
  const service = new CrusadeService({ ctx, dataRoot, provider, logger: ctx.logger })
  if (process.env.DSH_LONG_CRUSADE_DEBUG === '1') {
    console.error(`[long-crusade] apply dataRoot=${dataRoot} provider=${provider}`)
  }

  ctx.effect(function* lifecycle() {
    const disposers = []
    try {
      disposers.push(...registerTools(ctx, service))
      if (process.env.DSH_LONG_CRUSADE_DEBUG === '1') {
        console.error(`[long-crusade] registered ${disposers.length} tool registrations`)
      }
    } catch (error) {
      ctx.logger?.error?.(`long-crusade: tool registration failed: ${error?.stack ?? error}`)
      throw error
    }
    const commands = ctx.get?.('commands')
    if (process.env.DSH_LONG_CRUSADE_DEBUG === '1') {
      console.error(`[long-crusade] commands service: ${commands === undefined ? 'unavailable' : 'available'}`)
    }
    if (typeof commands?.register === 'function') {
      try {
        disposers.push(registerCommands(ctx, service))
        if (process.env.DSH_LONG_CRUSADE_DEBUG === '1') console.error('[long-crusade] command registered')
      } catch (error) {
        ctx.logger?.warn?.(`long-crusade: command registration failed: ${error?.message ?? error}`)
      }
    }
    const systemPrompt = ctx.get?.('systemPrompt')
    if (typeof systemPrompt?.context === 'function') {
      disposers.push(systemPrompt.context({
        name: 'long-crusade:d0',
        order: 500,
        required: true,
        interpolate: false,
        // Runtime context is re-projected per request attempt; a function keeps
        // the current archive revision without retaining stale summaries.
        text: ({ agent }) => agent === undefined ? '' : service.d0For(agent),
      }))
      if (process.env.DSH_LONG_CRUSADE_DEBUG === '1') console.error('[long-crusade] D0 context registered')
    }
    disposers.push(ctx.on('agent/pre-step', async (payload, next) => {
      // Restore the D0 contract for an adopted Session before this step's
      // context assembly, so a compaction or restart cannot hide the current
      // task identity. This does not wake or alter the step by itself.
      await service.restoreD0(payload.agent)
      const blocked = service.takeTerminalBlock(payload.agent)
      if (blocked !== undefined) return { kind: 'reject' }
      return next()
    }))
    disposers.push(ctx.on('agent/disposed', ({ agent }) => {
      service.onAgentDisposed(agent)
    }))
    disposers.push(ctx.on('agent/assistant-stream', ({ agent, frame }) => {
      service.onAssistantStream(agent, frame)
    }))
    disposers.push(ctx.on('subagent/start', info => {
      service.onSubagentStart(info)
    }))

    // Cordis disposes one effect's yielded disposers in reverse order. The
    // shutdown marker is yielded last so it runs FIRST: freeze scheduling,
    // pause active runs, dispose workers, commit recovery markers, close
    // archives — before tools/commands/context/listeners are removed.
    for (const dispose of disposers) yield dispose
    yield async () => {
      service.terminalBlocks.clear()
      await service.shutdown()
    }
  }, 'long-crusade.lifecycle()')
}



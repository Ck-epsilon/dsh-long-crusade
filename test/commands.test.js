import assert from 'node:assert/strict'
import test from 'node:test'
import { registerCommands } from '../src/plugin/commands.js'

function harness() {
  let definition
  const calls = []
  const result = {
    taskId: 'task-1',
    status: 'complete',
    contractRevision: '1',
    unitSequence: '1',
    gaps: [],
    watermark: { id: 'rec-1', seq: '3' },
    archive: { dir: '/tmp/task-1' },
  }
  const service = {
    async start(input) { calls.push(['start', input]); return { taskId: 'task-1', promise: Promise.resolve(result) } },
    async resume(input) { calls.push(['resume', input]); return { taskId: 'task-1', promise: Promise.resolve(result) } },
    async status(input) { calls.push(['status', input]); return { taskId: 'task-1', phase: 'execute' } },
    async pause(input) { calls.push(['pause', input]); return result },
    async cancel(input) { calls.push(['cancel', input]); return result },
    async correct(input) { calls.push(['correct', input]); return { contractRevision: '2', phase: 'execute', gaps: [] } },
    async verify(input) { calls.push(['verify', input]); return { ok: true, records: 3 } },
    async list(input) { calls.push(['list', input]); return [] },
    async read(input) { calls.push(['read', input]); return { taskId: 'task-1' } },
  }
  const ctx = {
    commands: {
      register(value) {
        definition = value
        return () => undefined
      },
    },
  }
  const disposer = registerCommands(ctx, service)
  assert.equal(typeof disposer, 'function')
  assert.ok(definition)
  return { definition, calls, result }
}

const agent = { session: { id: 'session-1', seq: 5 }, id: 'session-1' }

test('commands: /long-crusade declares input so the Web composer routes arguments', () => {
  const { definition } = harness()
  assert.equal(definition.name, 'long-crusade')
  assert.equal(typeof definition.input?.hint, 'string')
  assert.match(definition.description, /managed task/i)
})

test('commands: start awaits the managed run and returns its business result', async () => {
  const { definition, calls } = harness()
  const value = await definition.handler({
    agent,
    commandId: 'cmd-1',
    signal: new AbortController().signal,
    rawInput: 'start "make a file"',
  })
  assert.equal(value.kind, 'success')
  assert.match(value.text, /task-1/)
  assert.equal(calls[0][0], 'start')
  assert.equal(calls[0][1].objective, 'make a file')
  assert.equal(calls[0][1].authorizationRef, 'command:cmd-1')
})

test('commands: status/pause/cancel/verify/read dispatch without doing work', async () => {
  const { definition, calls } = harness()
  for (const line of [
    'status task-1',
    'pause task-1',
    'cancel task-1',
    'verify task-1',
    'read task-1 blob:abc',
  ]) {
    const value = await definition.handler({ agent, commandId: 'cmd-x', signal: new AbortController().signal, rawInput: line })
    assert.equal(value.kind, 'success')
  }
  assert.deepEqual(calls.map(call => call[0]), ['status', 'pause', 'cancel', 'verify', 'read'])
})

test('commands: malformed invocations return a command error, never a fake success', async () => {
  const { definition } = harness()
  const start = await definition.handler({ agent, commandId: 'c', signal: new AbortController().signal, rawInput: 'start' })
  assert.equal(start.kind, 'error')
  const correct = await definition.handler({ agent, commandId: 'c', signal: new AbortController().signal, rawInput: 'correct task-1' })
  assert.equal(correct.kind, 'error')
  const resume = await definition.handler({ agent, commandId: 'c', signal: new AbortController().signal, rawInput: 'resume' })
  assert.equal(resume.kind, 'error')
})

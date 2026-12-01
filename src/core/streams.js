/**
 * Durable tee for `agent/assistant-stream` frames.
 *
 * The event is a synchronous in-process emit: a listener cannot apply
 * backpressure. This tee therefore captures frames into a queue and commits
 * bounded batches through the task archive's fsynced commit protocol. The
 * promise is precise:
 *   - frames covered by a committed `stream/frames` record survive a crash;
 *   - frames still queued when the process dies are reported as uncommitted
 *     (`receivedFrames - committedFrames`) and are not claimed as durable.
 *
 * `finish()` flushes every received frame and commits a `stream/end` summary
 * before the round result is written.
 */
import { ArchiveError } from './util.js'

const DEFAULT_BATCH = 24
const DEFAULT_DELAY_MS = 200

function sanitizeFrame(frame) {
  try {
    const value = JSON.parse(JSON.stringify(frame))
    return value !== null && typeof value === 'object' ? value : undefined
  } catch {
    return undefined
  }
}

export class StreamTee {
  constructor({
    archive,
    taskId,
    sessionId,
    unit,
    round,
    batchSize = DEFAULT_BATCH,
    maxDelayMs = DEFAULT_DELAY_MS,
    clock = Date.now,
    logger = undefined,
  }) {
    this.archive = archive
    this.taskId = taskId
    this.sessionId = sessionId
    this.unit = unit
    this.round = round
    this.batchSize = Math.max(1, batchSize)
    this.maxDelayMs = Math.max(0, maxDelayMs)
    this.clock = clock
    this.logger = logger
    this.queue = []
    this.receivedFrames = 0
    this.committedFrames = 0
    this.invalidFrames = 0
    this.attempts = new Map()
    this.startedAt = this.clock()
    this.lastFrameAt = null
    this.timer = undefined
    this.flushing = undefined
    this.closed = false
    this.finished = false
    this.end = undefined
    this.failure = undefined
  }

  /** Synchronous emit listener entry. Never throws into the agent loop. */
  push(frame) {
    if (this.closed) return
    const clean = sanitizeFrame(frame)
    if (clean === undefined) {
      this.invalidFrames += 1
      return
    }
    this.receivedFrames += 1
    this.lastFrameAt = this.clock()
    this.#trackAttempt(clean)
    this.queue.push(clean)
    this.#schedule()
  }

  #trackAttempt(frame) {
    const id = typeof frame.attemptId === 'string' ? frame.attemptId : 'unknown'
    const attempt = this.attempts.get(id) ?? {
      attemptId: id,
      startedAt: this.clock(),
      startRevision: frame.revision ?? null,
      turn: frame.turn ?? null,
      step: frame.step ?? null,
      frames: 0,
      end: null,
    }
    attempt.frames += 1
    if (frame.type === 'start') {
      attempt.startRevision = frame.revision ?? attempt.startRevision
      attempt.turn = frame.turn ?? attempt.turn
      attempt.step = frame.step ?? attempt.step
    }
    if (frame.type === 'end') {
      attempt.end = { revision: frame.revision ?? null, outcome: frame.outcome ?? null, index: frame.index ?? null }
    }
    this.attempts.set(id, attempt)
  }

  #schedule() {
    if (this.closed || this.finished) return
    if (this.queue.length >= this.batchSize) {
      void this.flush().catch(() => undefined)
      return
    }
    if (this.timer !== undefined) return
    this.timer = setTimeout(() => {
      this.timer = undefined
      void this.flush().catch(() => undefined)
    }, this.maxDelayMs)
    this.timer.unref?.()
  }

  /** Commit queued frames in bounded batches. Concurrent callers share one run. */
  flush() {
    if (this.flushing !== undefined) return this.flushing
    this.flushing = this.#flushLoop().finally(() => { this.flushing = undefined })
    return this.flushing
  }

  async #flushLoop() {
    while (this.queue.length > 0) {
      const batch = this.queue.splice(0, this.batchSize)
      const offset = this.committedFrames
      try {
        await this.archive.append([{
          kind: 'stream/frames',
          payload: {
            taskId: this.taskId,
            sessionId: this.sessionId,
            unit: this.unit,
            round: this.round,
            offset,
            frames: batch,
          },
        }])
      } catch (error) {
        // Put the batch back at the front so an explicit finish/retry retains
        // every received frame; a crash instead loses only this uncommitted
        // queue, which the summary reports as the gap.
        this.queue.unshift(...batch)
        this.failure = error
        throw error
      }
      this.committedFrames += batch.length
    }
  }

  /** Flush all frames, commit the end marker, and return the durable summary. */
  async finish() {
    if (this.finished) return this.end
    this.finished = true
    this.closed = true
    if (this.timer !== undefined) clearTimeout(this.timer)
    this.timer = undefined
    await this.flush()
    const attempts = [...this.attempts.values()]
    const end = {
      taskId: this.taskId,
      sessionId: this.sessionId,
      unit: this.unit,
      round: this.round,
      receivedFrames: this.receivedFrames,
      committedFrames: this.committedFrames,
      invalidFrames: this.invalidFrames,
      uncommittedFrames: this.receivedFrames - this.committedFrames,
      attempts,
      startedAt: this.startedAt,
      endedAt: this.clock(),
      lastFrameAt: this.lastFrameAt,
    }
    await this.archive.append([{ kind: 'stream/end', payload: end }])
    this.end = end
    return end
  }

  /** Abort path: stop accepting frames and durably flush what was received. */
  async close() {
    return this.finish()
  }
}

export { DEFAULT_BATCH, DEFAULT_DELAY_MS, sanitizeFrame }

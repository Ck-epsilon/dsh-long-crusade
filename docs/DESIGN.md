# Design

`dsh-long-crusade` separates authority, memory, coordination, execution and
verification. The model solves the work unit; code owns the task lifecycle.

## Layer map

| Layer | Responsibility | Implementation |
|---|---|---|
| L0 Authority | User objective, constraints, explicit limits, corrections | `task/created`, `task/correction` records; tools/commands are the only entry points |
| L1 Archive | Originals, append-only log, commit receipts, integrity | `src/core/archive.js`, CAS under `blobs/` |
| L2 Index | Rebuildable status/coverage views and constraint register | `src/core/state.js` fold + `index.json` |
| L3 Context | D0 contract, D1 work order, D4 coverage | `src/core/context.js`, `src/plugin/prompts.js`, `systemPrompt.context` |
| L4 Coordinator | Units, rounds, ownership, cancellation, recovery | `src/core/engine.js`, `src/plugin/service.js` |
| L5 Adapters | Host tools/commands, subagent workers, child logs, route freeze | `src/plugin/tools.js`, `commands.js`, `worker.js`, `service.js` |
| L6 Verification | Independent verify round + mechanical completion checks | engine verify records, artifact re-hash, archive verification |
| L7 Presentation | Tool card, command output, D0 context | `output.render`, command result, runtime context |

No Client package is required. The standard Web/desktop conversation card, the
`/long-crusade` command result, and the D0 runtime context are the presentation
projections; a dedicated panel can be added later without changing the Host
contracts.

## Task records

Every committed record is:

```json
{
  "v": 1,
  "seq": "12",
  "id": "rec-…",
  "taskId": "task-…",
  "time": 1796128605000,
  "kind": "unit/result",
  "prev": "<previous record hash>",
  "payload": {},
  "blob": { "hash": "<sha256>", "bytes": 1234, "mediaType": "application/json" },
  "hash": "<sha256 of the canonical envelope>"
}
```

Genealogy: `task/created` → `capability/snapshot` → `unit/intent` →
`unit/dispatch` → `unit/result` → `unit/verify` → … → `task/complete`
(or `blocked|cancelled|paused|error|limits`). Decision, incident, correction
and parent-session records are interleaved.

`stream/frames` records carry bounded batches of `agent/assistant-stream`
frames; each batch gets an `archive/commit` receipt. `stream/end` records the
per-round `receivedFrames`, `committedFrames`, `invalidFrames`, attempts and
`uncommittedFrames`. The tee is attached on `subagent/start` before the child's
first model frame (with a post-publication fallback); frames before attachment,
if any, are outside the captured count and are not claimed.

`archive/commit` covers the immediately preceding record and is written only
after all data lines were fsynced. The archive watermark is the latest commit
record; anything after it is uncommitted until a later commit covers it.

The fold in `state.js` is pure and treats unknown record kinds as forward-
compatible counters. It never mutates the archive. `index.json` is derived and
can be deleted and rebuilt.

## Commit and fault model

1. Blobs are written temp → fsync → rename, then referenced.
2. Data records are appended in one write and fsynced.
3. A commit record is appended and fsynced; only then does `append()` return a
   receipt.
4. On open, the log is scanned; the first invalid/partial line ends the valid
   prefix. Valid records after the last commit, or a partial line, are moved to
   `quarantine/` and the log is truncated to the last committed byte. Recovery
   is itself committed as `archive/recovered`.
5. A corrupt committed prefix is surfaced as `CORRUPTION_RECOVERED` by
   `verify()`; it is not silently replaced.
6. `append()` is serialized by a promise chain, so a concurrent correction
   cannot interleave sequence numbers or hash links.

Failure modes and guarantees:

- Crash before the commit fsync: no receipt existed; on reopen the tail is
  quarantined. Committed data is intact.
- Crash after the commit fsync but before the caller sees the receipt: the
  commit is present and is accepted on reopen (idempotent recovery, no duplicate
  side effect re-run by the coordinator).
- Disk full / write failure: `append()` throws; the engine never publishes
  completion. If the terminal record cannot be written, the run returns an
  explicitly uncommitted `PERSISTENCE_FAILED` result.
- Unsupported platform directory-fsync: file-level fsync is the documented
  bound on Windows; POSIX also fsyncs the parent directory on atomic index
  writes.

## Two-round unit

A unit is one **execute** record plus one **verify** record with the same unit
number:

1. `unit/intent` stores the prompt hash and the exact context pack (D1).
2. `unit/dispatch` stores the child Session id and frozen route once the child
   is published.
3. `unit/result` stores the worker output blob, artifact versions, facts and
   evidence. Artifact versions are `id@version`; unchanged content keeps its
   version, changed content increments it.
4. `unit/verify` stores the independent verifier's verdict,
   `acceptanceMet`, gaps, checked artifact versions/hashes and the contract
   revision it saw.
5. Completion requires: pass + `acceptanceMet` + no gaps + verifier revision
   equals current revision + every current artifact re-hashes to its recorded
   version after verification + archive chain/blob verification + no
   uncommitted records.

The worker's `agent/assistant-stream` frames are teed into the task archive by
the Host plugin (`StreamTee`). Emission is a synchronous in-process event, so
the listener cannot apply backpressure: it queues frames and commits bounded
batches through the archive chain. `finish()` drains every received frame and
writes `stream/end` before the unit result, so a settled round has
`receivedFrames === committedFrames`; a crash loses only the uncommitted queue,
which the last committed state makes visible as a gap.

Each worker is a caller-delivered `spawn` subagent. The prompt is a bounded
work order (objective, immutable constraints, artifact scopes, current
artifacts/evidence/gaps, capability snapshot, protocol). The worker must return
a validated `long-crusade/1` envelope through the `structured_output` tool (or
a single fenced JSON block as fallback). A malformed envelope is a failed
protocol round, not an executable action.

The full child Session log is copied to CAS before the round result is
committed. The parent Session is flushed and copied at task start and terminal
result.

## Limits and termination

`ManagedTask.limits` comes from the user entry:

```json
{ "maxWorkUnits": null, "deadline": null }
```

- `null` means the user did not set that limit. No default is substituted.
- Work-unit counters are decimal strings; increments use `BigInt`.
- `maxWorkUnits` stops before the next unit once that many units have been
  started; reaching the limit is a terminal `limits` result, never a completion.
- `deadline` is checked before every round and armed as a timer that aborts the
  active worker. A corrected/cleared deadline is re-armed.
- Pause aborts and disposes the active worker, then commits `task/paused`.
  Resume re-folds the archive and continues; an interrupted round is
  reconciled as `OUTCOME_UNKNOWN` instead of being blindly repeated.
- Cancel stops new work, disposes the activation, awaits cleanup, and commits a
  final `task/cancelled`.
- A block is accepted only when the verifier returns at least two distinct
  attempted routes and a reason. The engine records the block and does not
  claim completion.

## Context projections

- **D0** (`projectD0`): small per-request contract injected as a named
  `systemPrompt` runtime context. It contains the current revision, phase,
  limits, constraint list (IDs and text), current artifact versions, gaps, next
  action and watermark — never the full archive.
- **D1** (`projectWorkOrder`): work order for one round, including the exact
  current artifact/evidence slice, last-unit summary and a stall flag.
- **D4** (`projectCoverage`): full requirement/constraint/evidence/gap view
  used by the verifier.
- `restoreD0` scans archives once per adopted Session so a restart does not
  lose the current task identity. After compaction, the framework's
  runtime-context projection replaces the retained snapshot and the same
  provider re-supplies the current text.

## DSH interfaces used

- `ctx.tools.register` (raw JSON Schema definitions; `render` shows the compact
  managed result). No custom executor: filters, PTC and the timeout policy see
  the same tool pipeline. No `timeoutMs` is declared on the long tools.
- `ctx.commands.register` with `input` so the Web composer routes argued lines.
- `ctx.systemPrompt.context` for D0; `ctx.on('agent/pre-step')` for D0 restore
  and the headless non-complete ending.
- `ctx.subagents.startActivation` with `delivery: 'caller'`, `agentOptions`
  freezing the route, `outputSchema`, abort bridging to `activation.dispose()`,
  and post-settlement `ctx.sessionQuery.readSession` for the child log.
- `ctx.on('agent/assistant-stream')` → `StreamTee` batches committed through
  the archive; no backpressure is assumed and no uncommitted frame is claimed.
- `ctx.sessions.flush` before parent Session copies; the boolean is recorded.
- No deprecated `eventAt`/`snapshotEvents`/`ownEvents` reads; no
  `appendPluginRecord`; no writes to the profile manifest, patch or package
  directory.

## Lifecycle

One composite `ctx.effect` owns the lifecycle. It registers tools, command,
context and listeners; the yielded disposer chain runs, in order: stop
scheduling → pause active runs and await their promises → dispose workers and
close archives (recovery marker committed by the engine's pause/terminal
record) → remove tools/commands/context/listeners. Plugin unload and host
shutdown therefore do not leave a detached managed run or double scheduler.

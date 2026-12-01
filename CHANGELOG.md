# Changelog

## 0.1.2 — 2026-12-01

- Archive hardening: failed append rolls back to the committed byte prefix or
  poisons the writer; a canonical per-task writer lease prevents concurrent
  writers and the lease is released on every open/ownership/append failure.
- Read paths (`status`, `list`, `read`, `verify`, `restoreD0`) use non-mutating
  read-only archives; a read-only verify reports a live uncommitted tail as a
  warning instead of corrupting or failing the live task.
- Corrections validate limits/constraints before commit; malformed create-time
  limits/scopes fail before a task directory is created; fold errors no longer
  brick task reads.
- Stream frames now use CAS blobs (default batch 128) to keep record payloads
  small; `StreamTee.finish` is retryable, reports uncommitted counts, and no
  longer turns a successful worker round into OUTCOME_UNKNOWN.
- Artifact scopes are mechanically checked (including junctions/symlinks and
  `required` scopes); scope/coverage/mechanical gaps are sticky and block
  completion after bounded retries instead of looping forever.
- Added bounded blob reads, record pagination, derived-index reads, resume of
  blocked/error/limits tasks, evidence-based blocked verify enforcement, and
  checked-artifact hash binding.
- Added `test/service.test.js` and `test/worker.test.js`; suite now 64 tests.
  Live lclab tasks `task-959041b9…` and `task-a3831b09…` completed with scope
  artifacts, zero gaps, and full stream/end accounting.
- Integrity checker now fails on uncommitted/torn tails and prints warnings;
  `--rebuild` only writes the derived index and leaves originals untouched.

## 0.1.1 — 2026-12-01

- Added the durable `agent/assistant-stream` tee (`StreamTee`): bounded
  `stream/frames` batches committed through the task archive, with a
  `stream/end` summary of received/committed/invalid/uncommitted frames.
  Attached on `subagent/start` before the first model frame.
- Added real AuraBridge MCP verification: signed-in browser read-only check,
  trusted local test-button click, task-owned tab cleanup, no external writes.
- Added `test/streams.test.js` (start/chunk/end, crash-before-commit prefix,
  invalid frame); suite now 30 tests.
- Documented the precise stream promise: committed fragments survive; queued
  frames at process death are reported uncommitted, never claimed durable.
- Public GitHub distribution: `https://github.com/Ck-epsilon/dsh-long-crusade`
  and release `v0.1.1` (source + prebuilt ESM tarball); the Add Plugin dialog
  accepts the repository URL. The npm name remains unpublished.

## 0.1.0 — 2026-12-01

- Initial public build: ManagedTask engine without default cap, append-only
  archive with CAS/commit receipts, two-round execute/verify units, D0 runtime
  context, tools/commands, pause/resume/cancel/correct, headless entry, and
  integrity/soak tools.

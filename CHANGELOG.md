# Changelog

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

# Acceptance matrix

Environment: Windows 11, Node 24.15.0, DeepSeek Harness **0.2.2-rc.5**
(installed at `E:\software\npmlocal\node_global\node_modules\@deepseek-ai\dsh`),
plugin version 0.1.2 built from this checkout. Test date: 2026-12-01.

0.1.2 hardening: 64 unit/service/worker tests; canonical writer lease;
rollback-on-failed-append; non-mutating read paths; create/correction pre-
validation; CAS-backed stream frames; realpath artifact scopes; sticky
completion gaps with bounded retry; integrity checker fails on tails. Live
lclab tasks `task-959041b9…` and `task-a3831b09…` completed with scoped
artifacts and full `stream/end` accounting. The remaining known scale limit is
the single-log open/list scan and in-memory fold documented in README.

Status vocabulary:

- **verified** — the stated behavior was exercised with executable evidence.
- **partial** — the mechanism is implemented and partly exercised; the
  remaining path is named.
- **unverified** — no execution evidence in this environment; the reason and
  required interface are named. This is not a claim of unsupported status.

| # | Requirement | Status | Evidence / remaining path |
|---|---|---|---|
| 1 | No default work-unit cap; >256 synthetic units keep advancing without an explicit limit | **verified** | `node scripts/soak.js --units 300` → status `complete`, 300 execute + 300 verify rounds, `limits.maxWorkUnits=null`, 3,604 records, 2.5 s. `test/engine.test.js` “more than 256 synthetic units” asserts 300 units and separate execute/verify records. No reset, no mega-cap, no new Goal. |
| 2 | Explicit limits, deadline, pause, cancel are obeyed; waiting is never marked complete | **verified** | Unit tests: maxWorkUnits=3 stops at 3 with `limits`; deadline aborts the active worker with `DEADLINE`; cancel commits `cancelled`; pause holds and resume continues. Real headless: `max_work_units="0"` → status `limits`, exit 1; `max_work_units="1"` → `limits`; a live deadline run returned `DEADLINE` without units. |
| 3 | Business counters beyond safe integer serialize/restore without wrap or termination | **verified (synthetic)** | `test/state.test.js` folds unit `9007199254740993`, keeps it as a string, and increments with `BigInt` to `9007199254740994`. A real 9-quadrillion-unit run is infeasible; the representation and restoration are exercised. |
| 4 | Each unit has an execute and independent verify round with valid versions and actual evidence | **verified** | Real run task `task-27358e3b…`: execute child Session `f5790c12…`, verify child Session `f509de72…`; both full child logs are 92 KB/118 KB blobs; verify evidence E3 plus the engine’s re-hash. `test/engine.test.js` asserts separate records/session ids for all 300 units. |
| 5 | Ordinary Q&A does not start a managed task or force two rounds | **verified** | Headless `"What is 2+2?"` → `4`, exit 0; task directory count before/after: 8 → 8. Only explicit tool/command calls create a task. |
| 6 | A user correction creates a new revision and old summaries/workers cannot overwrite it | **verified** | Task `task-9a50a93d…`: blocked at revision 1 → `long_crusade_correct` (remove C2, revision 2) → raise limit (revision 3) → resume → complete at revision 4. `test/engine.test.js` correction test asserts verify records at revision 1 and 2 and rejects the old-revision verdict. `evidenceForCurrentArtifacts` filters old-revision evidence. |
| 7 | Archive losslessly stores random text, Unicode, binary, images and large tool results | **verified (unit + real)** | `test/archive.test.js`: UTF-8/Unicode/NUL/emoji blob round-trip; 1 MiB binary path; blob corruption detection; `test/engine.test.js` Unicode output reopen. Real run archives 92–193 KB child logs. Latest task `task-940ffd49…` verifies with 22 records, 11 commits, **6 blobs** (parent start/terminal snapshots, execute/verify output, execute/verify child logs). |
| 8 | Stream commit: faults between start/chunk/end and the commit barrier lose no committed fragment; uncommitted tail is identified | **verified** | `src/core/streams.js` tees `agent/assistant-stream` frames into bounded `stream/frames` batches, each covered by the task archive’s fsynced commit; `stream/end` records received/committed/invalid/uncommitted counts. `test/streams.test.js` covers ordered start/chunk/end, a crash between data write and commit (only the committed prefix survives, uncommitted records are quarantined), and invalid frames. Real task `task-98733f26…` captured **3,796 live frames** (execute 1,766 + verify 2,030), 298 committed frame batches, 2 `stream/end` records, `receivedFrames === committedFrames`, `uncommittedFrames=0`; archive verify OK (622 records / 311 commits). A later early-attach run `task-1e9e83b4…` captured **3,262 frames** across 6 attempts; every attempt has `end.index` and the sum `(index + 2)` equals `receivedFrames`, proving no pre-attachment chunk was missed. The precise promise is committed-fragment durability; a frame still queued at process death is reported uncommitted, never claimed durable. |
| 9 | Multiple compactions/rebuilds preserve original hashes, constraints, provenance and evidence relations | **partial** | D0 is a named runtime-context provider re-evaluated per request; after a process restart the D0 probe quoted the restored task id, revision 1, phase and exact next instruction (`d0-probe.jsonl`). A later probe after a contract correction quoted revision 2 / limits 5, proving the context re-projects current state rather than replaying the old snapshot (`d0-probe2.jsonl`). Archive rebuilds preserve originals (`verify` + `--rebuild`). Actual DSH compaction was attempted through a temporary tool but manual compaction refused while the agent was running (`manual compaction requires an idle agent with no waking queued work`); no compaction event was executed, so the compaction-specific half remains unverified. |
| 10 | Deleting/corrupting the derived index can be repaired from the archive without touching originals | **verified** | `test/engine.test.js` corrupts `index.json`, calls `rebuildIndex()`, confirms records unchanged and `verify` OK. `node scripts/integrity.js --rebuild` rebuilt a real archive (60 records, 30 commits, 12 blobs). |
| 11 | Write failure, disk full, torn tail and upgrade rollback cannot create a false committed/completed state | **verified (simulated)** | Crash/torn-tail tests; `test/engine.test.js` injects `disk full` before write and asserts status `error`, `committed=false`, no `task/complete`. Actual physical disk exhaustion and DSH upgrade rollback were not run. Corrupt committed records are reported as `CORRUPTION_RECOVERED`. |
| 12 | One main Session can carry a long, multi-module task; root taskId/rootSessionId survive worker rebuilds | **verified** | All real runs keep the parent Session id; child Session ids change per round; correction/resume reuses the same parent Session via `--session-id`; archive records contain `rootSessionId`. |
| 13 | Capability discovery: find applicable entries without naming them; distinguish incomplete/empty/disconnected/disabled | **partial** | The coordinator calls `ctx.skills.snapshot({cwd})`, records a `capability/snapshot` with `skillsComplete` and the skill list, and the worker prompt requires discovery before assuming absence. Real archive record exists. A scenario that proves a model found an unlisted capability, and the disconnected/disabled variants, were not exercised. |
| 14 | Logged-in browser: execute an authorized local/test action and verify it; do not perform unknown or unauthorized side effects | **verified** | Host AuraBridge MCP was mounted in the lab profile. Managed task `task-a132d5f7-ac44-4ffe-8ad1-f2930ab5e9a4` completed with artifact `browser-evidence.json` (7,030 B). Receipts: bridge connected/readwrite/cdp; GitHub signed-in state verified read-only (`Open user navigation menu` + `Dashboard`; boolean `signedIn=true`, no personal identifiers stored); a real trusted click advanced a local page `ready → clicked:1` (`input_delivered=true`, `on_target=true`, matched in 2 ms); only the 3 task-owned tabs were closed, pre-existing tabs were 0 and untouched, temp loopback server stopped, window returned to its initial windowless state; `externalWrites=0`. `file://` was hard-refused by the bridge; the worker served the byte-identical page over loopback and recorded the refusal + substitution. |
| 15 | Public product scope: a clean target can install and run the package without the author profile/paths | **verified** | Fresh profile `lclab` (headless template) installed the checkout; fresh profile `lctar` installed the packed tarball. Both ran `long_crusade_start` headlessly. The package has no author absolute paths and zero external imports. |
| 16 | Native, PTC, structured-text and other executors share one permission/result protocol | **partial** | Tools are registered as ordinary Host tools with no custom executor; PTC/native filters and timeout policy see the same pipeline. Native execution was exercised. PTC (`run_code` nesting) was not enabled in the lab; structured output is used only for the worker envelope, not as a tool executor. |
| 17 | Model-agnostic connections; no model-name whitelist; malformed actions are not executed | **partial** | The plugin records whichever route `agent.model.current()` reports and freezes it in `agentOptions`; no provider/model names are hard-coded. Real runs used `deepseek-official/deepseek-flash`; synthetic tests used a different synthetic route. A second real provider was not available. Malformed worker envelopes are rejected as protocol errors (engine test). |
| 18 | Cross-platform: same package verifies data paths, locks, commit, start, pause, resume, uninstall; no OS-specific feature split | **partial** | Windows verified end-to-end. Code uses `node:path`, no OS branches; the only platform difference is documented directory-fsync best effort. POSIX/mac was not run. |
| 19 | Envelope lifetime: single I/O or tool timeout is not a hidden task cap; holding is cancellable and has no hidden default total deadline | **verified** | `long_crusade_start`/`resume` declare no `timeoutMs`; the timeout policy leaves them unbounded. The tool awaits the managed run. Deadline/cancel abort the active worker and dispose the child. No default total deadline exists in the engine. |
| 20 | Headless: delayed commit and successor scheduling do not drop tasks; success/blocked/error/cancel business results and exit semantics are correct | **partial** | Success: task `task-27358e3b…`, exit 0, final text. Blocked: impossible constraint, `status=blocked`, exit 1, full `tool_result`. Limits: max 0/1, exit 1. Error: an earlier inspection-worker bug produced `ENGINE_ERROR` and exit 1; fixed and covered by storage-failure test. User-cancel over a real headless turn was not sent (deadline covers the abort path); the `cancel` path is unit-tested. |
| 21 | Lifecycle: cancelling published children, waiting descendants, uninstall/concurrency leave no orphan or double scheduler | **partial** | One composite `ctx.effect` shutdown chain pauses active runs, awaits promises, disposes workers and closes archives. Engine cancel/pause awaits worker disposal. A live plugin-uninstall-while-running test was not possible in the one-shot lab (the profile was removed only with no active run); the composite chain is implemented and inspected. |
| 22 | Clean install: distribute a package that installs, runs, disables in an environment without author state | **verified** | Three routes exercised: (1) fresh profile `lctar` from the packed tarball; (2) fresh profile `lcgit` from the **public GitHub URL** `https://github.com/Ck-epsilon/dsh-long-crusade` — pnpm recorded `github:Ck-epsilon/dsh-long-crusade`, not a local link, and the installed `node_modules/dsh-long-crusade` was version 0.1.1; (3) fresh `lclab` from the checkout. The GitHub-installed copy ran task `task-4b941bd5…` to `complete` and captured 6,640 stream frames. The npm name is not published; GitHub is the public source and release host (v0.1.1 asset). No npm/registry write was performed, and the package remains `private: true`. |
| 23 | Philosophy: no goal shrinking for tool convenience, no forgetting for continuation, no ritual over verification; no forced renames/skins | **verified (design + docs)** | No default cap; archive originals retained; completion is code-verified; no model-name/OS gate; UI is the standard card/command/D0 projection. The delivery report records unverified paths instead of rewriting scope. |

## Entry coverage details

- Tools: the headless boot trace reports `registered 9 tool registrations`.
- Command: `/long-crusade` is registered with `input` (required for the Web
  composer to route an argued line) and the boot trace reports
  `command registered`; `test/commands.test.js` covers success, read-only
  dispatch and malformed-input errors. Headless does not parse commands, so the
  Web slash route was not clicked in a browser.
- D0: boot trace reports `D0 context registered`; the restart probe quoted the
  restored D0 text.
- Plugin Manager display metadata (locale title/description + SVG icon) is
  present and packable but was not visually inspected through the Plugin
  Manager page (install was exercised through the CLI).

## Reproduce

```powershell
cd E:\workspaces\dsh-long-crusade
npm test                                   # archive, state, engine, commands, streams (30 tests)
node scripts/soak.js --units 300           # no-default-cap synthetic proof
node scripts/integrity.js --root "$env:DSH_HOME\long-crusade" --rebuild
```

Real headless evidence used profile `lclab` (local link) and `lctar` (tarball):

```powershell
dsh --profile lclab headless --json --permission-mode danger-full-access `
  "Call long_crusade_start once with objective 'Create hello-long-crusade.txt containing hello-crusade'."
```

## Known coverage gaps (carried, not removed)

0. **Observed DSH-side anomaly:** the parent Session log for the first successful run (`session-57eb8027…`) was found as a 0-byte `session.v4.jsonl.zstd` after the run. The task archive’s own parent-session snapshots (55 KB start, 56 KB terminal) preserved that content and verify cleanly. Root cause was not established and is not attributed to the plugin; it is recorded because the archive is the product’s lossless store.

1. DSH compaction itself — D0 restore after restart verified; compaction event
   not triggered (manual compaction requires an idle agent).
2. PTC execution path and a second real LLM provider — not exercised.
3. POSIX/macOS — not run.
4. Parent final assistant turn after a tool result — stays in the DSH Session
   log; the task archive snapshots the parent at start and terminal tool result.
   `docs/DESIGN.md` records this boundary.
5. A physical disk-full and a DSH upgrade rollback — simulated write failure
   only.

Resolved in this revision: browser-control scenario (AuraBridge MCP task
`task-a132d5f7…`) and live chunk-level stream tee (`test/streams.test.js` +
real task `task-98733f26…`).

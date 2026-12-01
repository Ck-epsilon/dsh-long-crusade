# dsh-long-crusade

Durable long-running managed tasks for **DeepSeek Harness 0.2.2-rc.5**.

The plugin keeps the task lifecycle in code and leaves problem solving to the
model. A single main Session can carry work across many two-round units
(execute + independent verify), survives process restarts through an
append-only archive, and has **no default work-unit cap**. Only an explicit
user limit, deadline, pause, cancel, verified completion, or an evidenced block
stops it.

> Public source and GitHub release: **https://github.com/Ck-epsilon/dsh-long-crusade**.
> This package is **not** published to npm or any package registry; the npm
> name `dsh-long-crusade` is intentionally unpublished. The manifest remains
> `private: true` so an accidental `npm publish` is refused. The GitHub
> repository/URL is the public installation source; an npm release would need
> separate authorization and removal of `private`.

## What it does

- **No hidden cap.** The native Goal `defaultMaxGoalRounds=256` is not used as
  the managed task authority. `max_work_units` is `null` unless the user sets
  it; counters are decimal strings backed by `BigInt`, so they do not wrap at
  `Number.MAX_SAFE_INTEGER`.
- **Two rounds per unit.** An execute worker changes/inspects the real
  workspace; an independent verify worker re-checks the original objective,
  current artifact versions and evidence. Failing verification continues with
  another unit.
- **Append-only archive with a writer lease.** Every task has one canonical
  writer; readers open a non-mutating read-only view. A failed append is rolled
  back to the last committed byte before retry, or the writer is poisoned and
  must reopen. Every record is hash-chained and covered by a fsynced commit
  receipt; large outputs and child Session logs are content-addressed blobs. A
  torn/uncommitted tail is quarantined, never read as completion.
- **Live stream tee.** Worker `agent/assistant-stream` frames are captured as
  bounded CAS-backed `stream/frames` batches (default 128), each covered by the
  archive’s fsynced commit; `stream/end` records `receivedFrames`,
  `committedFrames`, `invalidFrames` and `uncommittedFrames`. Committed
  fragments survive a crash; a frame still queued at the crash is reported as
  uncommitted, never claimed durable. A stream failure is reported and never
  silently converted into a successful completion.
- **Completion by verification.** The model cannot write the task database or
  submit “done”. Code re-hashes artifacts after the verify round, checks the
  archive chain and committed blobs, and only then publishes a completion
  result.
- **Recovery.** Resume from the committed watermark; a dispatched-but-
  uncommitted round becomes `OUTCOME_UNKNOWN` and requires reconciliation
  instead of a blind retry.
- **Explicit boundaries.** `max_work_units` and `deadline` are validated
  before any task authority is written; pause/cancel dispose the active worker
  and commit a resumable or terminal state. `resume` reopens blocked/error/
  limits tasks only on explicit user action.
- **Mechanical scopes.** Declared artifact scopes are resolved against the
  workspace and checked with real paths (junctions/symlinks cannot escape);
  `required` scopes must produce an artifact. Scope and information-loss gaps
  block completion instead of being retried forever.
- **Headless join.** `long_crusade_start` / `long_crusade_resume` stay open for
  the whole run (no `timeoutMs`), so headless waits for the managed result.
  Non-complete outcomes put the structured result in the JSON `tool_result`
  and end the turn `blocked` (exit 1); verified completion lets the model
  answer normally (exit 0).

## Requirements

- DeepSeek Harness `0.2.2-rc.5` (exact pin in `engines.dsh`).
- A profile that composes the base services: `tools`, `commands`,
  `systemPrompt`, `subagents` (provider `spawn`), `sessionQuery`,
  `workingDirectory`, `sessions`.
- For headless runs, a model route that can authenticate under that profile.
  The one-shot `headless` template disables `authorization`,
  `deepseek-account` and `credentials`; enable them in the profile patch if you
  rely on account credentials instead of `DEEPSEEK_API_KEY`.

The package has **zero external imports**: it uses only Node built-ins and
Host services obtained through `ctx`, so a `link:`-installed profile bundle
needs no `node_modules`.

## Install

### From a local checkout

```powershell
dsh --profile <name> --from-default-profile headless --dump-config   # create if needed
dsh plugin --profile <name> add E:\workspaces\dsh-long-crusade
```

The Add Plugin path in the Web UI also accepts the absolute package directory;
it links the checkout, so later file edits are picked up by a restart, not a
page refresh.

### From a public GitHub repository (other users)

In **Plugins → Add plugin**, paste the repository address:

```text
https://github.com/Ck-epsilon/dsh-long-crusade
```

or from a terminal:

```powershell
dsh plugin --profile <name> add https://github.com/Ck-epsilon/dsh-long-crusade
```

The repository contains the prebuilt ESM package (no build step for the
consumer). The npm package name `dsh-long-crusade` is intentionally **not**
published yet; use the GitHub address or a local tarball.

### From the packed tarball

```powershell
npm pack --pack-destination dist
dsh plugin --profile <name> add .\dist\dsh-long-crusade-0.1.2.tgz
```

### Configuration

The bundle patch inserts one row and passes `root`. The default is
`$DSH_HOME/long-crusade`:

```yaml
- insert:
    - id: long-crusade
      name: dsh-long-crusade
      config:
        root: !!js dshHomePath('long-crusade')
        provider: spawn
```

`root` may be overridden in the profile patch. `provider` must name a
registered subagent provider (base profiles register `spawn`).

## Usage

### Tools (model entry)

| Tool | Purpose |
|---|---|
| `long_crusade_start` | Start and drive a task. Args: `objective`, `constraints[]`, `artifact_scopes[]`, `max_work_units`, `deadline`, `authorization_ref`. |
| `long_crusade_status` | Read `status`, `d0` or the full `coverage` projection. |
| `long_crusade_pause` | Dispose the active worker and commit a resumable pause. |
| `long_crusade_resume` | Load a paused/blocked task and drive it again (same Session). |
| `long_crusade_cancel` | Cancel and dispose the active worker; final for that task. |
| `long_crusade_correct` | New contract revision: `objective`, `add_constraints`, `remove_constraints`, `max_work_units`, `deadline`, `reopen`. Old evidence becomes stale. |
| `long_crusade_read` | Read records (`offset`/`limit`), a CAS blob (bounded range), or the derived index (`index:true`). |
| `long_crusade_verify` | Re-verify the hash chain and every referenced blob; rebuild the derived index. Falls back to a read-only report while another process owns the writer lease. |
| `long_crusade_list` | List tasks for the Session/workspace. |

### Command (human entry)

`/long-crusade` is registered with `input`, so the Web composer routes an
argued line to it:

```
/long-crusade start "port the parser to the new schema"
/long-crusade status [taskId]
/long-crusade d0 [taskId]
/long-crusade pause [taskId]
/long-crusade resume <taskId>
/long-crusade cancel [taskId]
/long-crusade correct <taskId> "reason"
/long-crusade verify [taskId]
/long-crusade list
/long-crusade read <taskId> <recordId|blob:hash>
```

Headless does not parse slash commands. Use the tools there.

### D0 runtime context

The plugin registers a named `systemPrompt` runtime context
(`long-crusade:d0`) that is re-evaluated per request. It carries the current
task id, contract revision, phase, explicit limits, immutable constraints,
artifact versions, open gaps, next action and archive watermark. After a
restart it is restored from the archive on the first pre-step of an adopted
Session; after compaction the framework's runtime-context projection replaces
the old snapshot, so the same provider re-supplies the current revision.

## Data, durability and recovery

```
<root>/
  tasks/<taskId>/
    records.jsonl          committed hash chain + fsynced commit receipts;
                           stream/frames records carry frameCount + a CAS blob ref
    blobs/aa/<sha256>      content-addressed outputs, stream frames, child Session logs, parent snapshots
    index.json             derived view; rebuildable, never authoritative
    writer.lock            canonical writer lease (pid/host/token + heartbeat)
    quarantine/            raw torn or uncommitted tails + recovery.jsonl
```

- A record is **committed** only after `archive/commit` covering it has been
  fsynced. Blobs are fsynced before the record that references them.
- A writer opens the archive, takes the canonical lease, scans to the last
  valid commit, moves a torn suffix to `quarantine/`, and truncates back to the
  committed byte. A reader never truncates or appends; it reports an existing
  uncommitted/torn tail as a warning. Corrupt committed records are reported by
  `verify` (`CORRUPTION_RECOVERED`), not silently skipped.
- `long_crusade_verify` and `scripts/integrity.js` check the chain and every
  record-level, output, stream and evidence blob. The integrity checker exits
  non-zero on an uncommitted or torn tail. `--rebuild` only writes the derived
  `index.json`; original records are unchanged.
- The parent Session log is flushed and copied at task start and terminal
  result; each worker round's full child Session log is copied at settlement.
  The final assistant turn of the parent after a tool result is a documented
  coverage gap: it stays in the DSH Session log rather than the task archive.

## Headless

```powershell
dsh --profile <name> headless --json --permission-mode danger-full-access `
  "Call long_crusade_start once with objective '...' and wait for the result."
```

- Verified complete → `turn/end completed`, exit 0; the model answers normally.
- Blocked / limits / error / cancelled → the tool result (status, artifacts,
  gaps, watermark, archive path) is already in the JSON `tool_result`; the
  plugin rejects the next pre-step, producing `turn/end blocked` and exit 1.
- To pause/correct/resume across invocations, reuse the same Session:
  `--session-id <id>`. The resume path requires the owning Session.
- No `timeoutMs` is declared. Single I/O timeouts and the host's own shutdown
  still apply; the managed run is cancelled when the turn signal aborts.

## Security and authorization

- Worker subagents inherit the profile's composition and delegated
  permissions; the plugin never widens them or copies credentials.
- The task contract records an authorization reference (`tool:<callId>` or
  `command:<commandId>`), objective, constraints and explicit limits. Workers
  are told not to bypass approvals or sandbox rules.
- Archives are written under the plugin-owned root, not the profile manifest,
  patch or install directory.

## Verification and limits

Tests and the synthetic soak are runnable without model tokens:

```powershell
npm test                         # 64 tests
node scripts/soak.js --units 300 # complete, no default cap
node scripts/integrity.js --root "$env:DSH_HOME\long-crusade" --rebuild
```

## Distribution status

- Public source: `https://github.com/Ck-epsilon/dsh-long-crusade` (Ck-epsilon).
- Public release/tarball: `https://github.com/Ck-epsilon/dsh-long-crusade/releases/tag/v0.1.2`.
  The local build is `dist/dsh-long-crusade-0.1.2.tgz` (prebuilt ESM, no install
  script, no build step for the consumer).
- **npm is not published.** `dsh-long-crusade` remains `private: true`; do not
  type the bare package name into the Add Plugin dialog until an npm release is
  separately authorized. Use the GitHub URL or the release tarball.
- Before an npm release: confirm the package name/namespace is legally owned,
  renew the README/acceptance evidence, and keep the exact `engines.dsh` pin or
  re-certify a new runtime version.

See [`docs/ACCEPTANCE.md`](docs/ACCEPTANCE.md) for the version-pinned
acceptance matrix and known unverified paths,
[`docs/EVIDENCE.md`](docs/EVIDENCE.md) for selected raw results,
[`docs/DESIGN.md`](docs/DESIGN.md) for the module boundaries and record
protocol, and [`docs/OPERATIONS.md`](docs/OPERATIONS.md) for install,
uninstall, recovery and integrity operations.

Known gaps in this version: no dedicated Client panel (the standard tool card,
command result and D0 context are the UI projections); actual DSH compaction
was not triggered (D0 restore/re-projection was); PTC execution and POSIX/macOS
were not exercised. The archive still opens/verifies a single JSONL log and
folds the full state on load/list; segmentation/snapshots are the remaining
low-load work (the record path uses incremental append folding and CAS stream
frames). The browser regression scenario was exercised through the host
AuraBridge MCP (`task-a132d5f7…`): signed-in GitHub read-only check, one trusted
local test-button click, task-owned tabs only, `file://` substitution served
byte-identical over loopback and recorded.

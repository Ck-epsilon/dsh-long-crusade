# Operations

## Enable / disable

The plugin is one bundle row. Plugin Manager shows it as **Long crusade** in the
bundle and plugin inventory after installation.

- Disable: Plugin Manager → bundle/plugin toggle, or profile patch
  `- id: long-crusade` / `disabled: true`. Re-enable with `disabled: false`.
- Disable is not archive deletion. Active runs are paused by the lifecycle
  effect before tools/listeners are removed; the pending task can be resumed
  after re-enabling.
- Remove: `dsh plugin --profile <name> remove dsh-long-crusade` or Plugin
  Manager. The profile returns to its previous tool/command/context set because
  the row is removed as a whole. Archives remain under the data root.

Do not edit the profile's `package.json`/`cordis.patch.yml` by hand for routine
install/uninstall; the Plugin Manager/CLI own those files.

## Data root and retention

Default: `$DSH_HOME/long-crusade` (the patch uses `dshHomePath`). Override
`root` in the row config for a different plugin-owned directory.

Nothing is deleted automatically. Archives are plain files and can be copied
or backed up with normal filesystem tools. User-requested deletion is an
explicit filesystem operation on the task directory; the plugin never removes
historical archives on its own.

## Integrity checks

```powershell
node scripts/integrity.js --root "$env:DSH_HOME\long-crusade" --json
node scripts/integrity.js --root "$env:DSH_HOME\long-crusade" --task <taskId> --rebuild
```

or, in a session: `long_crusade_verify` / `/long-crusade verify [taskId]`.

Checks: record hash chain, commit coverage, record-level blobs, output blobs,
evidence/session-log blobs, and the inline `stream/frames` / `stream/end`
records. `--rebuild` rewrites only `index.json`.

Stream durability: each committed `stream/frames` batch is durable; the
`stream/end` summary reports `receivedFrames`, `committedFrames` and
`uncommittedFrames`. Frames still queued at a crash are intentionally not
claimed as durable and are visible as the gap between received and committed
after the next settled round or in the last committed stream records.

## Recovery from a crash

1. Start dsh again. The plugin opens task archives lazily.
2. Opening a task scans to the last valid commit. A partial or uncommitted tail
   is moved to `quarantine/` with a `recovery.jsonl` entry; the log is truncated
   back to the committed byte.
3. `long_crusade_status` / `long_crusade_resume` continue from the committed
   watermark. A round that was dispatched but never committed becomes
   `OUTCOME_UNKNOWN`; the next unit reconciles the real target state instead of
   repeating side effects.
4. If the task was paused by an unload, resume with the same Session
   (`--session-id` in headless). A blocked/error/limits task may be resumed
   directly (which reopens execute) or corrected first; a complete/cancelled
   task requires a new task.

## Common diagnostics

| Symptom | Cause / action |
|---|---|
| `UNCOMMITTED_TAIL` / `CORRUPTION_RECOVERED` from verify | A crash or external write touched the log. Inspect `quarantine/`; committed records remain usable. Restore from a backup if a committed blob is missing. |
| `BLOB_MISSING` | The referenced content-addressed file was deleted or moved. The task cannot be completed from that archive; restore the blob from a backup. |
| `PERSISTENCE_FAILED` | The terminal record could not be written (e.g. disk full/permission). No completion was published; free space/repair permissions and resume. |
| `NOT_A_TASK` | The directory has no committed `task/created` record. It is not a Long Crusade task. |
| Task is `limits` and resume does nothing | Explicit budget/deadline reached. Use `long_crusade_correct` with `max_work_units` (or `"none"`) / `deadline` (or `"none"`), `reopen: true`, then resume. |
| D0 is missing after a restart | The task phase is terminal (`complete`/`cancelled`) or the task belongs to another Session. D0 is restored only for the owning Session with an open/blocked/paused state. |

## Upgrade and compatibility

`engines.dsh` pins the exact runtime version `0.2.2-rc.5`. The package makes no
claim about a later Harness schema or service signature. To upgrade:

1. Install the new DSH version.
2. Re-read the changed public interfaces; do not infer compatibility from a
   successful boot.
3. Update `engines.dsh` and the peer/runtime checks deliberately.
4. Re-run `npm test`, the soak, the integrity tool, and a clean-profile
   headless run before replacing a working installation.

Archives are versioned (`schemaVersion`/record `v: 1`) and are not migrated
silently. A future incompatible record change must provide an explicit
migration/rebuild path.

## Headless example

```powershell
$sid = "session-..."   # reuse the owning Session for pause/correct/resume
dsh --profile <name> headless --json --session-id $sid `
  "Call long_crusade_start once with objective '...' and wait for the result."
```

- exit 0 only when the last turn ended `completed` and the tool result status is
  `complete`.
- exit 1 for blocked/limits/error/cancelled; inspect the `tool_result` JSON in
  the event stream and the archive path it names.
- A tool invocation is the headless entry; slash commands are not parsed by the
  one-shot runner.

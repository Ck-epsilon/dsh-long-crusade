# Verification evidence (selected raw results)

Environment: DSH 0.2.2-rc.5, Node 24.15.0, Windows 11, 2026-12-01.
Lab profiles in the user's DSH home: `lclab` (local checkout link),
`lctar` (packed tarball; removed after the uninstall probe).

## Unit suite

```
$ node --test --test-timeout=30000 test/archive.test.js test/engine.test.js test/state.test.js test/commands.test.js test/streams.test.js
...
ℹ tests 30
ℹ pass 30
ℹ fail 0
```

The suite covers: commit/reopen/verify, torn and uncommitted tail quarantine,
crash between data fsync and commit, corrupt committed record, CAS corruption,
payload/evidence blob verification, >256 units, explicit max, deadline abort,
cancel, pause/resume, contract correction, artifact mutation after verify,
bad protocol, OUTCOME_UNKNOWN on reload, index corruption rebuild, D0 projection,
Unicode/binary round-trip, storage failure, BigInt counter, evidence-revision
filtering, and command dispatch/error paths.

## No-cap soak

```
$ node scripts/soak.js --units 300
{
  "taskId": "task-bc0d2917-2b77-4902-9c41-116aa19e315f",
  "status": "complete",
  "units": 300,
  "executeCalls": 300,
  "verifyCalls": 300,
  "limit": null,
  "elapsedMs": 3368,
  "archive": { "...": "1802 records" }
}
```

## Real headless success (tasks use real `deepseek-official/deepseek-flash`)

Task `task-27358e3b-2aed-4a3c-a8c0-5d786a4a81b7`:

- objective: create `hello-long-crusade.txt` with `hello-crusade`, verify it.
- execute child Session `f5790c12-7ece-44a2-bab0-fab6ad069dfa` (92,108-byte log,
  36 events); verify child `f509de72-98f1-45bc-95a3-2f9ad425cb1d`
  (118,557 bytes, 40 events).
- result: `status=complete`, revision 1, unit 1, artifact hash
  `a4ebe605cced829a5a5db72c737807f898f4bd15ba9a38eb3c0e90db112a4a8f`,
  watermark `rec-182f25ab…`, exit 0.
- Output stream: `{"type":"tool_result",...}` carries the managed result;
  final turn `completed`; headless exit 0.

Latest post-fix task `task-940ffd49-4d8e-4c7d-8371-ee91ef6789fc`:
22 records, 11 commits, 6 verified blobs (parent start/terminal snapshots,
execute/verify output blobs, execute/verify child logs); status complete,
exit 0.

## Blocked and limits

- Impossible constraint (C2 required content to be both `ok` and `not-ok`):
  task `task-9a50a93d-374a-4508-b214-bdab6b9cc9a8` → `status=blocked`, two
  recorded gaps, verifier listed 3 attempted routes; JSON `tool_result` present;
  `turn_end.blocked`; exit 1.
- Corrected (remove C2) and real resumed in the same Session
  (`session-5f728e17…`) after raising the explicit budget; final status
  `complete`, revision 4, gaps `[]`, exit 0.
- Zero budget (`max_work_units="0"`): `status=limits`, reason
  `MAX_WORK_UNITS=0`, exit 1 (no unit started).
- Explicit `maxWorkUnits=1`: `status=limits`, exit 1 after one unit; resume
  without lifting the limit also stopped at the boundary.
- Live deadline run: explicit deadline already elapsed → `status=limits`,
  reason `DEADLINE`, exit 1, no unit started. Engine unit test covers an active
  deadline abort.

## D0 after restart

A zero-budget task left the Session non-terminal (`limits`). A second headless
invocation with `--session-id session-dd7ba7c8-3db7-4f3d-9b55-3eebd9612993`
was asked to quote the D0 context. It returned:

```
task id: task-fcba7a32-6dfa-4c70-ae3c-1207b920ff00
contract revision: 1
phase: limits
Next: the coordinator owns execution and verification; do not claim task
      completion yourself. A completion result is issued only after the verify
      round and artifact re-check pass.
```

This proves the named runtime-context contribution is restored from the
archive and re-projected on the adopted Session.

A subsequent probe after a contract correction quoted the **new** state:
revision 2, limits `5 (explicit)`, phase `execute`, gap `contract-2` — so the
context is re-evaluated from current state rather than replaying the prior
snapshot. Manual compaction was attempted with a temporary tool; it refused
while the agent was running (`manual compaction requires an idle agent with no
waking queued work`), so the compaction-specific half is recorded as partial.

## Live stream tee

`node --test test/streams.test.js`:

```
✔ streams: start/chunk/end frames are committed in order and summarized
✔ streams: a crash before the next commit preserves only the committed prefix
✔ streams: an invalid frame is counted, not silently executed
```

Real task `task-98733f26-1887-4558-87e5-d5aa61d004fe`:

```
stream/frames records=298 frames=3796
stream/end records=2
{"sessionId":"7c298504…","unit":"1","round":"execute","receivedFrames":1766,"committedFrames":1766,"invalidFrames":0,"uncommittedFrames":0}
{"sessionId":"0a82dea0…","unit":"1","round":"verify","receivedFrames":2030,"committedFrames":2030,"invalidFrames":0,"uncommittedFrames":0}
OK task-98733f26… records=622 commits=311 blobs=6 uncommittedBytes=0
```

Early-attach task `task-1e9e83b4-7826-42bf-8813-2cd24d68544b`:

```
frames=3262 batches=273 ends=2
{"sessionId":"1f5d663e…","round":"execute","receivedFrames":1681,"committedFrames":1681,"invalidFrames":0,"uncommittedFrames":0}
{"sessionId":"c803379b…","round":"verify","receivedFrames":1581,"committedFrames":1581,"invalidFrames":0,"uncommittedFrames":0}
attempts: execute indices [114,394,224,941] + start/end (2 each) = 1681
          verify  indices [319,1258]        + start/end (2 each) = 1581
```

The tee is attached on `subagent/start`; the indices prove every attempt's
`start + chunks + end` was captured, not just the settlement log.

## Logged-in browser (AuraBridge MCP)

A config-only MCP bundle mounted the host AuraBridge server in lab profile
`lclab` as `mcp__aura_bridge__*`. Managed task
`task-a132d5f7-ac44-4ffe-8ad1-f2930ab5e9a4` completed with artifact
`browser-evidence.json` (7,030 bytes, SHA-256
`9972ba489adc8fa6a8f3f8da2c14b7b03925cbab1902eff85ee72cb3ec49b536`):

- bridge connected, `access=readwrite`, lane `cdp (trusted input)`, power mode;
- GitHub signed-in state verified read-only from the account navigation
  (`signedIn=true`, no username stored); no GitHub write action;
- local page button clicked through the real trusted-input lane:
  `via=cdp`, `input_delivered=true`, `on_target=true`, `target_listeners=1`,
  status `ready → clicked:1` matched in 2 ms and read back;
- only the 3 task-owned tabs were closed; pre-existing tabs were 0 and untouched;
  temporary loopback server stopped; Chrome returned to its initial windowless
  state; `externalWrites=0`;
- the bridge refused `file://` for snapshot/click; the worker served the
  byte-identical file over `http://127.0.0.1:8731` (514 bytes, same SHA-256) and
  recorded the refusal and substitution rather than hiding it.

## Archive integrity

```
$ node scripts/integrity.js --root C:\Users\cxk\.dsh\long-crusade --task task-9a50a93d-... --rebuild
OK   task-9a50a93d-374a-4508-b214-bdab6b9cc9a8 records=60 commits=30 blobs=12 uncommittedBytes=0

$ node scripts/integrity.js --root C:\Users\cxk\.dsh\long-crusade --task task-940ffd49-...
OK   task-940ffd49-4d8e-4c7d-8371-ee91ef6789fc records=22 commits=11 blobs=6 uncommittedBytes=0
```

## Clean profile install

### Public GitHub route (other users)

```
$ dsh --profile lcgit --from-default-profile headless --dump-config   # fresh profile
$ dsh plugin --profile lcgit add https://github.com/Ck-epsilon/dsh-long-crusade
+ dsh-long-crusade github:Ck-epsilon/dsh-long-crusade
$ dsh --profile lcgit headless --help   # debug: 9 tools, command, D0 registered
$ dsh --profile lcgit headless --json ... "Create git-install.txt ..."
{"status":"complete","taskId":"task-4b941bd5-dc00-421d-a5a4-977c482f9574"}
stream/end: execute 3155/3155, verify 3485/3485, uncommitted 0; total 6,640 frames
```

This is the equivalent of the **Plugins → Add plugin → GitHub address** path:
the profile dependency is `github:Ck-epsilon/dsh-long-crusade`, not a local
checkout link, and the installed package version is 0.1.1.

### Local tarball route

```
$ dsh --profile lctar --from-default-profile headless --dump-config   # fresh profile
$ dsh plugin --profile lctar add ...\dist\dsh-long-crusade-0.1.1.tgz
+ dsh-long-crusade file:...\dsh-long-crusade-0.1.1.tgz
$ dsh --profile lctar headless --json --permission-mode danger-full-access "Call long_crusade_start ... max_work_units '0'"
tool_result: status limits, taskId task-1842a15a-c380-4993-a536-e41ab50014ef, exit 1 (bounds probe)
$ dsh plugin --profile lctar remove dsh-long-crusade
- dsh-long-crusade ...
$ (dump-config | Select-String long-crusade).Count
0
```

The same install path was exercised for `lclab` from the checkout, with nine
tools, the command row and the D0 context registered (debug trace:
`registered 9 tool registrations`, `command registered`,
`D0 context registered`).

## Host-side anomaly

The first successful run's parent Session file
(`session-57eb8027…/session.v4.jsonl.zstd`) was later observed as 0 bytes.
The task archive for that run holds the parent-session snapshots at start and
terminal (55,583 and 56,067 bytes) and verifies cleanly. The cause was not
established; it is recorded in `docs/ACCEPTANCE.md` and is the reason the
product keeps its own lossless copy instead of treating the host log as the
only record.

/**
 * Prompts handed to caller-owned managed workers. The prompt is a work order,
 * not a copy of the archive: it carries the current contract revision, the
 * relevant artifact/evidence slice, and the declared output protocol.
 */
import { effectiveConstraints, latestArtifacts } from '../core/state.js'

const MAX_PROMPT_CHARS = 18000

function clip(text, max) {
  const value = String(text ?? '')
  return value.length <= max ? value : `${value.slice(0, max - 1)}…`
}

function constraintLines(context) {
  if (context.constraints.length === 0) return '(none declared)'
  return context.constraints.map(constraint => `- ${constraint.id}: ${constraint.text}`).join('\n')
}

function artifactLines(context) {
  if (context.artifacts.length === 0) return '(no artifact recorded yet)'
  return context.artifacts.map(artifact => [
    `- ${artifact.id}@${artifact.version} sha256:${artifact.hash}`,
    artifact.path ? `  path: ${artifact.path}` : '  path: (not a file artifact)',
  ].join('\n')).join('\n')
}

function gapLines(context) {
  if (context.gaps.length === 0) return '(none)'
  return context.gaps.map(gap => `- ${gap.id}: ${gap.text}`).join('\n')
}

function capabilityLines(context) {
  const capabilities = context.capabilities
  if (capabilities === null || capabilities === undefined) return '(capability snapshot unavailable; discover with the skill and tool catalog)'
  const lines = [`- skills discovery: ${capabilities.skillsComplete ? 'complete' : 'incomplete or disconnected'}`]
  if (Array.isArray(capabilities.skills) && capabilities.skills.length > 0) {
    lines.push(`- discovered skills: ${capabilities.skills.slice(0, 40).map(skill => skill.name).join(', ')}`)
  } else {
    lines.push('- discovered skills: none in the current catalog; absence is not proof that no capability exists')
  }
  if (capabilities.mcpServers !== undefined) lines.push(`- MCP servers visible: ${capabilities.mcpServers}`)
  lines.push('- tools and MCP servers may still apply; inspect the tool catalog and use what is applicable.')
  return lines.join('\n')
}

const PROTOCOL_EXAMPLE = `{
  "protocol": "long-crusade/1",
  "round": "execute",
  "summary": "one-paragraph factual summary",
  "artifacts": [{"id": "artifact-id", "path": "absolute path", "hash": "optional sha256"}],
  "facts": [{"id": "F1", "text": "a fact established by actual execution"}],
  "evidence": [{"id": "E1", "kind": "test|tool|inspection|file", "claim": "what this proves", "result": "observed result", "details": "command / output / version"}],
  "verdict": "fail",
  "acceptanceMet": false,
  "gaps": [{"id": "G1", "text": "what is still missing", "severity": "blocking"}],
  "checkedArtifacts": [],
  "blocked": false,
  "blockReason": "",
  "attemptedRoutes": []
}`

const PROTOCOL_RULES = `OUTPUT PROTOCOL — required
Call the \`structured_output\` tool exactly once with an object of this shape (the declared schema is authoritative). If that tool is unavailable, end your final message with exactly one fenced \`\`\`json block containing the same object. Do not put anything else in the structured value.
Example:
${PROTOCOL_EXAMPLE}
For an execute round: report the artifacts you actually produced/changed (absolute paths inside the declared scopes), facts, evidence, and any gaps. verdict/acceptanceMet are ignored for execute.
For a verify round: checkedArtifacts MUST list every current artifact id/version/hash you inspected; verdict is "pass" only when acceptanceMet is true and gaps is empty. Report a blocked result only when at least two distinct attempted routes failed and attemptedRoutes lists them.`

function taskHeader(context, workspaceRoot, route) {
  return `You are a managed worker in DeepSeek Harness, executing one round of a long-running managed task.
The coordinator owns task lifecycle, persistence, verification and completion. You own solving the current work unit.
- task: ${context.taskId}
- contract revision: ${context.contractRevision}
- unit: ${context.unit} · round: ${context.round}
- workspace: ${workspaceRoot}
- frozen model route: ${route?.provider ?? 'inherited'}/${route?.model ?? 'inherited'}${route?.reasoningEffort ? ` (effort ${route.reasoningEffort})` : ''}
- archive watermark: ${context.archive.watermark?.id ?? 'none'}

Do not call long_crusade_start, long_crusade_resume, long_crusade_pause, long_crusade_cancel, or long_crusade_correct from a worker. Do not claim the whole task complete. Do not bypass host permissions, sandbox rules, or approval decisions. If a tool or capability is unavailable, record the exact failure as evidence rather than inventing success.`
}

export function buildExecutePrompt(context, { workspaceRoot, route }) {
  const lines = [
    taskHeader(context, workspaceRoot, route),
    '',
    'OBJECTIVE',
    context.objective,
    '',
    'IMMUTABLE CONSTRAINTS',
    constraintLines(context),
    '',
    'ARTIFACT SCOPES (write only here unless the objective requires a new file inside the workspace)',
    context.artifactScopes.length === 0 ? '(none declared; prefer files inside the workspace)' : context.artifactScopes.map(scope => `- ${scope.path}`).join('\n'),
    '',
    'CURRENT ARTIFACTS',
    artifactLines(context),
    '',
    'OPEN GAPS FROM THE LAST VERIFY ROUND',
    gapLines(context),
    '',
    'LAST UNIT',
    context.lastUnit === null ? '(none)' : JSON.stringify(context.lastUnit, null, 2),
    '',
    'CAPABILITY DISCOVERY',
    capabilityLines(context),
    '',
    'METHOD',
    '1. Inspect the current state before changing anything; use the latest artifact versions above.',
    '2. Execute the smallest sufficient change or investigation for this unit. Use native tools, skills, MCP tools, browser control, and scripts where they apply.',
    '3. Bind evidence to actual execution: command, output, file version/hash, session id, or page state. Never report a test you did not run.',
    '4. If a previous route failed, change the approach or record why it is not feasible. Do not repeat an identical failing action without new evidence.',
    '5. If this unit cannot progress because a real external decision or capability is missing, report precise gaps and attempted routes; do not pretend completion.',
    context.stall ? '6. STALL SIGNAL: the last rounds produced no progress under the same key. Change strategy, reduce the problem, or produce evidence that the remaining routes are infeasible.' : '',
  ]
  // The protocol is never clipped: a bounded body plus the full output contract.
  const budget = Math.max(4000, MAX_PROMPT_CHARS - PROTOCOL_RULES.length - 2)
  return `${clip(lines.join('\n'), budget)}\n\n${PROTOCOL_RULES}`
}

export function buildVerifyPrompt(context, { workspaceRoot, route }) {
  const lines = [
    taskHeader(context, workspaceRoot, route),
    '',
    'YOU ARE THE INDEPENDENT VERIFIER. Do not trust the execute worker summary or its self-report. Inspect the actual state with your own tools.',
    '',
    'OBJECTIVE (the user acceptance target)',
    context.objective,
    '',
    'IMMUTABLE CONSTRAINTS',
    constraintLines(context),
    '',
    'CURRENT ARTIFACT VERSIONS (the only valid evidence target)',
    artifactLines(context),
    '',
    'OPEN GAPS',
    gapLines(context),
    '',
    'EXECUTE ROUND BEING VERIFIED',
    JSON.stringify(context.lastUnit, null, 2),
    '',
    'COVERAGE VIEW',
    JSON.stringify(context.coverage ?? {}, null, 2),
    '',
    'VERIFY CHECKLIST',
    '1. Map every objective requirement and every immutable constraint to concrete evidence from the current artifact versions.',
    '2. Look for counterexamples, scope drift, missing requirements, unverified public-delivery claims, and stale versions.',
    '3. Re-read the declared artifact paths and verify the actual content; do not accept a hash or a summary on faith.',
    '4. If the work is incomplete, return verdict "fail" and specific blocking gaps; the coordinator will run another unit.',
    '5. If all relevant routes are genuinely infeasible, return blocked=true with blockReason and attemptedRoutes (at least two distinct routes).',
    '6. Do not modify artifacts in this round; a change after verification invalidates the evidence.',
    '',
    'For this round set "round": "verify". checkedArtifacts must cover every current artifact above.',
  ]
  const budget = Math.max(4000, MAX_PROMPT_CHARS - PROTOCOL_RULES.length - 2)
  return `${clip(lines.join('\n'), budget)}\n\n${PROTOCOL_RULES}`
}

/** Helper used by the tool renderer: stable JSON with bounded text. */
export function compactJson(value, maxChars = 7600) {
  let text
  try { text = JSON.stringify(value, null, 2) } catch { text = String(value) }
  if (text.length <= maxChars) return text
  return `${text.slice(0, maxChars - 1)}…`
}

export { effectiveConstraints, latestArtifacts }

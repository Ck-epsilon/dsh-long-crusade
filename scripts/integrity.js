#!/usr/bin/env node
/**
 * Integrity checker for one or every Long Crusade task archive.
 * Usage:
 *   node scripts/integrity.js [--root <dataRoot>] [--task <taskId>] [--rebuild] [--json]
 * Exit 0 only when every selected task verifies.
 */
import { homedir } from 'node:os'
import { isAbsolute, join, resolve } from 'node:path'
import { TaskArchive, listTaskIds } from '../src/core/archive.js'
import { foldRecords } from '../src/core/state.js'

function parseArgs(argv) {
  const out = { root: undefined, task: undefined, rebuild: false, json: false }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--root') out.root = argv[++i]
    else if (arg === '--task') out.task = argv[++i]
    else if (arg === '--rebuild') out.rebuild = true
    else if (arg === '--json') out.json = true
    else if (arg === '--help' || arg === '-h') out.help = true
    else throw new Error(`unknown argument: ${arg}`)
  }
  return out
}

function defaultRoot() {
  const home = process.env.DSH_HOME?.trim()
  return join(home !== undefined && home !== '' ? resolve(home) : join(homedir(), '.dsh'), 'long-crusade')
}

const args = parseArgs(process.argv.slice(2))
if (args.help) {
  console.log('usage: node scripts/integrity.js [--root <dataRoot>] [--task <taskId>] [--rebuild] [--json]')
  process.exit(0)
}
const dataRoot = args.root === undefined ? defaultRoot() : (isAbsolute(args.root) ? args.root : resolve(args.root))
const taskIds = args.task === undefined ? await listTaskIds(dataRoot) : [args.task]
const reports = []
let failed = false
for (const taskId of taskIds) {
  const dir = join(dataRoot, 'tasks', taskId)
  try {
    const archive = await TaskArchive.open({ dir, taskId, mode: 'read' })
    try {
      const report = await archive.verify({ blobs: true })
      if (args.rebuild) {
        const state = foldRecords(taskId, archive.records)
        await archive.writeIndex({
          schemaVersion: 1,
          taskId,
          phase: state.phase,
          contractRevision: state.contract.revision,
          unitSequence: state.unitSequence,
          watermark: state.watermark,
          records: state.recordCount,
          generatedAt: new Date().toISOString(),
          rebuiltAt: new Date().toISOString(),
        }, { allowReadOnly: true })
        report.indexRebuilt = true
      }
      reports.push(report)
      if (!report.ok || (report.warnings?.length ?? 0) > 0 || (report.uncommittedBytes ?? 0) > 0) failed = true
    } finally {
      await archive.close()
    }
  } catch (error) {
    failed = true
    reports.push({ taskId, ok: false, errors: [{ code: 'ARCHIVE_OPEN', message: error?.message ?? String(error) }] })
  }
}
if (args.json) {
  console.log(JSON.stringify({ dataRoot, reports }, null, 2))
} else {
  for (const report of reports) {
    const healthy = report.ok && (report.warnings?.length ?? 0) === 0 && (report.uncommittedBytes ?? 0) === 0
    console.log(`${healthy ? 'OK  ' : 'FAIL'} ${report.taskId} records=${report.records} commits=${report.commits} blobs=${report.blobsChecked} uncommittedBytes=${report.uncommittedBytes}`)
    for (const error of report.errors ?? []) console.log(`     ${error.code}: ${error.message ?? JSON.stringify(error)}`)
    for (const warning of report.warnings ?? []) console.log(`     WARN ${warning.code}: ${warning.message ?? JSON.stringify(warning)}`)
  }
}
process.exit(failed ? 1 : 0)

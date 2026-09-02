import { strict as assert } from 'node:assert'
import { formatStructuredProgressLabel } from '../src/pages/runProgress.ts'
import { formatRunLogLine, selectJobLogEntries } from '../src/pages/runLogs.ts'

const running = formatStructuredProgressLabel({
  schema_version: 'run_progress.v1',
  substep_current: 3,
  substep_total: 9,
  unit: 'page',
  unit_current: 4,
  unit_total: 44,
  rows_current: 4096,
  rows_total: 43200,
  subject: 'BTCUSDT',
  status: 'running',
  message: 'Downloading execution data',
}, 'zh-Hant')
assert.equal(running, '步驟 3/9 · 頁 4/44 · rows 4096/43200 · BTCUSDT · Downloading execution data')

const failed = formatStructuredProgressLabel({
  schema_version: 'run_progress.v1',
  substep_current: 7,
  substep_total: 9,
  status: 'failed',
  substep: 'bundle_reference_evidence_validation',
  failure_substep: 'bundle_reference_evidence_validation',
  last_successful_substep: 'bundle_validate',
  message: 'reference benchmark_btcusdt session/availability evidence is invalid',
}, 'zh-Hant')
assert.equal(failed, '步驟 7/9 · 失敗步驟 bundle_reference_evidence_validation；最後完成 bundle_validate · reference benchmark_btcusdt session/availability evidence is invalid')

assert.equal(formatStructuredProgressLabel({ schema_version: 'old' }, 'zh-Hant'), null)

assert.equal(formatRunLogLine({
  schema_version: 'run_log_event.v1',
  timestamp_utc: '2026-08-23T18:20:01Z',
  stage: 'dataloader',
  message: 'Downloading execution_1m',
}, 'zh-Hant', 'Asia/Taipei'), '[02:20:01] [資料載入] Downloading execution_1m')

assert.equal(
  formatRunLogLine('[dataloader] Historical string log', 'zh-Hant', 'Asia/Taipei'),
  '[資料載入] Historical string log',
)

const firstJob = {
  job_id: 'job-a',
  log_events: [
    { schema_version: 'run_log_event.v1', timestamp_utc: '2026-08-23T18:20:01Z', stage: 'dataloader', message: 'A only' },
  ],
  logs: ['legacy A'],
}
const secondJob = {
  job_id: 'job-b',
  log_events: [
    { schema_version: 'run_log_event.v1', timestamp_utc: '2026-08-23T18:20:02Z', stage: 'backtester', message: 'B only' },
  ],
  logs: ['legacy B'],
}
assert.deepEqual(selectJobLogEntries(firstJob, 4), firstJob.log_events)
assert.deepEqual(selectJobLogEntries(secondJob, 4), secondJob.log_events)
assert.equal(JSON.stringify(selectJobLogEntries(firstJob, 4)).includes('B only'), false)

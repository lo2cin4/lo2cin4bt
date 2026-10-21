import { strict as assert } from 'node:assert'
import {
  derivePositionDecisionRules,
  eventTimeLabel,
  formatRatePercent,
  removePositionStateDefaultWeight,
} from '../src/strategyPresentation.ts'

const summary = {
  timezone: 'UTC',
  frequency_label: '1 day',
  entry_rule: '',
  exit_rule: 'after 1 bars ->',
  logic_steps: [
    { kind: 'Indicator', detail: 'op: indicator.sma; source: close; period: 50' },
    { kind: 'Indicator', detail: 'op: math.subtract; source: close; right source: sma 50' },
    { kind: 'Signal', detail: 'kind: long short flat; field: close minus sma 50; positive: long; negative: short; zero: flat; missing: no action; same target policy: hold until change' },
    { kind: 'Action', detail: 'signal: position_decision; execution timing: 1 bar after signal at open; action: apply position decision' },
  ],
}

assert.equal(eventTimeLabel(summary, true, 'zh-Hant'), '時間 (UTC)')
assert.equal(eventTimeLabel({ timezone: 'America/New_York' }, true, 'en'), 'Time (America/New_York)')
assert.equal(eventTimeLabel({}, true, 'zh-Hant'), '事件時間')
assert.equal(eventTimeLabel(summary, false, 'en'), 'Time')

assert.equal(formatRatePercent(0.0015), '0.15%')
assert.equal(formatRatePercent(0.001), '0.10%')
assert.equal(formatRatePercent(0), '0.00%')
assert.equal(formatRatePercent(null), '-')

assert.deepEqual(derivePositionDecisionRules(summary, 'zh-Hant'), {
  entry_rule: '收盤價高於 SMA50 做多；低於 SMA50 做空；相等時空倉。',
  exit_rule: '訊號狀態改變時，於下一根 K 線開市調整或平倉。',
})
assert.equal(derivePositionDecisionRules({ ...summary, logic_steps: [] }, 'en'), null)
assert.equal(
  removePositionStateDefaultWeight('method: position state; long weight: 1.0; short weight: -1.0; flat weight: 0.0; target weight: 1.0'),
  'method: position state; long weight: 1.0; short weight: -1.0; flat weight: 0.0',
)
assert.equal(removePositionStateDefaultWeight('method: fixed weights; target weight: 1.0'), 'method: fixed weights; target weight: 1.0')

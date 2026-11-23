import { strict as assert } from 'node:assert'
import {
  eventTimeLabel,
  formatRatePercent,
  removePositionStateDefaultWeight,
} from '../src/strategyPresentation.ts'

const summary = {
  timezone: 'UTC',
  frequency_label: '1 day',
}

assert.equal(eventTimeLabel(summary, true, 'zh-Hant'), '時間 (UTC)')
assert.equal(eventTimeLabel({ timezone: 'America/New_York' }, true, 'en'), 'Time (America/New_York)')
assert.equal(eventTimeLabel({}, true, 'zh-Hant'), '事件時間')
assert.equal(eventTimeLabel(summary, false, 'en'), 'Time')

assert.equal(formatRatePercent(0.0015), '0.15%')
assert.equal(formatRatePercent(0.001), '0.10%')
assert.equal(formatRatePercent(0), '0.00%')
assert.equal(formatRatePercent(null), '-')

assert.equal(
  removePositionStateDefaultWeight('method: position state; long weight: 1.0; short weight: -1.0; flat weight: 0.0; target weight: 1.0'),
  'method: position state; long weight: 1.0; short weight: -1.0; flat weight: 0.0',
)
assert.equal(removePositionStateDefaultWeight('method: fixed weights; target weight: 1.0'), 'method: fixed weights; target weight: 1.0')

import { strict as assert } from 'node:assert'
import { readFileSync } from 'node:fs'
import { api } from '../src/api.ts'

const pageSource = readFileSync(
  new URL('../src/pages/BacktestsPage.tsx', import.meta.url),
  'utf8',
)

assert.equal(pageSource.includes('profile=full'), false)
assert.equal(pageSource.includes('fullDetailQuery'), false)
assert.ok(pageSource.includes('api.backtestDetailSection'))
assert.ok(pageSource.includes("queryKey: ['backtest-detail-section', runId, backtestId"))
assert.ok(pageSource.includes('queryFn: ({ signal })'))
assert.ok(pageSource.includes('gcTime: 0'))
assert.equal(pageSource.includes('DetailRecordsTable'), false)
assert.equal(pageSource.includes('DetailSectionPager'), false)
assert.ok(pageSource.includes('detail.allocation_timeline?.rows'))
assert.ok(pageSource.includes('allocationByTimeAsset.get('))
assert.equal(pageSource.includes('holdingsRows.find('), false)
for (const section of ['portfolio_context', 'effective_rebalance', 'asset_contribution']) {
  assert.ok(pageSource.includes(`captureId="${section}"`))
}

assert.equal(
  api.backtestRawUrl('run-a', 'candidate-a'),
  '/api/app/backtests/run-a/candidate-a/export.raw',
)

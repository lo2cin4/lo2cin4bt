import { strict as assert } from 'node:assert'
import { readFileSync } from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'
import * as metricsSeriesDelivery from '../src/metricsSeriesDelivery.ts'

const apiSource = readFileSync(
  new URL('../src/api.ts', import.meta.url),
  'utf8',
)
const apiContext = {
  exports: {} as Record<string, any>,
  require: (name: string) => {
    if (name === './metricsSeriesDelivery') return metricsSeriesDelivery
    throw new Error(`unexpected dependency: ${name}`)
  },
}
vm.runInNewContext(
  ts.transpileModule(apiSource, {
    compilerOptions: {
      module: ts.ModuleKind.CommonJS,
      target: ts.ScriptTarget.ES2020,
    },
  }).outputText,
  apiContext,
)
const { api } = apiContext.exports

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

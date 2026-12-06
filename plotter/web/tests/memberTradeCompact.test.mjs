import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {test} from 'node:test'
import vm from 'node:vm'
import ts from 'typescript'

const read = path => readFileSync(new URL('../src/' + path, import.meta.url), 'utf8')

test('visible metrics require a finite number in at least one loaded candidate', () => {
  const {outputText} = ts.transpileModule(read('pages/metricsOverviewTableLogic.ts'), {
    compilerOptions: {module: ts.ModuleKind.CommonJS},
  })
  const context = {exports: {}}
  vm.runInNewContext(outputText, context)
  const {metricHasFiniteValue} = context.exports
  const unavailable = [{}, {alpha: null}, {alpha: '0'}, {alpha: NaN}, {alpha: Infinity}]
  assert.equal(metricHasFiniteValue(unavailable, 'alpha'), false)
  assert.equal(metricHasFiniteValue([...unavailable, {alpha: 0}], 'alpha'), true)
  assert.equal(metricHasFiniteValue([{beta: -0.4}], 'beta'), true)
  assert.equal(metricHasFiniteValue([{alpha: 1}], 'beta'), false)
  const overview = read('pages/MetricsOverviewPage.tsx')
  assert.match(overview, /ADVANCED_KPIS\.filter\(\(\[, key\]\) => metricHasFiniteValue\(rows, key\)\)/)
  assert.match(overview, /\['Alpha', 'alpha'\], \['Beta', 'beta'\][\s\S]*metricHasFiniteValue\(rows\.length/)
})

test('member trade summaries keep one full-width KPI group and reserve the mean chart for research', () => {
  const trade = read('components/PerpetualBacktestDetail.tsx')
  const css = read('memberEmbed.css')
  assert.match(trade, /renderStats=\{memberEmbed \? returnStats => <div className="member-trade-kpis"[\s\S]*?\{amountStats\}\{returnStats\}\{streakStats\}/)
  assert.match(trade, /!memberEmbed && <div[^\n]*data-chart="mean-realized-pnl"/)
  assert.match(css, /\.member-trade-kpis\s*\{\s*grid-column: 1 \/ -1;[\s\S]*?repeat\(4, minmax\(0, 1fr\)\)/)
  assert.match(css, /\.member-trade-kpis\s*\{ grid-template-columns: repeat\(2, minmax\(0, 1fr\)\)/)
})

test('member embed skips the cash and perpetual ledger trees and the perpetual detail request', () => {
  const trade = read('components/PerpetualBacktestDetail.tsx')
  assert.match(trade, /ledger: memberEmbed \? null : <details[^\n]*data-testid="perpetual-account-records"/)
  assert.match(trade, /api\.perpetualDetailPage\(runId, candidateId, section[\s\S]*?enabled:!memberEmbed/)
  const backtests = read('pages/BacktestsPage.tsx')
  assert.match(backtests, /records=\{!memberEmbed && <CashAccountRecords/)
  assert.match(backtests, /data-testid="cash-account-records"/)
})

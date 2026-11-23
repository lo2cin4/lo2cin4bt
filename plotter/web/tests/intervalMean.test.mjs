import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'
import ts from 'typescript'

const source = readFileSync(new URL('../src/pages/BacktestsPage.tsx', import.meta.url), 'utf8')
const excerpt = source.slice(source.indexOf('function isClosedTradeRow'), source.indexOf('type TradeOutcomeSummary'))
const context = {asNumber: value => typeof value === 'number' && Number.isFinite(value) ? value : null}
vm.runInNewContext(ts.transpile(excerpt, {module: ts.ModuleKind.None}) + '; this.build = buildTradeOutcomeSummary', context)
const summary = {available:true, closed_trade_count:223, profitable_trade_count:52, losing_trade_count:170, breakeven_trade_count:1, average_win:0.1, average_loss:-0.02}
test('full 223 interval summary is used despite a 50 row page', () => {
  const outcome = context.build(Array.from({length:50}, () => ({trade_return: 0.8})), summary, 223)
  assert.ok(Math.abs(outcome.intervalMean - (52 * 0.1 - 170 * 0.02) / 223) < 1e-12)
})
test('missing required average stays unavailable, empty side needs no average', () => {
  assert.equal(context.build([], {...summary, average_loss:null}, 223).intervalMean, null)
  assert.equal(context.build([], {available:true, closed_trade_count:3, profitable_trade_count:0, losing_trade_count:0, breakeven_trade_count:3}, 3).intervalMean, 0)
  assert.equal(context.build([], {...summary, closed_trade_count:224}, 224).intervalMean, null)
})

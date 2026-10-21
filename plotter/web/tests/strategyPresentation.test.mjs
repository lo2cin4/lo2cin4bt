import assert from 'node:assert/strict'
import test from 'node:test'
import * as presentation from '../src/strategyPresentation.ts'

test('saved arbitrary decisions translate without inferring an indicator strategy', () => {
  const translate = presentation.localizeExecutionSummary
  assert.equal(typeof translate, 'function')
  assert.equal(translate('entry_rule', 'custom_signal > 0: long; custom_signal < 0: short', 'zh-Hant'),
    'custom_signal > 0：做多； custom_signal < 0：做空')
  assert.equal(translate('exit_rule', 'custom_signal = 0: keep current position; missing: keep current position; hold current filled position until target changes', 'zh-Hant'),
    'custom_signal = 0：保持現有持倉； 缺少訊號：保持現有持倉； 目標改變前保持實際已成交的持倉')
  assert.equal(translate('entry_rule', 'SMA close crosses up', 'zh-Hant'), 'SMA close crosses up')
  assert.equal(translate('entry_rule', 'anything', 'en'), 'anything')
})

test('execution and costs retain exact fee atoms and the availability boundary', () => {
  const translate = presentation.localizeExecutionSummary
  assert.equal(typeof translate, 'function')
  assert.equal(translate('execution_label', 'first open strictly after decision availability; IOC market', 'zh-Hant'),
    '訊號已可用之後的首個開盤；即時成交，未成交部分取消')
  assert.equal(translate('cost_label', 'fee 10 bps; fixed fee 9007199254740993 money atoms; slippage 5 bps; funding from recorded events', 'zh-Hant'),
    '手續費 10 基點； 固定手續費 9007199254740993 金額最小單位； 滑價 5 基點； 資金費按歷史紀錄計算')
})


test('saved rules preserve both operands and complete calendar conditions', () => {
  const value=presentation.savedStrategySummaryValue
  const cross={entry_rule:'short crosses above',logic_steps:[{kind:'Signal',label:'entry',detail:'field: short; op: crosses above; right field: long'}]}
  assert.equal(value(cross,'entry_rule','zh-Hant'),'short 向上穿越 long')
  const calendar={entry_rule:'calendar.nth weekday of month',logic_steps:[{kind:'Signal',label:'entry',detail:'op: calendar.nth weekday of month; months: 1, 2; ordinal: parameter week; weekday: monday'},{kind:'Signal',label:'exit',detail:'op: session.same session close'}]}
  assert.equal(value(calendar,'entry_rule','zh-Hant'),'每月按序位（參數 week）與星期（星期一）選定交易日；月份：1, 2')
  assert.equal(value(calendar,'exit_rule','zh-Hant'),'同一交易時段收盤出場')
})

test('parameter hold and scheduled actions remain explicit without None or invented values', () => {
  const summary={execution_label:'timeline',exit_rule:'after None bars ->',logic_steps:[
    {kind:'Action',detail:'signal: rebalance; execution timing: current session open (pre-scheduled initialization or rebalance); action: set target weights; weights: ASSET 0%'},
    {kind:'Action',detail:'signal: entry; execution timing: hold_bars bars after signal at close; action: set target weights; weights: ASSET 0%'}]}
  assert.equal(presentation.savedStrategySummaryValue(summary,'exit_rule','zh-Hant'),'套用目標權重：訊號後第 hold_bars 根 K 線收盤；權重：ASSET 0%')
  const execution=presentation.savedStrategySummaryValue(summary,'execution_label','zh-Hant')
  assert.ok(execution.includes('當期交易時段開盤（預先排定）'))
  assert.ok(execution.includes('hold_bars'))
  assert.ok(!execution.includes('None'))
  assert.equal(presentation.savedStrategySummaryValue({exit_rule:'after None bars ->'},'exit_rule','zh-Hant'),'保存步驟未提供完整規則')
})

test('saved close-confirmed execution has a human readable price basis', () => {
  const summary={execution_label:'signal_close_for_next_bar',logic_steps:[{kind:'Execution',detail:'timing: signal close for next bar; price: next open'}]}
  assert.equal(presentation.savedStrategySummaryValue(summary,'execution_label','zh-Hant'),'訊號於收盤確認，下一根 K 線執行；價格：下一根 K 線開盤價')
})


test('same-run overview steps supplement an empty candidate summary without losing candidate fields', () => {
  const detail={entry_rule:'drop > None',exit_rule:'Replaced or resized at next rebalance',logic_steps:[],params:{hold_bars:20},display_label:'selected candidate'}
  const overview={entry_rule:'drop gt parameter threshold',exit_rule:'after hold_bars bars ->',logic_steps:[
    {kind:'Signal',label:'entry',detail:'field: drop; op: gt; value: parameter threshold'},
    {kind:'Action',label:'timer',detail:'signal: entry; execution timing: hold_bars bars after signal at close; action: set target weights; weights: ASSET 0%'}]}
  const merged=presentation.supplementStrategyRuleEvidence(detail,overview)
  assert.deepEqual(merged.params,{hold_bars:20})
  assert.equal(merged.display_label,'selected candidate')
  assert.equal(presentation.savedStrategySummaryValue(merged,'entry_rule','zh-Hant'),'drop 大於 參數 threshold')
  assert.ok(presentation.savedStrategySummaryValue(merged,'exit_rule','zh-Hant').includes('hold_bars'))
  assert.equal(detail.logic_steps.length,0)
})

test('incomplete matching rules are filled while complete candidate operands remain authoritative', () => {
  const overview={logic_steps:[{kind:'Signal',label:'entry',detail:'field: short; op: crosses above; right field: long'},{kind:'Signal',label:'exit',detail:'field: short; op: crosses below; right field: long'}]}
  const detail={logic_steps:[{kind:'Signal',label:'entry',detail:'field: short; op: crosses above'},{kind:'Signal',label:'exit',detail:'field: resolved_short; op: crosses below; right field: resolved_long'}]}
  const merged=presentation.supplementStrategyRuleEvidence(detail,overview)
  assert.equal(presentation.savedStrategySummaryValue(merged,'entry_rule','zh-Hant'),'short 向上穿越 long')
  assert.equal(presentation.savedStrategySummaryValue(merged,'exit_rule','zh-Hant'),'resolved_short 向下穿越 resolved_long')
})

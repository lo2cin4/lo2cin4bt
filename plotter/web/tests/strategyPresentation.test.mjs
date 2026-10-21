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

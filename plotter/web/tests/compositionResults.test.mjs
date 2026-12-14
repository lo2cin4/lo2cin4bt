import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs from 'node:fs'
import vm from 'node:vm'
import { createHash } from 'node:crypto'
import React from 'react'
import * as jsx from 'react/jsx-runtime'
import { renderToStaticMarkup } from 'react-dom/server'
import ts from 'typescript'

const panelCode = ts.transpileModule(fs.readFileSync(new URL('../src/pages/CompositionCorrelationMatrix.tsx', import.meta.url), 'utf8'), {
  compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
}).outputText

function loadMatrix(react = React, language = 'en') {
  const dependencies = {
    react, 'react/jsx-runtime': jsx,
    './CompositionControls': { useCompositionCopy: () => (zh, en) => language === 'en' ? en : zh },
    '../components/SectionCard': { SectionCard: ({ title, subtitle, children }) => React.createElement('section', {}, title, subtitle, children) },
  }
  const exports = {}
  vm.runInNewContext(panelCode, { exports, require: key => dependencies[key] })
  return exports
}

const sources = ['Alpha', 'Beta', 'Flat'].map((label, i) => ({ label, identity: { run_id: 'run-' + i, candidate_id: 'candidate-' + i } }))
const matrix = {
  schema_version: 'composition_correlation_matrix.v1',
  pearson: [[1, 0.4375, null], [0.4375, 1, null], [null, null, null]],
  spearman: [[1, 0.75, null], [0.75, 1, null], [null, null, null]],
  drawdown: [[1, -0.5, null], [-0.5, 1, null], [null, null, null]],
  min_pairwise_correlation: { left: 0, right: 1, value: 0.4375 },
  max_pairwise_correlation: { left: 0, right: 1, value: 0.4375 },
  average_pairwise_correlation: 0.4375, valid_pair_count: 1, overlap_return_count: 57,
  diversification_ratio: 1.125, effective_strategy_count: 2.5, effective_strategy_count_method: '1 / sum(w_i^2)',
}

test('composition matrix switches between saved daily series without substituting interval or chart values', () => {
  let mode
  const { CompositionCorrelationMatrix } = loadMatrix({ useState: initial => [mode ?? initial, next => { mode = next }] })
  const props = {
    result: { sources, correlation_matrix: matrix },
    pairs: [
      { left: 0, right: 1, pearson: -0.99, joint_loss_frequency: 0.125, joint_drawdown_frequency: 0.25 },
      { left: -1, right: 2, joint_loss_frequency: 0.56 },
      { left: 1, right: 99, joint_drawdown_frequency: 0.56 },
    ],
  }
  const render = label => {
    if (label) {
      const group = React.Children.toArray(CompositionCorrelationMatrix(props).props.children).find(node => node.props.role === 'group')
      group.props.children.find(button => button.props.children === label).props.onClick()
    }
    const html = renderToStaticMarkup(CompositionCorrelationMatrix(props))
    assert.ok(html.includes(`aria-pressed="true">${label ?? 'Pearson returns'}</button>`))
    return html
  }
  const html = render()
  assert.match(html, /Strategy Correlation Matrix/)
  assert.match(html, /1 ↔ 2 · Alpha \/ Beta/)
  assert.match(html, /Beta \(candidate-1 · run-1\)/)
  assert.match(html, /0\.4375/)
  assert.equal(html.match(/<td /g).length, 9)
  assert.equal(html.match(/>0\.44<\/td>/g).length, 2)
  assert.equal(html.match(/>—<\/td>/g).length, 5)
  for (const value of ['1.13', '2.50', '57']) assert.ok(html.includes('>' + value + '</strong>'))
  assert.doesNotMatch(html, /-0\.99|NaN/)
  assert.match(render('Spearman returns'), />0\.75<\/td>/)
  assert.match(render('Drawdown'), />-0\.50<\/td>/)
  assert.match(render('Joint loss frequency'), />12\.50%<\/td>/)
  assert.match(render('Joint drawdown frequency'), />25\.00%<\/td>/)
  props.pairs = [{ left: 1, right: 2, joint_drawdown_frequency: { value: 0.875, unavailable_reason: null } }]
  assert.match(render('Joint drawdown frequency'), />87\.50%<\/td>/)
  props.pairs = []
  assert.match(render(), />0\.44<\/td>/)
  assert.match(render('Pearson returns'), />0\.44<\/td>/)
})

test('legacy and single-source results identify missing daily diagnostics and preserve saved interval pairs', () => {
  const { CompositionCorrelationMatrix } = loadMatrix()
  const render = props => renderToStaticMarkup(React.createElement(CompositionCorrelationMatrix, props))
  const legacy = render({ result: { sources } })
  assert.match(legacy, /no saved daily correlation matrix/)
  assert.doesNotMatch(legacy, /<table|>0\.00</)
  const intervals = render({ result: { sources }, pairs: [{ left: 0, right: 1, pearson: 0.125 }] })
  assert.match(intervals, /Aligned valuation intervals/)
  assert.equal(intervals.match(/>0\.13<\/td>/g).length, 2)
  assert.doesNotMatch(intervals, /Diversification ratio|>Drawdown<\/button>/)
  const analysis = render({ result: { sources }, pairs: [{ left: 0, right: 1, pearson: { value: -0.75, unavailable_reason: null } }] })
  assert.equal(analysis.match(/>-0\.75<\/td>/g).length, 2)
  for (const size of [0, 1]) {
    const empty = render({ result: { sources: sources.slice(0, size), correlation_matrix: null } })
    assert.match(empty, /At least two strategies/)
    assert.doesNotMatch(empty, /<table/)
  }
})

test('Traditional Chinese matrix preserves unavailable summaries', () => {
  const { CompositionCorrelationMatrix } = loadMatrix(React, 'zh-Hant')
  const unavailable = {
    ...matrix, overlap_return_count: 0, valid_pair_count: 0, average_pairwise_correlation: null,
    max_pairwise_correlation: null, min_pairwise_correlation: null, diversification_ratio: null,
    pearson: sources.map(() => sources.map(() => null)),
  }
  const html = renderToStaticMarkup(React.createElement(CompositionCorrelationMatrix, { result: { sources, correlation_matrix: unavailable } }))
  for (const label of ['策略相關性矩陣', '分散比率', '重疊樣本數', '回撤相關性', '沒有有效配對', '變異數為零或樣本不足']) assert.ok(html.includes(label))
  assert.equal(html.match(/>—<\/strong>/g).length, 4)
  assert.doesNotMatch(html, />0\.00</)
})

const freezePath = process.env.LO2CIN4BT_ANALYSIS_FREEZE
const freeze = freezePath ? JSON.parse(fs.readFileSync(freezePath, 'utf8')) : null
for (let index = 0; index < 5; index++) test(`frozen result ${index} renders exact namespaces, definitions and UTC metadata`, { skip: !freeze }, () => {
  const sample = freeze.samples[index], bytes = fs.readFileSync(sample.path)
  assert.equal(createHash('sha256').update(bytes).digest('hex'), sample.sha256)
  const data = JSON.parse(bytes)
  const source = fs.readFileSync(new URL('../src/pages/CompositionResultView.tsx', import.meta.url), 'utf8')
  const dependencies = {
    react: React, 'react/jsx-runtime': jsx,
    '@tanstack/react-query': { useQuery: options => options.queryKey[0] === 'composition-result' ? { data } : { data: undefined, isPending: false, error: null } },
    '../api': { api: { compositionDownload: (run,role) => `/api/app/compositions/${run}/tables/${role}/download` }, AppApiError: class extends Error {} },
    '../chartTheme': { makeChartLayout: value => value, plotConfig: {} },
    '../components/LazyPlot': { Plot: () => React.createElement('span', {}, 'plot placeholder') },
    '../components/AveragePnlChart': { AveragePnlChart: () => null },
    '../components/BacktestAnalysisVisuals': { DrawdownChart: () => null },
    '../components/BacktestReportLayout': {
      BacktestPerformance: ({ summary, curve, benchmark }) => React.createElement('div', {}, summary, curve, benchmark),
      BacktestReportLayout: ({ performance, price, riskReturns, trades, allocationExtras, records }) => React.createElement('div', {}, performance, price, riskReturns, trades, allocationExtras, records),
    },
    '../frontendTruth.js': { safeIsoString: value => String(value ?? ''), safeUtcString: value => String(value ?? '') },
    '../components/InfoHint': { InfoHint: () => null },
    '../components/SharedTradeOutcome': { SharedTradeOutcome: () => null },
    '../components/PerpetualPercentageAnalysis': { SharedReturnHistogram: () => null },
    '../components/PerpetualTradeAnalysisCharts': { SharedProfitCurve: () => null },
    '../store': { useAppStore: select => select({ language: 'en' }) },
    '../components/StrategyPerformanceMetrics': { StrategyPerformanceMetrics: ({ metrics }) => React.createElement('div', {}, metrics.map(item => React.createElement('span', { key: item.key }, item.label, item.value))) },
    './CompositionSummaryCharts': { CompositionSummaryCharts: () => null, CompositionContributionChart: () => null },
    './CompositionCorrelationMatrix': loadMatrix(),
    '../components/SectionCard': { SectionCard: ({ title, subtitle, actions, children }) => React.createElement('section', {}, title, subtitle, actions, children) },
    '../routing': { Link: ({ children }) => React.createElement('a', {}, children) },
    './CompositionControls': { useCompositionCopy: () => (_zh,en) => en, CompositionPagination: () => null },
    './CompositionMetricExportControls': { CompositionMetricExportControls: () => null },
    './compositionModel': { groupCompositionMetrics: values => ({ other: values }), metricText: metric => metric?.value === null ? '—' : String(metric?.value), sourceSearch: identity => identity },
  }
  const exports = {}
  vm.runInNewContext(ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX } }).outputText,
    { exports, require: key => { assert.ok(key in dependencies,key); return dependencies[key] } })
  const html = renderToStaticMarkup(React.createElement(exports.CompositionResultView, { runId: data.run_id }))
  for (const [id, definition] of Object.entries(data.metric_definitions)) {
    assert.ok(html.includes(`data-metric-id="${id}"`),id)
    assert.ok(html.includes(definition.formula_id), definition.formula_id)
    assert.ok(html.includes(definition.sample_basis), definition.sample_basis)
  }
  assert.equal((html.match(/data-metric-id=/g) || []).length, Object.keys(data.metric_definitions).length)
  if (data.execution_mode === 'analyze_saved') {
    assert.ok(html.includes(data.parent.manifest_content_hash))
    assert.ok(html.includes('Return intervals'))
    assert.ok(!html.includes('Analyze a window of this saved curve'))
    assert.ok(html.includes('index_units'))
  }
  if (data.execution_mode) assert.ok(html.includes('Effective UTC'))
})

test('benchmark result metadata uses server label, currency, provenance and window', () => {
  const data = {
    schema_version: 'strategy_composition_bundle.v2', execution_mode: 'reconfigure_new', run_id: 'benchmark-result', name: 'Benchmark result',
    config: { schema_version: 'strategy_composition.v1', mode: 'initial_only', rebalance_schedule: null, rebalance_fee_bps: 0, risk_free_rate_annual: 0.04, rolling_window: 3, rolling_pairs: [], valuation_mode: 'unconverted_return_index' },
    weights_bps: [10000], source_currencies: ['USD'], sources: [{ identity: { run_id: 'source', candidate_id: 'candidate', result_hash: 'sha256:' + '1'.repeat(64), parameter_hash: 'sha256:' + '2'.repeat(64), data_version: 'data' }, label: 'Source' }],
    start_time_ms: 1000, end_time_ms: 2000, observation_count: 2, aligned_period: { kind: 'fixed', seconds: 86400 }, metrics: { total_return: { value: 0.1, unavailable_reason: null } }, metric_definitions: {},
    analysis_cash_attribution: {}, analysis_trade_statistics: {}, cumulative_sleeve_pnl: [0], variance_contributions: [], total_rebalance_fees: 0,
    tables: { composition_equity: { row_count: 2 } }, requested_window: { start_time_ms: 1000, end_time_ms: 2000 }, effective_window: { start_time_ms: 1000, end_time_ms: 2000 }, calculation: { risk_free_rate_annual: 0.04, minimum_acceptable_return_annual: 0, interval_boundary: 'left_open_right_closed', initial_allocation_fee_policy: 'no_initial_allocation_fee' },
    benchmark: { selection: { kind: 'saved_strategy_nav', identity: { run_id: 'benchmark-run', candidate_id: 'candidate', result_hash: 'sha256:' + '3'.repeat(64), parameter_hash: 'sha256:' + '4'.repeat(64), data_version: 'mdbv3-sha256-' + '5'.repeat(64) } }, label: 'Saved strategy NAV comparator', valuation_currency: 'USD', calendar_id: 'UTC', provenance_kind: 'saved_verified_nav', availability_policy: 'saved_verified_observation_time_and_valid_until' },
  }
  const source = fs.readFileSync(new URL('../src/pages/CompositionResultView.tsx', import.meta.url), 'utf8')
  const dependencies = {
    react: React, 'react/jsx-runtime': jsx,
    '@tanstack/react-query': { useQuery: options => options.queryKey[0] === 'composition-result' ? { data } : { data: undefined, isPending: false, error: null } },
    '../api': { api: { compositionDownload: (run, role) => `/api/app/compositions/${run}/tables/${role}/download` }, AppApiError: class extends Error {} },
    '../chartTheme': { makeChartLayout: value => value, plotConfig: {} },
    '../components/LazyPlot': { Plot: () => React.createElement('span', {}, 'plot placeholder') },
    '../components/AveragePnlChart': { AveragePnlChart: () => null },
    '../components/BacktestAnalysisVisuals': { DrawdownChart: () => null },
    '../components/BacktestReportLayout': {
      BacktestPerformance: ({ summary, curve, benchmark }) => React.createElement('div', {}, summary, curve, benchmark),
      BacktestReportLayout: ({ performance, price, riskReturns, trades, allocationExtras, records }) => React.createElement('div', {}, performance, price, riskReturns, trades, allocationExtras, records),
    },
    '../frontendTruth.js': { safeIsoString: value => String(value ?? ''), safeUtcString: value => String(value ?? '') },
    '../components/InfoHint': { InfoHint: () => null },
    '../components/SharedTradeOutcome': { SharedTradeOutcome: () => null },
    '../components/PerpetualPercentageAnalysis': { SharedReturnHistogram: () => null },
    '../components/PerpetualTradeAnalysisCharts': { SharedProfitCurve: () => null },
    '../store': { useAppStore: select => select({ language: 'en' }) },
    '../components/StrategyPerformanceMetrics': { StrategyPerformanceMetrics: ({ metrics }) => React.createElement('div', {}, metrics.map(item => React.createElement('span', { key: item.key }, item.label, item.value))) },
    './CompositionSummaryCharts': { CompositionSummaryCharts: () => null, CompositionContributionChart: () => null },
    './CompositionCorrelationMatrix': loadMatrix(),
    '../components/SectionCard': { SectionCard: ({ title, subtitle, actions, children }) => React.createElement('section', {}, title, subtitle, actions, children) },
    '../routing': { Link: ({ children }) => React.createElement('a', {}, children) },
    './CompositionControls': { useCompositionCopy: () => (_zh, en) => en, CompositionPagination: () => null },
    './CompositionMetricExportControls': { CompositionMetricExportControls: () => null },
    './compositionModel': { groupCompositionMetrics: values => ({ other: values }), metricText: metric => metric?.value === null ? '—' : String(metric?.value), sourceSearch: identity => identity },
  }
  const exports = {}
  vm.runInNewContext(ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX } }).outputText,
    { exports, require: key => { assert.ok(key in dependencies, key); return dependencies[key] } })
  const html = renderToStaticMarkup(React.createElement(exports.CompositionResultView, { runId: data.run_id }))
  assert.ok(html.includes('Saved strategy NAV comparator'))
  assert.ok(html.includes('USD'))
  assert.ok(html.includes('saved_verified_nav'))
  assert.ok(html.includes('Effective UTC'))
  assert.ok(html.includes('benchmark-run'))
  assert.ok(!html.includes('Buy &amp; Hold'))
})

for (const [analysis, expected] of [[false, '1.25'], [true, '2.50']]) test(`Sortino uses ${analysis ? 'configured' : 'zero'} target`, () => {
  const source = fs.readFileSync(new URL('../src/pages/CompositionResultView.tsx', import.meta.url), 'utf8')
  const deps = { react: React, 'react/jsx-runtime': jsx,
    '../components/StrategyPerformanceMetrics': { StrategyPerformanceMetrics: ({ metrics }) => React.createElement('div', {}, metrics.map(item => React.createElement('span', { key: item.key }, item.label, item.value))) },
    './CompositionControls': { useCompositionCopy: () => (_zh, en) => en },
  }
  const exports = {}
  vm.runInNewContext(ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX } }).outputText,
    { exports, require: key => deps[key] || {} })
  const values = { sortino_mar_zero: { value: 1.25 }, sortino_mar_configured: { value: 2.5 } }
  const html = renderToStaticMarkup(React.createElement(exports.PerformanceKpis, { values, explicit: true, analysis }))
  assert.ok(html.includes(expected)); assert.ok(!html.includes(analysis ? '1.25' : '2.50'))
})

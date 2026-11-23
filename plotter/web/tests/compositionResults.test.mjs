import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs from 'node:fs'
import vm from 'node:vm'
import { createHash } from 'node:crypto'
import React from 'react'
import * as jsx from 'react/jsx-runtime'
import { renderToStaticMarkup } from 'react-dom/server'
import ts from 'typescript'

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

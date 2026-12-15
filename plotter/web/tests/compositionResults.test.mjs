import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs from 'node:fs'
import vm from 'node:vm'
import { createHash } from 'node:crypto'
import React from 'react'
import * as jsx from 'react/jsx-runtime'
import { renderToStaticMarkup } from 'react-dom/server'
import ts from 'typescript'
import * as frontendTruth from '../src/frontendTruth.js'
import * as compositionModel from '../src/pages/compositionModel.ts'

const panelCode = ts.transpileModule(fs.readFileSync(new URL('../src/pages/CompositionCorrelationMatrix.tsx', import.meta.url), 'utf8'), {
  compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
}).outputText

function loadMatrix(react = React, language = 'en') {
  const dependencies = {
    react, 'react/jsx-runtime': jsx,
    '../frontendTruth.js': frontendTruth,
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

function renderResult(result, { language = 'en', charts, projection, calendar, expanded = false } = {}) {
  const plots = []
  const queries = {
    'composition-result': result, 'composition-charts': charts,
    'composition-saved-projection': projection, 'composition-calendar-all': calendar,
  }
  const dependencies = {
    react: React, 'react/jsx-runtime': jsx,
    '@tanstack/react-query': { useQuery: ({ queryKey, enabled }) => ({ data: enabled === false ? undefined : queries[queryKey[0]], isPending: false, error: null }) },
    '../api': { api: { compositionDownload: (run, role) => `/api/app/compositions/${run}/tables/${role}/download` }, AppApiError: class extends Error {} },
    '../frontendTruth.js': frontendTruth,
    './compositionModel': compositionModel,
    '../store': { useAppStore: select => select({ language }) },
    '../routing': { Link: ({ children }) => React.createElement('a', {}, children) },
    '../memberEmbed': { memberEmbed: false },
    './CompositionControls': { useCompositionCopy: () => (zh, en) => language === 'en' ? en : zh, CompositionPagination: () => null },
    './CompositionMetricExportControls': { CompositionMetricExportControls: () => React.createElement('button', {}, 'Export') },
    './CompositionCorrelationMatrix': loadMatrix(React, language),
    '../components/InfoHint': { InfoHint: ({ label, body }) => React.createElement('span', { title: body, 'aria-label': label }) },
    '../components/SharedTradeOutcome': { SharedTradeOutcome: () => null },
    '../components/PerpetualPercentageAnalysis': { SharedReturnHistogram: () => null },
    '../components/PerpetualTradeAnalysisCharts': { SharedProfitCurve: () => null },
  }
  // Render the report and its chart components, capturing only the Plotly boundary.
  dependencies['./LazyPlot'] = dependencies['../components/LazyPlot'] = {
    Plot: props => { plots.push(props); return React.createElement('div', { className: props.className }) },
  }
  function load(path) {
    const source = fs.readFileSync(new URL('../src/' + path, import.meta.url), 'utf8')
    const { outputText } = ts.transpileModule(source, {
      compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
    })
    const exports = {}
    vm.runInNewContext(outputText, { exports, require: key => { assert.ok(key in dependencies, key); return dependencies[key] } })
    return exports
  }
  dependencies['../chartTheme'] = load('chartTheme.ts')
  dependencies['./SectionCard'] = dependencies['../components/SectionCard'] = load('components/SectionCard.tsx')
  for (const name of ['BacktestAnalysisVisuals', 'BacktestReportLayout', 'StrategyPerformanceMetrics', 'AveragePnlChart']) {
    dependencies['../components/' + name] = load('components/' + name + '.tsx')
  }
  dependencies['./CompositionSummaryCharts'] = load('pages/CompositionSummaryCharts.tsx')
  // Simulate the audit drawer's first expansion without mounting a browser.
  if (expanded) dependencies.react = { ...React, useState: initial => React.useState(initial === false ? true : initial) }
  const { CompositionResultView } = load('pages/CompositionResultView.tsx')
  const html = renderToStaticMarkup(React.createElement(CompositionResultView, { runId: result.run_id }))
  return { html, plots }
}

const freezePath = process.env.LO2CIN4BT_ANALYSIS_FREEZE
const freeze = freezePath ? JSON.parse(fs.readFileSync(freezePath, 'utf8')) : null
for (let index = 0; index < 5; index++) test(`frozen result ${index} renders exact namespaces, definitions and UTC metadata`, { skip: !freeze }, () => {
  const sample = freeze.samples[index], bytes = fs.readFileSync(sample.path)
  assert.equal(createHash('sha256').update(bytes).digest('hex'), sample.sha256)
  const data = JSON.parse(bytes)
  const { html } = renderResult(data, { expanded: true })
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

const benchmarkResult = {
  schema_version: 'strategy_composition_bundle.v2', execution_mode: 'reconfigure_new', run_id: 'benchmark-result', name: 'Benchmark result',
  config: { schema_version: 'strategy_composition.v1', mode: 'initial_only', rebalance_schedule: null, rebalance_fee_bps: 0, risk_free_rate_annual: 0.04, rolling_window: 3, rolling_pairs: [], valuation_mode: 'unconverted_return_index' },
  weights_bps: [10000], source_currencies: ['USD'], sources: [{ identity: { run_id: 'source', candidate_id: 'candidate', result_hash: 'sha256:' + '1'.repeat(64), parameter_hash: 'sha256:' + '2'.repeat(64), data_version: 'data' }, label: 'Source' }],
  start_time_ms: 1000, end_time_ms: 2000, observation_count: 2, aligned_period: { kind: 'fixed', seconds: 86400 }, metrics: { total_return: { value: 0.1, unavailable_reason: null } }, metric_definitions: {},
  analysis_cash_attribution: {}, analysis_trade_statistics: {}, cumulative_sleeve_pnl: [0], variance_contributions: [], total_rebalance_fees: 0,
  tables: { composition_equity: { row_count: 2 } }, requested_window: { start_time_ms: 1000, end_time_ms: 2000 }, effective_window: { start_time_ms: 1000, end_time_ms: 2000 }, calculation: { risk_free_rate_annual: 0.04, minimum_acceptable_return_annual: 0, interval_boundary: 'left_open_right_closed', initial_allocation_fee_policy: 'no_initial_allocation_fee' },
  benchmark: { selection: { kind: 'saved_strategy_nav', identity: { run_id: 'benchmark-run', candidate_id: 'candidate', result_hash: 'sha256:' + '3'.repeat(64), parameter_hash: 'sha256:' + '4'.repeat(64), data_version: 'mdbv3-sha256-' + '5'.repeat(64) } }, label: 'Saved strategy NAV comparator', valuation_currency: 'USD', calendar_id: 'UTC', provenance_kind: 'saved_verified_nav', availability_policy: 'saved_verified_observation_time_and_valid_until' },
}

test('benchmark result metadata uses server label, currency, provenance and window', () => {
  const { html } = renderResult(benchmarkResult)
  assert.ok(html.includes('Saved strategy NAV comparator'))
  assert.ok(html.includes('USD'))
  assert.ok(html.includes('saved_verified_nav'))
  assert.ok(html.includes('Effective UTC'))
  assert.ok(html.includes('benchmark-run'))
  assert.ok(!html.includes('Buy &amp; Hold'))
})

for (const schema of ['strategy_composition_bundle.v1', 'strategy_composition_bundle.v2', 'strategy_composition_analysis_bundle.v2']) {
  test(`${schema} groups performance, cash and source metrics in the shared cards with exact definitions`, () => {
    const prefix = schema.endsWith('.v2') ? 'analysis_' : ''
    const cash = prefix + 'cash_attribution', trades = prefix + 'trade_statistics'
    const metric = (value, unavailable_reason = null) => ({ value, unavailable_reason })
    const result = {
      ...benchmarkResult, schema_version: schema, parent: { run_id: 'parent' }, monthly_returns: [], yearly_returns: [],
      metrics: { total_return: metric(-0), best_month: metric(0.012), var_95: metric(-0.00001), unknown_saved_metric: metric(null, 'zero_variance') },
      [cash]: { closed_net_pnl: metric(-0.004), winning_closed_count: metric(3), average_loss: metric(-0), source_trade_cost_total: metric(1.25), account_dividend_tax_policy: 'not_modeled' },
      [trades]: { included_count: 5, excluded_boundary_count: 2, average_trade_return: metric(-0.00001), average_losing_trade_return: metric(-0.0001) },
      cumulative_sleeve_pnl: [-0.004], total_rebalance_fees: 0.004, variance_contributions: [metric(-0), metric(-0.00001)],
    }
    const ids = ['metrics', cash, trades].flatMap(namespace => Object.keys(result[namespace])
      .filter(key => typeof result[namespace][key] === 'object').map(key => namespace + '.' + key))
    result.metric_definitions = Object.fromEntries(ids.map(id => [id, {
      definition: 'Definition of ' + id, formula_id: id + '.formula', cost_scope: 'saved costs', sample_basis: 'saved cycles', sample_count: 5, unit: 'index_units',
    }]))
    const { html, plots } = renderResult(result, { expanded: true })
    for (const heading of ['Returns and sample', 'Risk and volatility', 'Other metrics', 'Other cash attribution', 'Source trade returns']) {
      const section = html.split('<h3>' + heading + '</h3>')[1]?.split('</section>')[0]
      assert.ok(section, heading)
      assert.match(section, /class="strategy-performance-primary"><div class="strategy-performance-metric"/)
      assert.match(section, /class="strategy-performance-label"/)
      assert.match(section, /class="strategy-performance-value/)
    }
    assert.doesNotMatch(html, /kpi-compact-row|metric-ledger/)
    assert.equal(html.match(/data-metric-id=/g).length, ids.length)
    for (const id of ids) {
      assert.ok(html.includes(`data-metric-id="${id}"`), id)
      assert.ok(html.includes(`Definition of ${id}\n${id}.formula\nsaved costs\nsaved cycles: 5`), id)
    }
    assert.match(html, /title="zero_variance">Returns have zero variance/)
    assert.match(html, /title="-0\.004">0\.00<\/strong>/)
    assert.match(html, /title="-0\.00001">0\.00%<\/strong>/)
    assert.match(html, /title="3">3<\/strong>/)
    assert.match(html, /Included trades：5 · Boundary exclusions：2/)
    assert.match(html, /does not include dividend withholding tax/)
    assert.doesNotMatch(html.replace(/<[^>]+>/g, ''), /-0\.00(?!\d)/)
    assert.match(html, />-0\.01%<\/strong>/)
    assert.ok(plots.some(plot => plot.data[0].text?.includes('0.00')))
    assert.ok(plots.every(plot => !plot.data[0].text?.some(value => /^-0\.00%?$/.test(value))))
  })
}

const calendar = [
  { kind: 'monthly', period: '2025-01', net_return: 0 },
  { kind: 'monthly', period: '2025-03', net_return: -0.02 },
  { kind: 'yearly', period: '2025', net_return: -0.02 },
]
const charts = {
  equity: [{ time_ms: 1000, equity: 100 }, { time_ms: 2000, equity: 98 }],
  benchmark: [{ time_ms: 1000, benchmark_normalized_nav: 100 }, { time_ms: 2000, benchmark_normalized_nav: 102 }],
  sleeves: [{ time_ms: 1000, source_index: 0, normalized_source_nav: 100 }],
  source_observations: 2, display_observations: 2,
}
const projection = { drawdown: [{ time_ms: 1000, drawdown: 0 }, { time_ms: 2000, drawdown: -0.02 }] }

for (const analysis of [false, true]) test(`${analysis ? 'saved analysis' : 'composition'} shows core performance charts before the closed audit drawer`, () => {
  const result = analysis ? {
    ...benchmarkResult, schema_version: 'strategy_composition_analysis_bundle.v2',
    parent: { run_id: 'parent' }, monthly_returns: calendar.slice(0, 2), yearly_returns: calendar.slice(2),
  } : { ...benchmarkResult, tables: { composition_calendar: { row_count: 3 } } }
  const { html, plots } = renderResult(result, { charts, projection, calendar: analysis ? undefined : calendar })
  const order = ['Strategy performance', 'Equity curve', 'Drawdown and risk', 'Monthly and annual returns',
    'Monthly returns', 'Annual returns', 'Strategy Correlation Matrix', '<details class="composition-audit">']
  let last = -1
  for (const title of order) {
    const index = html.indexOf(title)
    assert.ok(index > last, title)
    last = index
  }
  assert.match(html, /data-testid="composition-result"/)
  assert.match(html, /backtest-performance-board/)
  assert.match(html, /two-column-chart-grid/)
  assert.doesNotMatch(html, /Trading performance|Complete analysis data/)
  assert.equal(html.includes('Initial allocation'), !analysis)
  assert.equal(html.includes('Profit contribution by strategy'), !analysis)
  assert.equal(html.includes('Source key'), !analysis)
  assert.equal(plots.length, analysis ? 4 : 5)
  const [equity, drawdown, heatmap, annual] = plots
  for (const plot of [equity, drawdown, heatmap, annual]) assert.equal(plot.className, 'plot-card')
  assert.equal(equity.style.height, '320px')
  assert.equal(equity.layout.legend.orientation, 'h')
  assert.equal(equity.layout.yaxis.gridcolor, drawdown.layout.yaxis.gridcolor)
  const { clipmin, clipmax } = equity.layout.yaxis.autorangeoptions
  assert.ok(clipmin > 97 && clipmin < 98, 'keep the filled curve scaled around the index')
  assert.ok(clipmax > 102 && clipmax < 103, 'keep the benchmark in range')
  const [primary, benchmark, source] = equity.data
  assert.equal(primary.name, analysis ? 'Research index' : 'Composition')
  assert.equal(primary.mode, 'lines')
  assert.equal(primary.line.color, '#e8b97d')
  assert.equal(primary.fill, 'tozeroy')
  assert.equal(primary.fillcolor, 'rgba(232, 185, 125, 0.1)')
  assert.equal(benchmark.name, benchmarkResult.benchmark.label)
  assert.equal(benchmark.fill, undefined)
  assert.equal(source?.visible, analysis ? undefined : 'legendonly')
  assert.deepEqual(Array.from(drawdown.data[0].y), [0, -0.02])
  assert.equal(heatmap.data[0].type, 'heatmap')
  assert.deepEqual(Array.from(heatmap.data[0].z.slice(0, 3), row => row[0]), [0, null, -0.02])
  assert.deepEqual(Array.from(heatmap.data[0].text.slice(0, 3), row => row[0]), ['0.00%', '', '-2.00%'])
  assert.equal(annual.data[0].type, 'bar')
  assert.deepEqual(Array.from(annual.data[0].y), [-0.02])
  assert.equal(annual.style.height, heatmap.style.height)
})

test('Traditional Chinese composition keeps unavailable drawdown distinct from zero and expands a lone annual chart', () => {
  const result = { ...benchmarkResult, tables: { composition_calendar: { row_count: 1 } } }
  const { html, plots } = renderResult(result, { language: 'zh-Hant', calendar: calendar.slice(2), projection: { drawdown: [] } })
  assert.match(html, /回撤與風險.*回撤資料暫不可用。.*每月及每年報酬.*年度報酬.*composition-audit/)
  assert.doesNotMatch(html, /two-column-chart-grid|月度報酬/)
  assert.equal(plots[0].layout.yaxis.title.text, '報酬')
})

for (const [analysis, expected] of [[false, '1.25'], [true, '2.50']]) test(`Sortino uses ${analysis ? 'configured' : 'zero'} target`, () => {
  const source = fs.readFileSync(new URL('../src/pages/CompositionResultView.tsx', import.meta.url), 'utf8')
  const deps = { react: React, 'react/jsx-runtime': jsx,
    './compositionModel': compositionModel,
    '../frontendTruth.js': frontendTruth,
    '../components/InfoHint': { InfoHint: () => null },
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

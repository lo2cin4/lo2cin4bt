import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import vm from 'node:vm'
import React from 'react'
import * as jsx from 'react/jsx-runtime'
import { renderToStaticMarkup } from 'react-dom/server'
import ts from 'typescript'
import * as frontendTruth from '../src/frontendTruth.js'
import { factorCopy } from '../src/i18n/factorResearch.ts'

function load(path, dependencies = {}, globals = {}) {
  const source = readFileSync(new URL('../src/' + path, import.meta.url), 'utf8')
  const { outputText } = ts.transpileModule(source, {
    compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
  })
  const exports = {}
  vm.runInNewContext(outputText, { exports, require: id => id === 'react/jsx-runtime' ? jsx : dependencies[id], ...globals })
  return exports
}

const api = load('api.ts', { './metricsSeriesDelivery': {} })
const model = fetch => load('pages/factorResearch.ts', { '../api': api }, { fetch })

test('factor gateway preserves exact request bytes, abort signals, study identity and errors', async () => {
  const calls = []
  const { factorApi } = model(async (url, options) => {
    calls.push({ url, options })
    if (url.endsWith('missing')) return { ok: false, status: 404, json: async () => ({ error: { code: 'missing', message: 'Study not found' } }) }
    return { ok: true, json: async () => ({ signal_id: 'test' }) }
  })
  const { signal } = new AbortController()
  const raw = '{"model":{"seed":18446744073709551613},"fold_policy":{"holdout_start_ts":1700000000000000001}}'
  await factorApi.overview(signal)
  await factorApi.run(raw)
  await factorApi.study('one/two', signal)
  assert.deepEqual(calls.map(call => call.url), [
    '/api/factor-research/overview', '/api/factor-research/run', '/api/factor-research/studies/one%2Ftwo',
  ])
  assert.equal(calls[0].options.signal, signal)
  assert.equal(calls[1].options.method, 'POST')
  assert.equal(calls[1].options.body, raw)
  assert.equal(calls[2].options.signal, signal)
  await assert.rejects(factorApi.study('missing', signal), { code: 'missing', status: 404, detail: 'Study not found' })
})

const seal = { holdout_start_ts: 1700000000000000000, dataset_sha256: 'dataset' }
const receipt = { model_hash: 'model', trial_count: 8, seal }
const manifest = { model_hash: 'model', trial_count: 8, fold_policy: seal, dataset_sha256: 'dataset', holdout_sealed: true, model_kind: 'ridge+logistic' }

test('a holdout badge needs the receipt from the exact model, dataset, boundary and trial count', () => {
  const { holdoutUsed } = model()
  assert.equal(holdoutUsed({ manifest, receipt }), true)
  for (const difference of [{ model_hash: 'other' }, { trial_count: 7 }, { seal: { ...seal, dataset_sha256: 'other' } }, { seal: { ...seal, holdout_start_ts: 1 } }]) {
    assert.equal(holdoutUsed({ manifest, receipt: { ...receipt, ...difference } }), false)
  }
  assert.equal(holdoutUsed({ manifest, receipt: null }), false)
})

test('both languages distinguish unavailable studies, true zero, per-factor diagnostics and the continuous equity curve', () => {
  const plots = []
  const { FactorStudy } = load('pages/FactorStudy.tsx', {
    '../chartTheme': { makeChartLayout: layout => layout },
    '../components/SectionCard': load('components/SectionCard.tsx'),
    '../components/LazyPlot': { Plot: props => { plots.push(props); return null } },
    '../frontendTruth.js': frontendTruth,
    './factorResearch': model(),
  })
  const evaluation = {
    decay: [{ horizon: 1, pearson: { count: 6, mean: 0, icir: null }, spearman: { mean: -0.45 }, quantiles: null }],
    stationarity: { BTC: { adf_t: -1.81, kpss_level: 0.38 } },
  }
  const oos = { count: 12, ic: null, mse: 0.000022, hit_rate: 0.625 }
  const study = {
    manifest, receipt, factor_ids: ['trend', 'reversal'], factor_eval: [evaluation, evaluation],
    diagnostics: { BTC: {
      hrp: { weights: [0.4, 0.6], merges: [{ left: 0, right: 1, distance: 0.85 }] },
      vif: ['collinear', { finite: 1.24 }], granger: [null, { f_statistic: 2.67 }],
    } },
    importance: { mdi: [], mda: [0.00018, -0.00012], sfi: [-0.00034, -0.00029] },
    oos: { development: oos, holdout: { ...oos, count: 4 } },
    anti_overfitting: { psr: 0.6, dsr: null, pbo: null, fdr: 0.006, comparison_count: 3, trial_count: 8, sessions: 5, pbo_sessions: 0 },
    backtest: {
      daily_events: [{ date: '2025-05-01', equity_after_trade: 100 }, { date: '2025-05-02', equity_after_trade: 97 }],
      start_equity: 100, final_equity: 97, total_return: -0.03, active_rebalances: 1,
    },
  }
  for (const t of Object.values(factorCopy)) {
    const html = renderToStaticMarkup(React.createElement(FactorStudy, { study, t }))
    for (const label of [t.evaluation, t.receipt, t.collinear, t.holdout, t.importance, t.backtest, 'Ridge + Logistic', 'trend + reversal', '2.67', '0.00018', '0.000022']) {
      assert.ok(html.includes(label), label)
    }
    assert.match(html, /<td>0<\/td><td>—<\/td>/)
    assert.match(html, /<td>trend<\/td><td>—<\/td>/)
    assert.doesNotMatch(html, /NaN|undefined|Infinity/)
    const trace = plots.at(-1).data[0]
    assert.deepEqual(trace.x, ['2025-05-01', '2025-05-02'])
    assert.deepEqual(trace.y, [100, 97])
  }
})

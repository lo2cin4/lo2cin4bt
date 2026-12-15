import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'
import { webcrypto } from 'node:crypto'
import * as frontendTruth from '../src/frontendTruth.js'

function load(file, dependencies = {}, globals = {}) {
  const source = fs.readFileSync(new URL(file, import.meta.url), 'utf8')
  const exports = {}
  const code = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 } }).outputText
  vm.runInNewContext(code, { exports, require: name => { assert.ok(name in dependencies, name); return dependencies[name] }, crypto: webcrypto, TextEncoder, URLSearchParams, ...globals })
  return exports
}
const model = load('../src/pages/compositionModel.ts', { '../frontendTruth.js': frontendTruth })
const submission = load('../src/pages/compositionSubmission.ts', { './compositionModel': model })
const source = { run_id: 'actual-selection', candidate_id: 'candidate:single_backtest:fixed', result_hash: 'sha256:'+'1'.repeat(64), parameter_hash: 'sha256:'+'2'.repeat(64), data_version: 'selected-data' }
const selection = { schema_version: 'strategy_composition_analysis_selection.v2', saved_composition_identity: { run_id: 'saved', composition_output_hash: 'sha256:'+'3'.repeat(64), manifest_content_hash: 'sha256:'+'4'.repeat(64), result_package_hash: 'sha256:'+'5'.repeat(64), metric_contract_version: 'composition_metrics.v2' }, available_window: { start_time_ms: 1000, end_time_ms: 2000 }, interval_boundary: 'left_open_right_closed', initial_allocation_fee_policy: 'no_initial_allocation_fee' }
const base = { schema_version: 'strategy_composition_job.v1', name: 'configured', sources: [{ identity: source, weight_bps: 10000 }], config: { schema_version: 'strategy_composition.v1', mode: 'initial_only', rebalance_schedule: null, rebalance_fee_bps: 0, risk_free_rate_annual: 0.04, rolling_window: 3, rolling_pairs: [], valuation_mode: 'unconverted_return_index' } }
const fields = { name: ' analysis ', start: '1970-01-01T00:00:01.000', end: '1970-01-01T00:00:01.000', riskFree: '4', mar: '0' }
const makeSaved = () => model.buildCompositionAnalysis({ ...fields, operation: 'analyze_saved', selection })
const benchmarkIdentity = { run_id: 'benchmark-run', candidate_id: 'candidate:fixed', result_hash: 'sha256:'+'6'.repeat(64), parameter_hash: 'sha256:'+'7'.repeat(64), data_version: 'mdbv3-sha256-'+'8'.repeat(64) }
const savedBenchmark = { kind: 'saved_strategy_nav', identity: benchmarkIdentity }
const passiveBenchmark = { kind: 'passive_total_return_price', benchmark_id: 'passive-test', attestation_content_hash: 'sha256:'+'9'.repeat(64) }

test('UTC same-point remains exact across timezones; rollover and backwards rejected', () => {
  const previous = process.env.TZ
  try {
    for (const zone of ['UTC', 'Asia/Shanghai', 'America/New_York']) {
      process.env.TZ = zone
      assert.equal(model.parseCompositionUtc('2026-03-08T02:30:00.123'), 1772937000123)
      const job = makeSaved()
      assert.equal(job.analysis_window.start_time_ms, 1000)
      assert.equal(job.analysis_window.end_time_ms, 1000)
    }
  } finally { if (previous === undefined) delete process.env.TZ; else process.env.TZ = previous }
  for (const value of ['2026-02-30T01:00', '2026-03-01', '2026-03-01T01:00+08:00', 'invalid']) assert.throws(() => model.parseCompositionUtc(value))
  assert.throws(() => model.buildCompositionAnalysis({ ...fields, operation: 'analyze_saved', selection, end: '1970-01-01T00:00:00.000' }))
})

test('exact analyze/reconfigure request shapes preserve selection identity and shared rf', () => {
  const saved = makeSaved()
  assert.equal(JSON.stringify(saved.saved_composition_identity), JSON.stringify(selection.saved_composition_identity))
  assert.deepEqual(Object.keys(saved).sort(), ['analysis_window','calculation','execution_mode','name','saved_composition_identity','schema_version'])
  assert.ok(!('effective_window' in saved) && !('run_id' in saved))
  const newJob = model.buildCompositionAnalysis({ ...fields, operation: 'reconfigure_new', baseJob: base, riskFree: '7' })
  assert.equal(newJob.config.risk_free_rate_annual, 0.07)
  assert.equal(newJob.calculation.risk_free_rate_annual, 0.07)
  assert.equal(JSON.stringify(newJob.sources), JSON.stringify(base.sources))
  assert.equal(base.config.risk_free_rate_annual, 0.04)
  assert.ok(!('saved_composition_identity' in newJob))
  assert.throws(() => model.buildCompositionAnalysis({ ...fields, operation: 'analyze_saved', selection: undefined }))
})

test('native saved NAV selection accepts plain digests without relaxing imported attestations', () => {
  const identity = { ...benchmarkIdentity, result_hash: '6'.repeat(64), parameter_hash: '7'.repeat(64) }
  const benchmark = { ...savedBenchmark, identity }
  const job = model.buildCompositionAnalysis({ ...fields, operation: 'analyze_saved', selection, benchmark })
  assert.deepEqual(job.benchmark, benchmark)
  assert.throws(() => model.validateCompositionBenchmark({ ...benchmark, identity: { ...identity, result_hash: '6'.repeat(63) } }))
  assert.throws(() => model.validateCompositionBenchmark({ ...passiveBenchmark, attestation_content_hash: '9'.repeat(64) }))
})
test('optional benchmark union is emitted only from an exact server-shaped selection', () => {
  model.validateCompositionBenchmark(savedBenchmark)
  model.validateCompositionBenchmark(passiveBenchmark)
  const saved = model.buildCompositionAnalysis({ ...fields, operation: 'analyze_saved', selection, benchmark: savedBenchmark })
  assert.deepEqual(saved.benchmark, savedBenchmark)
  assert.deepEqual(Object.keys(saved).sort(), ['analysis_window','benchmark','calculation','execution_mode','name','saved_composition_identity','schema_version'])
  assert.throws(() => model.validateCompositionBenchmark({ ...passiveBenchmark, valuation_currency: 'USD' }))
  assert.throws(() => model.validateCompositionBenchmark({ ...passiveBenchmark, attestation_content_hash: 'sha256:'+'a'.repeat(63) }))
  assert.throws(() => model.validateCompositionBenchmark({ kind: 'passive_total_return_price', benchmark_id: 'caller-invented', attestation_content_hash: 'sha256:'+'a'.repeat(64), currency: 'USD' }))
})

test('saved composition parent filter excludes analysis children', () => {
  assert.equal(model.isSavedCompositionParent({ workflow: 'strategy_composition' }), true)
  assert.equal(model.isSavedCompositionParent({ workflow: 'strategy_composition_analysis' }), false)
  assert.equal(model.isSavedCompositionParent({ workflow: undefined }), false)
})

test('v2 intents survive reload with same key; changed operation cannot replace pending request', () => {
  const map = new Map(); const storage = { getItem: key => map.get(key) ?? null, setItem: (key,value) => map.set(key,value), removeItem: key => map.delete(key) }
  const job = makeSaved()
  const first = submission.prepareComposition(job, storage)
  submission.saveCompositionSubmission(first, storage)
  assert.equal(submission.prepareComposition(job, storage).key, first.key)
  assert.equal(submission.pendingComposition(storage).job.execution_mode, 'analyze_saved')
  assert.throws(() => submission.prepareComposition(base, storage))
  submission.clearCompositionSubmission('wrong-key', storage)
  assert.ok(submission.pendingComposition(storage))
  submission.clearCompositionSubmission(first.key, storage)
  const legacy = submission.prepareComposition(base, storage)
  submission.saveCompositionSubmission(legacy, storage)
  assert.equal(submission.pendingComposition(storage).job.schema_version, 'strategy_composition_job.v1')
})

test('actual API wrappers route v1 unchanged and both v2 operations to analysis with key', async () => {
  const calls = []
  const { api } = load('../src/api.ts', { './metricsSeriesDelivery': {} }, { fetch: async (url, options) => { calls.push({ url, options }); return { ok: true, json: async () => ({ batch_id: 'fifo-real', status: 'queued' }) } } })
  await api.compositionAnalysisSelection('real/saved')
  for (const operation of ['analyze_saved','reconfigure_new']) {
    const job = operation === 'analyze_saved' ? makeSaved() : model.buildCompositionAnalysis({ ...fields, operation, baseJob: base })
    assert.equal((await api.createCompositionAnalysis(job, 'retry-key')).batch_id, 'fifo-real')
  }
  await api.createComposition(base, 'legacy-key')
  assert.equal(calls[0].url, '/api/app/compositions/analysis/sources/real%2Fsaved/selection')
  for (const call of calls.slice(1, 3)) { assert.equal(call.url, '/api/app/compositions/analysis'); assert.equal(call.options.headers['Idempotency-Key'], 'retry-key') }
  assert.equal(calls[3].url, '/api/app/compositions')
})

test('benchmark API wrappers use the admitted catalog and encoded selection routes', async () => {
  const calls = []
  const { api } = load('../src/api.ts', { './metricsSeriesDelivery': {} }, { fetch: async (url, options) => {
    calls.push({ url, options })
    return { ok: true, json: async () => ({}) }
  } })
  await api.compositionBenchmarkCatalog()
  await api.compositionBenchmarkSavedSelection('run/with space', 'candidate/1')
  await api.compositionBenchmarkSelection('passive/1')
  assert.deepEqual(calls.map(call => call.url), [
    '/api/app/compositions/benchmarks/catalog',
    '/api/app/compositions/benchmarks/sources/run%2Fwith%20space/selection?candidate_id=candidate%2F1',
    '/api/app/compositions/benchmarks/passive%2F1/selection',
  ])
  assert.ok(calls.every(({ options }) => !options.method && !options.body))
})

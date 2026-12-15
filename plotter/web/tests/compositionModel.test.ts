import assert from 'node:assert/strict'
import test from 'node:test'
import { percentBps, sourceSearch, metricText, candidateParameterLabel, equalAllocationPercents, calendarMatrix, groupCompositionMetrics, compositionReadiness } from '../src/pages/compositionModel.ts'

test('composition readiness explains incomplete input and accepts zero cost', () => {
  const base = { operation: 'v1' as const, editable: true, name: 'test', allocations: ['50', '50'], mode: 'periodic' as const, fee: '0', riskFree: '4', windowSize: '60', benchmarkReady: true, savedReady: false, start: '', end: '', mar: '0' }
  assert.deepEqual(compositionReadiness(base), [])
  assert.deepEqual(compositionReadiness({ ...base, name: '', allocations: [] }), ['name', 'sources'])
  assert.ok(compositionReadiness({ ...base, allocations: ['0', '100'] }).includes('allocations'))
  assert.ok(compositionReadiness({ ...base, allocations: ['50'] }).includes('allocations'))
  assert.ok(compositionReadiness({ ...base, fee: 'bad' }).includes('fee'))
  assert.ok(compositionReadiness({ ...base, operation: 'analyze_saved', savedReady: false }).includes('saved_source'))
  assert.deepEqual(compositionReadiness({ ...base, operation: 'analyze_saved', savedReady: true, start: '2024-01-01T00:00', end: '2024-01-02T00:00' }), [])
  assert.ok(compositionReadiness({ ...base, operation: 'reconfigure_new', benchmarkReady: false }).includes('benchmark'))
  assert.ok(compositionReadiness({ ...base, editable: false }).includes('busy'))
})

test('metric grouping retains unknown and unavailable values', () => {
  const missing = { value: null, unavailable_reason: 'unknown' }
  const grouped = groupCompositionMetrics({ total_return: { value: 0, unavailable_reason: null }, unexpected_metric: missing })
  assert.equal(grouped.return.total_return.value, 0)
  assert.equal(grouped.other.unexpected_metric, missing)
})

test('metric formatting removes only signs that round to zero in the displayed unit', () => {
  const display = (value: number, percent = false) => metricText({ value, unavailable_reason: null }, percent)
  for (const value of [-0, -Number.EPSILON, -0.000049]) {
    assert.equal(display(value), '0.00')
    assert.equal(display(value, true), '0.00%')
  }
  assert.equal(display(-0.0049), '0.00')
  assert.equal(display(-0.005), '-0.01')
  assert.equal(display(-0.00005, true), '-0.01%')
  assert.equal(display(0.125, true), '12.50%')
  assert.equal(display(Number.NaN), '—')
})

test('calendar displays saved monthly values without inventing missing months', () => {
  const mapped = calendarMatrix([{kind:'monthly',period:'2021-01',net_return:0.125}, {kind:'monthly',period:'2021-03',net_return:null}, {kind:'yearly',period:'2021',net_return:0.3}])
  assert.deepEqual(mapped.years, ['2021'])
  assert.equal(mapped.z[0][0], 0.125)
  assert.equal(mapped.z[0][1], null)
  assert.equal(mapped.z[0][2], null)
})

test('allocation precision is exact and invalid text is never rounded', () => {
  assert.equal(percentBps('33.33'), 3333)
  assert.equal(percentBps('100'), 10000)
  assert.equal(percentBps('0.15'), 15)
  for (const value of ['33.333', '-1', '101', '1e2', 'NaN', '', '0x10']) assert.equal(percentBps(value), null)
  assert.equal(percentBps('33.33')! + percentBps('33.33')! + percentBps('33.34')!, 10000)
})
test('deep link pins exact source and candidate; missing metrics are not zero', () => {
  assert.deepEqual(sourceSearch({ run_id: 'old', candidate_id: 's:parameter_matrix:n_900', result_hash: 'a', parameter_hash: 'b', data_version: 'c' }),
    { runId: 'old', backtestId: 's:parameter_matrix:n_900' })
  assert.equal(metricText({ value: null, unavailable_reason: 'zero_variance' }), '—')
  assert.equal(metricText({ value: 0, unavailable_reason: null }, true), '0.00%')
})
test('readable parameter names preserve values and never infer fast/slow from IDs', () => {
  assert.equal(candidateParameterLabel({ candidate_id: 's:parameter_matrix:x', label: 's:parameter_matrix:x', parameters: { weekday: 'friday', month_week: 1 } }), '月內週次 = 1 · 星期 = 五')
  assert.equal(candidateParameterLabel({ candidate_id: 's:parameter_matrix:m_50_n_10', label: '', parameters: { m: 50, n: 10 } }), 'm = 50 · n = 10')
  assert.equal(candidateParameterLabel({ candidate_id: 's:single_backtest:fixed', label: '', parameters: {}, parameter_status: 'fixed' }, false), 'Fixed configuration (no parameter matrix)')
  assert.equal(candidateParameterLabel({ candidate_id: 's:single_backtest:fixed', label: '', parameters: {}, parameter_status: 'unavailable' }), '參數詳情未提供')
  assert.equal(candidateParameterLabel({ candidate_id: 's:parameter_matrix:n_900', label: '', parameters: {} }), '參數詳情未提供')
})
test('equal allocation totals exactly 100% for all supported source counts', () => {
  assert.deepEqual(equalAllocationPercents(3), ['33.34', '33.33', '33.33'])
  for (let count = 1; count <= 32; count++) {
    const parts = equalAllocationPercents(count).map(percentBps)
    assert.equal(parts.length, count)
    assert.ok(parts.every(value => value !== null && value > 0))
    assert.equal(parts.reduce<number>((sum, value) => sum + value!, 0), 10000)
  }
  for (const count of [0, -1, 1.5, 33, NaN, Infinity]) assert.deepEqual(equalAllocationPercents(count), [])
})

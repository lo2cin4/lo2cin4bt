import assert from 'node:assert/strict'
import test from 'node:test'
import { percentBps, sourceSearch, metricText, candidateParameterLabel, equalAllocationPercents } from '../src/pages/compositionModel.ts'

test('allocation precision is exact and invalid text is never rounded', () => {
  assert.equal(percentBps('33.33'), 3333)
  assert.equal(percentBps('100'), 10000)
  for (const value of ['33.333', '-1', '101', '1e2', 'NaN', '', '0x10']) assert.equal(percentBps(value), null)
  assert.equal(percentBps('33.33')! + percentBps('33.33')! + percentBps('33.34')!, 10000)
})
test('deep link pins exact source and candidate; missing metrics are not zero', () => {
  assert.deepEqual(sourceSearch({ run_id: 'old', candidate_id: 's:parameter_matrix:n_900', result_hash: 'a', parameter_hash: 'b', data_version: 'c' }),
    { runId: 'old', backtestId: 's:parameter_matrix:n_900' })
  assert.equal(metricText({ value: null, unavailable_reason: 'zero_variance' }), '—')
  assert.equal(metricText({ value: 0, unavailable_reason: null }, true), '0%')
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

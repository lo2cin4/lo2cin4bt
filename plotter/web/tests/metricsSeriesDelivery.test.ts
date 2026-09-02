import assert from 'node:assert/strict'
import test from 'node:test'

import {
  chunkMetricsSeriesIds,
  mergeMetricsSeriesPayloads,
  shouldConfirmMetricsSeriesSelection,
} from '../src/metricsSeriesDelivery.ts'

test('curve selection warns only when the total exceeds ten', () => {
  assert.equal(shouldConfirmMetricsSeriesSelection(Array.from({ length: 10 }, (_, index) => `c-${index}`)), false)
  assert.equal(shouldConfirmMetricsSeriesSelection(Array.from({ length: 11 }, (_, index) => `c-${index}`)), true)
})

test('curve delivery has no total cap but keeps each request within eight unique candidates', () => {
  const candidateIds = [
    ...Array.from({ length: 19 }, (_, index) => `c-${index}`),
    'c-0',
  ]
  const batches = chunkMetricsSeriesIds(candidateIds)

  assert.deepEqual(batches.map((batch) => batch.length), [8, 8, 3])
  assert.equal(new Set(batches.flat()).size, 19)
})

test('batched responses merge into one ordered chart payload', () => {
  const merged = mergeMetricsSeriesPayloads([
    {
      run_id: 'run-1',
      series: [{ backtest_id: 'a' }, { backtest_id: 'b' }],
      benchmark_series: { label: 'Benchmark' },
      data_delivery: { point_limit: 2000 },
    },
    {
      run_id: 'run-1',
      series: [{ backtest_id: 'c' }],
      benchmark_series: null,
    },
  ])

  assert.deepEqual(merged.series?.map((item) => item.backtest_id), ['a', 'b', 'c'])
  assert.equal(merged.benchmark_series?.label, 'Benchmark')
  assert.deepEqual(merged.data_delivery, {
    point_limit: 2000,
    candidate_count: 3,
    request_batch_count: 2,
  })
})

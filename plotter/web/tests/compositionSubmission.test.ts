import assert from 'node:assert/strict'
import test from 'node:test'
import { prepareComposition, saveCompositionSubmission, pendingComposition, clearCompositionSubmission } from '../src/pages/compositionSubmission.ts'
import type { CompositionJob } from '../src/pages/compositionModel.ts'

function storage() {
  const values = new Map<string, string>()
  return { getItem: (key: string) => values.get(key) ?? null, setItem: (key: string, value: string) => { values.set(key, value) }, removeItem: (key: string) => { values.delete(key) } } as Storage
}
const job: CompositionJob = { schema_version: 'strategy_composition_job.v1', name: 'Pending', sources: [], config: {
  schema_version: 'strategy_composition.v1', mode: 'initial_only', rebalance_schedule: null, rebalance_fee_bps: 0,
  risk_free_rate_annual: 0.04, rolling_window: 3, rolling_pairs: [], valuation_mode: 'unconverted_return_index',
} }

test('reload retains intent and an unresolved request cannot become a different job', () => {
  const saved = storage()
  const intent = prepareComposition(job, saved)
  saveCompositionSubmission(intent, saved)
  assert.deepEqual(pendingComposition(saved), intent)
  assert.equal(prepareComposition(structuredClone(job), saved).key, intent.key)
  assert.throws(() => prepareComposition({ ...job, name: 'Changed' }, saved))
  clearCompositionSubmission('another-request', saved)
  assert.ok(pendingComposition(saved))
  clearCompositionSubmission(intent.key, saved)
  assert.equal(pendingComposition(saved), null)
  assert.notEqual(prepareComposition(job, saved).key, intent.key)
})

test('storage write failure is surfaced before a request may be sent', () => {
  const saved = storage()
  saved.setItem = () => { throw new Error('quota unavailable') }
  assert.throws(() => saveCompositionSubmission(prepareComposition(job, saved), saved), /quota unavailable/)
})

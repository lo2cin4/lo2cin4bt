import test from 'node:test'
import assert from 'node:assert/strict'
import {cashTargetPlans, cashTargetPlanTraces} from '../src/components/cashTargetPlanModel.ts'

test('distinct same-day plans render explicit signed weights without filling missing assets', () => {
  const plans = cashTargetPlans([
    {session:'2026-01-02',reason:'entry',target_weights:{QQQ:1}},
    {session:'2026-01-02',reason:'entry',target_weights:{QQQ:1}},
    {session:'2026-01-02',reason:'rebalance',target_weights:{GLD:0.5,TLT:-0.5}},
  ])
  const traces = cashTargetPlanTraces(plans)
  assert.equal(plans.length,2)
  assert.equal(new Set(traces[0].x).size,2)
  const qqq=traces.find(trace=>trace.name==='QQQ')
  const tlt=traces.find(trace=>trace.name==='TLT')
  assert.deepEqual(qqq.y,[1,null])
  assert.deepEqual(tlt.y,[null,-0.5])
  assert.ok(traces.every(trace=>trace.type==='bar'))
})

test('same-day timestamps distinguish plans and remain visible in hover', () => {
  const row = (prepared_at, target_weights={QQQ:1}) => ({session:'2015-01-16',reason:'entry',prepared_at,target_weights})
  const plans = cashTargetPlans([
    row('1421442000000000000'), row('1421418600000000000', {GLD:.5,TLT:.5}),
    row('1421442000000000000'), row('1421418600000000000'), row(undefined),
  ])
  assert.equal(plans.length,4)
  assert.deepEqual(plans.map(p=>p.preparedAt),['1421418600000000000','1421418600000000000','1421442000000000000',''])
  assert.equal(plans[2].sourceRows.length,2)
  const trace=cashTargetPlanTraces(plans)[0]
  assert.match(trace.hovertemplate,/%\{customdata\[2\]\}/)
  assert.equal(trace.customdata[0][2],'2015-01-16 14:30 UTC')
  assert.equal(trace.customdata[3][2],'')
})

test('saved nanosecond timestamps retain precision and display UTC',()=>{
  const plans=cashTargetPlans(['1421442000000000001','1421418600000000000','1421442000000000000'].map(prepared_at=>({session:'2015-01-16',prepared_at,target_weights:{QQQ:1}})))
  assert.deepEqual(plans.map(p=>p.preparedAt),['1421418600000000000','1421442000000000000','1421442000000000001'])
  assert.deepEqual(cashTargetPlanTraces(plans)[0].customdata.map(d=>d[2]),['2015-01-16 14:30 UTC','2015-01-16 21:00 UTC','2015-01-16 21:00:00.000000001 UTC'])
})

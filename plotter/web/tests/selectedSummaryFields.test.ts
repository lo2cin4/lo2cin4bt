import assert from 'node:assert/strict'
import {summaryMetric, summaryExposure, summaryMeanReturn, publishedRanking,compareOverviewObjective} from '../src/components/selectedSummaryFields.ts'

assert.equal(summaryMetric({available:true,statistics:{recovery_factor:0}},'recovery_factor').value,0)
assert.equal(summaryMetric({available:true,statistics:{recovery_factor:null,recovery_factor_reason:'no_negative_drawdown'}},'recovery_factor').reason,'no_negative_drawdown')
assert.equal(summaryExposure({available:true,exposure:{available:true,value:0,unit:'fraction',definition:'clipped_union_held_duration_over_scored_observation_duration.v1',reason:null}}).value,0)
assert.equal(summaryExposure({available:true,exposure:{available:true,value:2}}).value,null)
const trade={available:true,statistics:{completed_count:2},cycle_metrics:{sample_count:2,mean_net_cycle_return_fraction:{unit:'fraction',value:0.02,reason:null,denominator:2}}}
assert.equal(summaryMeanReturn(trade,true).value,0.02)
assert.equal(summaryMeanReturn({...trade,statistics:{completed_count:0}},true).value,null)
assert.equal(summaryMeanReturn(trade,false).value,null)
const rows=[{backtest_id:'a',label:'A',sharpe:3,sortino:0},{backtest_id:'b',label:'B',sharpe:2,sortino:null},
  {backtest_id:'c',label:'C',sharpe:1,sortino:null},{backtest_id:'d',label:'D',sharpe:0,sortino:4},{backtest_id:'e',label:'E',sharpe:null,sortino:4}]
const payload={rows,categories:{top_3_sharpe:['a','b','c'],top_3_sortino:['e','d','a']}}
assert.deepEqual(publishedRanking(payload,'top_3_sortino'),['e','d','a'])
assert.deepEqual(publishedRanking(payload,'top_3_sharpe'),['a','b','c'])
assert.deepEqual(publishedRanking({...payload,categories:{top_3_sortino:[]}},'top_3_sortino'),[])
const sortinoRows=rows.filter(row=>publishedRanking(payload,'top_3_sortino').includes(row.backtest_id)).sort((a,b)=>compareOverviewObjective(a,b,'sortino'))
assert.deepEqual(sortinoRows.slice(0,2).map(row=>row.backtest_id),['d','e'])
assert.deepEqual([...rows].sort((a,b)=>compareOverviewObjective(a,b,'sortino')).map(row=>row.backtest_id),['d','e','a','b','c'])

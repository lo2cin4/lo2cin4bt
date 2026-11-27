import assert from 'node:assert/strict'
import {summaryMetric, summaryExposure, summaryMeanReturn, publishedRanking,compareOverviewObjective,overviewRankedRows} from '../src/components/selectedSummaryFields.ts'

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

// Ascending must use candidates outside the saved descending top three.
assert.deepEqual(overviewRankedRows(rows,'sharpe','asc',false).map(row=>row.backtest_id),['d','c','b','a','e'])
assert.deepEqual(overviewRankedRows(rows,'sortino','desc',false).map(row=>row.backtest_id),['d','e','a','b','c'])
assert.deepEqual(overviewRankedRows(rows,'sortino','asc',true).map(row=>row.backtest_id),['a','d','e','b','c'])
const mdd=[{backtest_id:'deep',label:'A',max_drawdown:-0.5},{backtest_id:'small',label:'B',max_drawdown:-0.1},{backtest_id:'zero',label:'C',max_drawdown:0},{backtest_id:'null',label:'D',max_drawdown:null},{backtest_id:'nan',label:'E',max_drawdown:NaN},{backtest_id:'infinite',label:'F',max_drawdown:Infinity}]
assert.deepEqual(overviewRankedRows(mdd,'max_drawdown','desc',true).map(row=>row.backtest_id),['zero','small','deep','null','nan','infinite'])
assert.deepEqual(overviewRankedRows(mdd,'max_drawdown','asc',true).map(row=>row.backtest_id),['deep','small','zero','null','nan','infinite'])
assert.deepEqual(rows.map(row=>row.backtest_id),['a','b','c','d','e'])

const completeRanking=Array.from({length:15},(_,i)=>({backtest_id:String(i),label:String(i),sharpe:i}))
assert.deepEqual(overviewRankedRows(completeRanking,'sharpe','desc',false).map(row=>row.sharpe),[14,13,12,11,10,9,8,7,6,5])
assert.deepEqual(overviewRankedRows(completeRanking,'sharpe','asc',false).map(row=>row.sharpe),[0,1,2,3,4,5,6,7,8,9])
assert.equal(overviewRankedRows(completeRanking,'sharpe','desc',true).length,15)

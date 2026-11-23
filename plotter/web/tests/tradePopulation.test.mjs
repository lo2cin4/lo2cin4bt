import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'
import ts from 'typescript'

const source=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
const excerpt=source.slice(source.indexOf('function isClosedTradeRow'),source.indexOf('type TradeOutcomeSummary'))
const context={asNumber:v=>typeof v==='number'&&Number.isFinite(v)?v:null}
vm.runInNewContext(ts.transpile(excerpt, {module:ts.ModuleKind.None})+'; this.build=buildTradeOutcomeSummary; this.needs=outcomeRowsNeedFetch; this.select=selectedOutcomeRows',context)
const rows=Array.from({length:50},(_,i)=>({trade_return:i<12?0.1:-0.1}))
test('full authoritative population remains atomic across a partial first page',()=>{
  const outcome=context.build(rows,{available:true,closed_trade_count:176,profitable_trade_count:38,losing_trade_count:138,breakeven_trade_count:0},176)
  assert.deepEqual([outcome.closedCount,outcome.winCount,outcome.lossCount,outcome.breakevenCount,outcome.outcomeTotal],[176,38,138,0,176])
  assert.equal(outcome.sampled,true)
})
test('incomplete summary never mixes a full denominator with a page numerator',()=>{
  const outcome=context.build(rows,{available:true,closed_trade_count:176,profitable_trade_count:38},176)
  assert.deepEqual([outcome.closedCount,outcome.winCount,outcome.lossCount,outcome.outcomeTotal],[50,12,38,50])
  assert.equal(outcome.sampled,true)
})
test('zero, small positive and negative returns keep Rust sign semantics',()=>{
  const outcome=context.build([{trade_return:0},{trade_return:1e-14},{trade_return:-1e-14}],null,3)
  assert.deepEqual([outcome.winCount,outcome.lossCount,outcome.breakevenCount],[1,1,1])
  assert.equal(outcome.sampled,false)
})
test('full bounded distribution is independent of table pagination and respects cap',()=>{
  const full=Array.from({length:176},(_,i)=>({trade_return:i<38?0.1:-0.1}))
  assert.equal(context.needs(176,rows),true)
  assert.equal(context.needs(501,rows),false)
  const page={rows:full,pagination:{total_rows:176}}
  const selected=context.select(rows,page,176)
  for(const tablePage of [1,2,10]){
    assert.equal(context.build(selected,null,176).outcomeTotal,176,`table page ${tablePage}`)
  }
  assert.equal(context.select(rows,{rows:full.slice(0,100),pagination:{total_rows:176}},176),rows)
})

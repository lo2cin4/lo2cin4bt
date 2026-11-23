import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'

import * as frontendTruth from '../src/frontendTruth.js'

const source=readFileSync(new URL('../src/tradeMarkers.ts',import.meta.url),'utf8')
const context={exports:{},require:(specifier)=>{if(specifier==='./frontendTruth.js')return frontendTruth;throw new Error(`Unexpected require: ${specifier}`)}}
vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022}}).outputText,context)
const {loadPortfolioMarkerRows,buildTradeMarkerTraces}=context.exports
const rows=Array.from({length:1001},(_,i)=>({Time:i===1000?'2026-10-23':`2020-01-${String(i%28+1).padStart(2,'0')}`,Action:i%2?'sell':'buy',Asset:'BTCUSDT'}))
test('complete marker population is independent of table page and crosses API page boundaries',async()=>{
  const pages=[]
  const result=await loadPortfolioMarkerRows(async page=>{pages.push(page);return {rows:rows.slice((page-1)*500,page*500),pagination:{page,total_rows:rows.length}}},rows.length)
  assert.deepEqual(pages,[1,2,3]);assert.equal(result.length,1001);assert.equal(result.at(-1).Time,'2026-10-23')
  const equitySeries=[{time:'2020-01-01',value:1},{time:'2026-10-23',value:2}]
  const traces=buildTradeMarkerTraces({equitySeries,tradeRows:result,equityScale:'linear',chartValue:v=>v,language:'en'})
  assert.ok(traces.some(t=>t.x.includes('2026-10-23')))
})
test('rejects incomplete or changing pages rather than showing partial as complete',async()=>{
  await assert.rejects(loadPortfolioMarkerRows(async()=>({rows:rows.slice(0,10),pagination:{page:1,total_rows:1001}}),1001))
  await assert.rejects(loadPortfolioMarkerRows(async()=>({rows:rows.slice(0,500),pagination:{page:1,total_rows:999}}),1001))
})
test('portfolio chart uses its own saved marker data rather than table page',()=>{
  const page=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
  const chart=page.slice(page.indexOf('const portfolioTradeMarkerTraces'),page.indexOf('const rebalanceRows',page.indexOf('const portfolioTradeMarkerTraces')))
  assert.match(chart,/privateTradeRows\(markerRows, mosaic, assetNames\)/)
  assert.doesNotMatch(chart,/allocationChangeRows|holdingsPage/)
  assert.match(page,/enabled:showTradeMarkers && markerTotal !== null/)
})

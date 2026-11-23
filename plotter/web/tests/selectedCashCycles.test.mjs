import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import path from 'node:path'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
import * as validators from '../src/components/cashAnalysisContext.ts'
const source=readFileSync(new URL('../src/components/SelectedCashCycles.tsx',import.meta.url),'utf8')
let reply={},queries=[]
const context={exports:{},React,require:name=>name==='@tanstack/react-query'?{useQuery:options=>{queries.push(options);return reply}}:name==='../api'?{api:{cashAnalysis:(run,candidate)=>({run,candidate})}}:name==='./cashAnalysisContext'?validators:name==='./InfoHint'?{InfoHint:()=>'?'}:{ResultSource:()=>null}}
vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
const {cashCycleValues,SelectedCashCycles}=context.exports
const render=(detail,overview,runId,candidateId,analysis,status={})=>{queries=[];reply={data:analysis,isFetching:false,error:null,...status};return renderToStaticMarkup(React.createElement(SelectedCashCycles,{detailQuery:{data:detail,isFetching:false},overview,runId,candidateId,language:'zh-Hant'}))}

const hasCashCycleEvidence = Boolean(process.env.ATTRIBUTION_EVIDENCE_DIR && process.env.CASH_ANALYSIS_EVIDENCE_DIR)
test('selected cash cycles preserve native values, reject mixed identities and avoid bulk queries',{skip:!hasCashCycleEvidence && 'ATTRIBUTION_EVIDENCE_DIR and CASH_ANALYSIS_EVIDENCE_DIR not set'},()=>{
  const read=(root,file)=>JSON.parse(readFileSync(path.join(root,file),'utf8').replace(/^\uFEFF/,'')).payload
  for(const id of ['10','11']){
    const detail=read(process.env.ATTRIBUTION_EVIDENCE_DIR,`case-${id}-detail-0.json`),overview=read(process.env.ATTRIBUTION_EVIDENCE_DIR,`case-${id}-overview.json`),analysis=read(process.env.CASH_ANALYSIS_EVIDENCE_DIR,`case-${id}-detail-0-cash-analysis.json`)
    const rid=detail.run_id,cid=detail.backtest_id,before=JSON.stringify(analysis),value=cashCycleValues(detail,overview,analysis,rid,cid)
    assert.equal(value.count,id==='10'?169:0);assert.equal(value.win,analysis.trade.cycle_metrics.completed_cycle_win_fraction.value);assert.equal(value.pf,analysis.trade.statistics.profit_factor)
    let html=render(detail,overview,rid,cid,analysis);assert.equal(queries.length,1);assert.equal(queries[0].enabled,true);assert.equal(queries[0].queryKey[1],rid);assert.equal(queries[0].queryKey[2],cid)
    if(id==='10'){assert.match(html,/36\.09%/);assert.match(html,/1\.66/)}else{assert.match(html,/尚無已平倉週期/);assert.doesNotMatch(html,/未提供|<span>PF<\/span>|已平倉週期勝率/);assert.match(html,/<strong title="0">0<\/strong>/);assert.equal(value.win,null);assert.equal(value.pf,null)}
    assert.equal(cashCycleValues(detail,overview,{...analysis,candidate_id:'other'},rid,cid),null)
    assert.equal(cashCycleValues(detail,overview,analysis,rid,'other'),null)
    html=render(detail,overview,rid,'other',analysis);assert.equal(queries[0].enabled,false);assert.match(html,/未提供/);assert.doesNotMatch(html,/36\.09%/)
    html=render(detail,overview,rid,cid,analysis,{isFetching:true});assert.match(html,/載入/);assert.doesNotMatch(html,/36\.09%/)
    html=render(detail,overview,rid,cid,analysis,{error:new Error('private diagnostic')});assert.doesNotMatch(html,/private diagnostic|36\.09%/)
    assert.equal(JSON.stringify(analysis),before)
  }
  const native=read(process.env.ATTRIBUTION_EVIDENCE_DIR,'case-00-detail-0.json');assert.equal(cashCycleValues(native,{},null,native.run_id,native.backtest_id),null)
  const page=readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx',import.meta.url),'utf8')
  assert.match(page,/cashOverview \|\| nativeOverview \|\| \(minWinRate/);assert.match(page,/cashOverview \|\| \(minTradeCount/)
  assert.match(page, /\{!cashOverview && <div className="snapshot-meta-pill">\s*<span className="snapshot-meta-label">\{nativeOverview \? metricLabel\(language, 'Observation End'\)/)
  assert.match(page, /\{!cashOverview && <div className="kpi-panel(?: strategy-rules-panel)?">\s*<div className="kpi-panel-title">\{labelText\(language, 'Strategy Rules'\)/)
  assert.match(page,/nativeSelected \? <SelectedNativeAnalysis/);assert.match(page,/cashOverview && <SelectedCashCycles key=\{`\$\{runId\}:\$\{selectedRow.backtest_id\}`\}/)
})

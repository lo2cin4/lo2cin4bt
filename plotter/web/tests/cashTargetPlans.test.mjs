import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import path from 'node:path'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
import {cashTargetPlans,cashPlanReason,cashPlanTime,sampleCashTargetPlans,cashTargetPlanTraces} from '../src/components/cashTargetPlanModel.ts'
const source=readFileSync(new URL('../src/components/CashTargetPlans.tsx',import.meta.url),'utf8')
const wrapper=({children,title,subtitle})=>React.createElement('section',null,title,subtitle,children)
let state=[],plotted=[],advanced=null
const context={exports:{},React,require:name=>name==='react'?{useMemo:fn=>fn(),useState:initial=>[state.length?state.shift():initial,()=>{}]}:
  name==='./cashTargetPlanModel'?{cashTargetPlans,cashPlanReason,cashPlanTime,sampleCashTargetPlans,cashTargetPlanTraces}:name==='./SectionCard'?{SectionCard:wrapper}:
  name==='./InfoHint'?{InfoHint:()=>'?'}:name==='./LazyPlot'?{Plot:props=>{plotted=props.data;return null}}:name==='../chartTheme'?{makeChartLayout:value=>value,plotConfig:{}}:{ResultSource:({data})=>{advanced=data;return null}}}
vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
const render=(audit,verified=true,page=1,size=10)=>{state=[page,size];return renderToStaticMarkup(React.createElement(context.exports.CashTargetPlans,{audit,verified,language:'zh-Hant'}))}
const rowCount=html=>(html.match(/<tbody>[\s\S]*?<\/tbody>/)?.[0].match(/<tr>/g)||[]).length

test('table displays saved time with timezone without inventing missing time',()=>{
  const html=render([{session:'2015-01-16',prepared_at:'1421418600000000000',target_weights:{GLD:.5,TLT:.5}},{session:'2015-01-16',target_weights:{QQQ:1}}])
  assert.match(html,/14:30 UTC/)
  assert.equal(rowCount(html),2)
})

test('planning-only grouping preserves distinct same-session targets and bounds table DOM',()=>{
  const audit=[{session:'2026-01-01',reason:'entry',target_weights:{A:1,B:0},selection:{selected_assets:['A']}},
    {session:'2026-01-01',reason:'entry',target_weights:{B:0,A:1}},
    {session:'2026-01-01',reason:'entry',target_weights:{A:0,B:1}},
    {session:'2026-01-01',reason:'flatten',target_weights:{A:0,B:0}},
    {session:'2026-01-01',fill_count:1}, {session:'2026-01-02',target_weights:{A:NaN}}]
  assert.equal(cashTargetPlans(audit).length,3)
  assert.equal(cashTargetPlans(audit)[0].sourceRows.length,2)
  assert.equal(render(audit,false),'')
  assert.match(render(audit),/100\.00%/)
  assert.equal(rowCount(render(audit)),3)
  if(process.env.ATTRIBUTION_EVIDENCE_DIR){
    for(const [id,plans,sessions,visible] of [['04',26,13,10],['10',3917,3917,10],['11',6,6,6]]){
      const detail=JSON.parse(readFileSync(path.join(process.env.ATTRIBUTION_EVIDENCE_DIR,`case-${id}-detail-0.json`),'utf8').replace(/^\uFEFF/,'')).payload
      const before=JSON.stringify(detail.rebalance_audit),selected=cashTargetPlans(detail.rebalance_audit)
      assert.equal(selected.length,plans);assert.equal(new Set(selected.map(row=>row.session)).size,sessions)
      assert(selected.every(plan=>plan.sourceRows.every(row=>row.target_weights && typeof row.session==='string')))
      assert.equal(rowCount(render(detail.rebalance_audit)),visible)
      assert.equal(advanced.plans.length,visible);assert.equal(advanced.totalPlans,plans);assert.equal(advanced.page,1)
      const sample=sampleCashTargetPlans(selected)
      assert.equal(sample.length,Math.min(400,plans));assert.equal(sample[0],selected[0]);assert.equal(sample.at(-1),selected.at(-1))
      assert(plotted.every(trace=>trace.x.length===sample.length && trace.y.length===sample.length))
      assert.deepEqual(plotted[0].x,sample.map(plan=>plan.session))
      if(id==='04')assert(plotted.some(trace=>trace.y.some(value=>value<0)))
      if(id==='10'){assert.equal(rowCount(render(detail.rebalance_audit,true,2,50)),50);assert.equal(rowCount(render(detail.rebalance_audit,true,392,10)),7);assert.equal(advanced.plans.length,7);assert.equal(advanced.page,392)}
      assert.equal(JSON.stringify(detail.rebalance_audit),before)
    }
  }
  const page=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
  assert.match(page,/CashTargetPlans key=\{`\$\{runId\}:\$\{backtestId\}`\} audit=\{detail.rebalance_audit\} verified=\{formalAvailable\}/)
  assert.match(page,/<CashFinancialDetailSection runId=\{runId\} backtestId=\{backtestId\}/)
})

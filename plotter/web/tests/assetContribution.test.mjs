import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import path from 'node:path'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'

// Render the shared card in isolation; no router/network/browser or Plotly runtime.
const source=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
const excerpt=source.slice(source.indexOf('export function validCashAttribution'),source.indexOf('function PortfolioBacktestDetail'))
const wrapper=({children,title,subtitle})=>React.createElement('section',null,title,subtitle,children)
const context={exports:{},React,useMemo:fn=>fn(),SectionCard:wrapper,MissingState:({message})=>message,
  Plot:({data})=>React.createElement('div',{'data-chart-assets':data[0].x.join(',')}),
  InfoHint:({body})=>React.createElement('span',{'title':body},'?'),ResultSource:()=>null,
  asNumber:v=>typeof v==='number'&&Number.isFinite(v)?v:null,
  formatMetric:(_,v)=>typeof v==='number'?`${(v*100).toFixed(2)}%`:'n/a',
  labelWithHint:label=>label,makeChartLayout:v=>v,plotConfig:{}}
vm.runInNewContext(ts.transpileModule(excerpt,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS}}).outputText,context)
const identitySource=source.slice(source.indexOf('const CASH_NATIVE_KEYS ='),source.indexOf('export function validCashPerformanceSeries'))
vm.runInNewContext(ts.transpileModule(identitySource,{compilerOptions:{module:ts.ModuleKind.CommonJS}}).outputText,context)
const {validCashAttribution,AssetContributionCard,validCashPerformanceContext}=context.exports

test('verified native attribution gates cash, preserves exact values and legacy columns',()=>{
  const fixture={attribution_source:'original_reducer_cash_flow_and_position_receivable_marks.v1',asset_contribution_rows:[{asset:'TEST',return_contribution:0.123456,contribution_share:1,avg_weight:0,active_days:0}],asset_contribution_summary:{asset_count:1,portfolio_total_return:0.2,total_asset_contribution:0.123456,residual_and_compounding:0.076544}}
  const render=(detail,cash)=>renderToStaticMarkup(React.createElement(AssetContributionCard,{detail,cash,language:'zh-Hant'}))
  assert.equal(validCashAttribution(fixture,true),true)
  assert.equal(validCashAttribution(fixture,false),false)
  assert.equal(validCashAttribution({...fixture,attribution_source:'other'},true),false)
  assert.equal(validCashAttribution({...fixture,asset_contribution_rows:[]},true),false)
  const cash=render(fixture,true),legacy=render(fixture,false)
  assert.match(cash,/12\.35%/);assert.match(cash,/title="0.123456"/)
  assert.doesNotMatch(cash,/平均權重|持有日數|每日目標權重/)
  assert.match(cash,/帳本現金流與持倉估值/);assert.match(legacy,/每日目標權重|平均權重|持有日數/)
  if(process.env.ATTRIBUTION_EVIDENCE_DIR){
    for(const [id,count] of [['10',2],['11',5],['03',0]]){
      const detail=JSON.parse(readFileSync(path.join(process.env.ATTRIBUTION_EVIDENCE_DIR,`case-${id}-detail-0.json`),'utf8').replace(/^\uFEFF/,'')).payload
      const overview=JSON.parse(readFileSync(path.join(process.env.ATTRIBUTION_EVIDENCE_DIR,`case-${id}-overview.json`),'utf8').replace(/^\uFEFF/,'')).payload
      const verified=validCashPerformanceContext(detail,overview,detail.run_id,detail.backtest_id)
      assert.equal(verified,true)
      assert.equal(validCashPerformanceContext(detail,overview,detail.run_id,'different-candidate'),false)
      const before=JSON.stringify(detail)
      assert.equal(validCashAttribution(detail,verified),count>0)
      assert.equal(validCashAttribution(detail,false),false)
      if(count){const html=render(detail,true);assert.equal((html.match(/<tbody>[\s\S]*?<\/tbody>/)?.[0].match(/<tr>/g)||[]).length,count)}
      assert.equal(JSON.stringify(detail),before)
    }
  }
  assert.match(source,/validCashAttribution\(detail,formalAvailable\)/)
  assert.match(source,/<AssetContributionCard detail=\{detail\} language=\{language\} \/>/)
})
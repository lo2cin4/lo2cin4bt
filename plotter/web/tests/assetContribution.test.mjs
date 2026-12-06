import {validCashPerformanceContext} from '../src/components/cashAnalysisContext.ts'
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
const {validCashAttribution,AssetContributionCard}=context.exports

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
  assert.match(source,/<AssetContributionCard detail=\{detail\} language=\{language\} mosaic=\{mosaic\} assets=\{assetNames\} \/>/)
})

test('Mosaic keeps distinct asset categories and their numeric values',()=>{
  const detail={asset_contribution_rows:[{asset:'AAA',return_contribution:0.2,contribution_share:0.6},{asset:'BBB',return_contribution:-0.1,contribution_share:0.4}]}
  const render=mosaic=>renderToStaticMarkup(React.createElement(AssetContributionCard,{detail,language:'en',mosaic}))
  assert.match(render(false),/data-chart-assets="AAA,BBB"/)
  assert.match(render(true),/data-chart-assets="Asset 1,Asset 2"/)
  assert.match(render(true),/20\.00%/)
  assert.match(render(true),/-10\.00%/)
})

test('trade-marker privacy projection retains financial values and restores source names',()=>{
  const plotSource=readFileSync(new URL('../src/components/LazyPlot.tsx',import.meta.url),'utf8')
  const helper=plotSource.slice(plotSource.indexOf('export function privateTradeRows'),plotSource.indexOf('function resolvePlotlyComponent'))
  const sandbox={exports:{}}
  vm.runInNewContext(ts.transpileModule(helper,{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022}}).outputText,sandbox)
  const rows=[{asset:'ZZZ',target_weight:-0.5},{Asset:'AAA',target_weight:0.8}]
  const projected=sandbox.exports.privateTradeRows(rows,true)
  assert.equal(projected[0].Asset,'Asset 2'); assert.equal(projected[1].Asset,'Asset 1')
  assert.equal(projected[0].target_weight,-0.5); assert.equal(projected[1].target_weight,0.8)
  assert.equal(sandbox.exports.privateTradeRows(rows,false),rows)
  assert.equal(rows[0].asset,'ZZZ')
  assert.equal(sandbox.exports.privateTradeRows([rows[0]],true,['AAA','ZZZ'])[0].Asset,'Asset 2')
})

test('results sort by execution time and preserve descriptive labels',()=>{
  const router=readFileSync(new URL('../src/router.tsx',import.meta.url),'utf8')
  const excerpt=router.slice(router.indexOf('export function runNavigationOption'),router.indexOf('export function candidateDisplayOptions'))
  const sandbox={exports:{},runShortId:()=>''}
  vm.runInNewContext(ts.transpileModule(excerpt,{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022}}).outputText,sandbox)
  const runs=[{run_id:'z',created_at:null},{run_id:'b',created_at:'2026-01-01T00:00:00Z'},{run_id:'a',created_at:'2026-01-01T00:00:00Z'},{run_id:'latest',created_at:'2026-02-01T00:00:00Z'}]
  assert.equal(Array.from(sandbox.exports.sortRunsByCreatedAt(runs),r=>r.run_id).join(','),'latest,a,b,z')
  const option=sandbox.exports.runNavigationOption({run_id:'20261116_abc',created_at:'2026-11-16T10:42:00Z',strategy_summary:{display_label:'Alpha'},navigation_candidates:[{parameters:{period:50}}]},'en')
  assert.match(option.shortLabel,/2026-11-16 10:42.*Alpha.*period=50.*#abc/)
  assert.equal(option.value,'20261116_abc')
  const labelFor = (fields, language) => sandbox.exports.runNavigationOption({
    run_id: 'verified-run', strategy_summary: {display_label: 'Saved strategy'}, ...fields,
  }, language).label
  const ledger = {result_type: 'cash_ledger_only', candidate_count: 1}
  assert.match(labelFor(ledger, 'zh-Hant'), /(?:^| \| )1組(?: \| |$)/)
  assert.match(labelFor(ledger, 'en'), /(?:^| \| )1 candidate(?: \| |$)/)
  assert.match(labelFor({candidate_count: 1, single_candidate_parameters: {period: 50}}, 'zh-Hant'), /period=50 \| 1組/)
  assert.match(labelFor({candidate_count: 20}, 'zh-Hant'), /(?:^| \| )20組(?: \| |$)/)
  assert.match(labelFor({candidate_count: 20}, 'en'), /(?:^| \| )20 candidates(?: \| |$)/)
  assert.match(option.label, /(?:^| \| )1 candidate(?: \| |$)/)
  const fallback=sandbox.exports.unlistedRunLabel({runId:'20261116_abc',language:'en',detailMatches:true,detailSummary:{name:'Alpha'},overviewMatches:false,pending:false})
  assert.match(fallback,/2026-11-16.*Alpha.*#abc/)
  const legacy=sandbox.exports.runNavigationOption({run_id:'20261116_abc',created_at:'2026-11-16T10:42:00Z',display_label:'2026-11-16 | Alpha',strategy_summary:{display_label:'2026-11-16 | Alpha'}},'en')
  assert.equal((legacy.shortLabel.match(/2026-11-16/g)||[]).length,1)
  const authored=sandbox.exports.runNavigationOption({run_id:'20261116_abc',created_at:'2026-11-16T10:42:00Z',strategy_summary:{display_label:'2020-01-01 | Alpha'}},'en')
  assert.match(authored.shortLabel,/2020-01-01 \| Alpha/)
})

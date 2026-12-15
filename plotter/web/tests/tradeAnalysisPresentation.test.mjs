import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
import * as frontendTruth from '../src/frontendTruth.js'

const load=(file,dependencies={})=>{
  const context={exports:{},React,Intl,require:name=>dependencies[name]}
  vm.runInNewContext(ts.transpileModule(readFileSync(new URL(file,import.meta.url),'utf8'),{
    compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020},
  }).outputText,context)
  return context.exports
}
const percentage=load('../src/components/perpetualPercentage.ts')
let plots=[]
const dependencies={
  '../frontendTruth.js':frontendTruth,
  './InfoHint':{InfoHint:({label,body})=>React.createElement('span',{title:label},body)},
  './LazyPlot':{Plot:props=>{plots.push(props);return null}},
  '../chartTheme':{makeChartLayout:value=>value,plotConfig:{}},
  './perpetualPercentage':percentage,
  './AnalysisDiagram':load('../src/components/AnalysisDiagram.tsx'),
  './metricPresentation':load('../src/components/metricPresentation.ts'),
}
dependencies['./SharedTradeOutcome']=load('../src/components/SharedTradeOutcome.tsx',dependencies)
const {PerpetualPercentageAnalysis}=load('../src/components/PerpetualPercentageAnalysis.tsx',dependencies)
const {PerpetualTradeAnalysisCharts}=load('../src/components/PerpetualTradeAnalysisCharts.tsx',dependencies)
const hash='sha256:'+'a'.repeat(64)
const fixture=(cash=false)=>({
  schema_version:cash?'cash_trade_report.v1':'perpetual_trade_report.v1',source_hash:hash,cycle_row_count:6,
  statistics:{completed_count:5,winning_count:3,losing_count:2,breakeven_count:0},
  cycle_metrics:{mean_net_cycle_return_fraction:{value:0.15}},positive_gini:0.73,
  positive_lorenz:{positive_cycle_count:3,display_points:[{cycle_fraction:0,profit_fraction:0},{cycle_fraction:0.4,profit_fraction:0.1},{cycle_fraction:1,profit_fraction:1}]},
  percentage_analysis:{available:true,reason:null,
    definition:cash?'cash_cycle_native_net_over_opening_gross_consideration.v1':'cycle_net_including_fees_funding_over_opening_notional.v1',
    source_hashes:cash?{cycles:hash,fills:hash,financial:hash}:{cycles:hash,fills:hash,journal:hash},
    completed_count:5,cycle_row_count:6,fill_row_count:13,mean_net_fraction:0.15,
    mean_winning_fraction:0.38,mean_losing_fraction:-0.12,audit_samples:[],
    histogram:[{lower_fraction:-0.3,upper_fraction:0,count:2},{lower_fraction:0,upper_fraction:0.2,count:2},{lower_fraction:0.2,upper_fraction:8,count:1}],
    acf:{available:true,reference_band:0.87,points:[{lag:1,correlation:-0.3},{lag:2,correlation:0.2},{lag:3,correlation:-0.1}]},
  },
})
const plain=value=>JSON.parse(JSON.stringify(value))
const render=(Component,report,language='zh-Hant')=>{
  plots=[]
  const rendered=[],errors=[]
  const html=renderToStaticMarkup(React.createElement(Component,{report,language,verifiedSourceHashes:[hash],onRendered:kind=>rendered.push(kind),onError:()=>errors.push(true)}))
  return {html,rendered,errors}
}

test('cash and perpetual render saved means, counts, complete histogram tail and all ACF data',()=>{
  for(const cash of [false,true]){
    const report=fixture(cash),before=JSON.stringify(report),p=report.percentage_analysis
    const {html,rendered,errors}=render(PerpetualPercentageAnalysis,report)
    assert.match(html,/已平倉 5 筆 · 成交 13 筆/)
    assert.match(html,/\+38\.00%/);assert.match(html,/-12\.00%/)
    assert.match(html,/<details[^>]*data-testid="trade-percentage-method"/)
    assert.match(html,cash?/非帳戶、含股息或保證金報酬/:/含費用及資金費/)
    assert.equal(plots.length,2)
    assert.deepEqual(plain(plots[0].data[0].y),p.histogram.map(bin=>bin.count))
    assert.deepEqual(plain(plots[0].data[0].x),[0,1,2])
    assert.match(plots[0].data[0].customdata.at(-1),/800\.00%/)
    assert.deepEqual(plain(plots[1].data[0].x),p.acf.points.map(point=>point.lag))
    assert.deepEqual(plain(plots[1].data[0].y),p.acf.points.map(point=>point.correlation))
    assert.deepEqual(plain(plots[1].data[1].y),[0.87,0.87,0.87])
    assert.deepEqual(plain(plots[1].data[2].y),[-0.87,-0.87,-0.87])
    plots.forEach(plot=>{plot.onInitialized();plot.onUpdate();plot.onError()})
    assert.deepEqual(rendered,['percentage','percentage','acf','acf']);assert.equal(errors.length,2)
    assert.equal(JSON.stringify(report),before)
  }
})

test('outcome counts, full Lorenz points, Gini and chart callbacks remain bound to report',()=>{
  const report=fixture(),before=JSON.stringify(report)
  const {html,rendered,errors}=render(PerpetualTradeAnalysisCharts,report,'en')
  assert.match(html,/0\.73/);assert.match(html,/Concentration method/)
  assert.deepEqual(plain(plots[0].data[0].values),[3,2,0])
  assert.deepEqual(plain(plots[1].data[0].x),report.positive_lorenz.display_points.map(point=>point.cycle_fraction))
  assert.deepEqual(plain(plots[1].data[0].y),report.positive_lorenz.display_points.map(point=>point.profit_fraction))
  plots.forEach(plot=>{plot.onInitialized();plot.onUpdate();plot.onError()})
  assert.deepEqual(rendered,['outcome','outcome','lorenz','lorenz']);assert.equal(errors.length,2)
  assert.equal(JSON.stringify(report),before)
})

test('missing and zero populations retain reasons and never invent mean values or charts',()=>{
  const missing=fixture();missing.percentage_analysis={available:false,reason:'opening_evidence_not_generated'}
  assert.match(render(PerpetualPercentageAnalysis,missing).html,/未提供正式開倉部分來源/);assert.equal(plots.length,0)
  const zero=fixture();Object.assign(zero.statistics,{completed_count:0,winning_count:0,losing_count:0,breakeven_count:0});zero.cycle_row_count=0
  Object.assign(zero.percentage_analysis,{completed_count:0,cycle_row_count:0,fill_row_count:0,mean_winning_fraction:null,mean_losing_fraction:null,histogram:[],acf:{available:false,reason:'no_completed_cycles'}})
  const {html}=render(PerpetualPercentageAnalysis,zero)
  assert.match(html,/已平倉 0 筆 · 成交 0 筆/);assert.match(html,/沒有盈利交易/);assert.match(html,/沒有虧損交易/)
  assert.match(html,/沒有已平倉交易/);assert.equal(plots.length,0)
  zero.positive_lorenz=null;zero.positive_gini=null;zero.positive_lorenz_reason='no_positive_pnl'
  const outcomes=render(PerpetualTradeAnalysisCharts,zero).html
  assert.match(outcomes,/暫無勝負分佈圖/);assert.match(outcomes,/沒有已平倉盈利交易/);assert.equal(plots.length,0)
})

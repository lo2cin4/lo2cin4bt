import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
import {formatTwoDecimals} from '../src/frontendTruth.js'
const transpile=(source,context)=>vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022}}).outputText,context)
const visualSource=readFileSync(new URL('../src/components/BacktestAnalysisVisuals.tsx',import.meta.url),'utf8').replace(/^import .*$/gm,'')
const common={React,exports:{},Plot:()=>null,makeChartLayout:x=>x,plotConfig:{}}
transpile(visualSource,common)
const {DrawdownChart,MonthlyReturnHeatmap,DrawdownSummary,TradeSummary}=common.exports
const histSource=readFileSync(new URL('../src/components/PerpetualPercentageAnalysis.tsx',import.meta.url),'utf8')
const hist=histSource.slice(histSource.indexOf('function returnSampleBins'),histSource.indexOf('/** Display native aggregates'))
const hctx={React,exports:{},Plot:()=>null,makeChartLayout:x=>x,plotConfig:{},Intl,formatTwoDecimals}
transpile(hist,hctx)
test('drawdown/month maps fractions, zero and missing values without changing them; callbacks retained',()=>{
 let ready=0,errors=0; const cb={onRendered:()=>ready++,onError:()=>errors++}
 const chart=DrawdownChart({x:['a','b','c'],y:[-.25,0,null],language:'en',...cb})
 assert.deepEqual(Array.from(chart.props.data[0].y),[-.25,0,null]); assert.equal(chart.props.data.length,1); chart.props.onInitialized(); chart.props.onUpdate();chart.props.onError();assert.equal(ready,2);assert.equal(errors,1)
 const highlighted=DrawdownChart({x:['2000-01-01','2018-12-24','2019-03-15'],y:[-.14,-.1663,0],range:['2015-04-24','2019-03-15'],trough:{x:'2018-12-24',y:-.1663,text:'Maximum drawdown trough'},language:'en',...cb})
 assert.equal(highlighted.props.layout.shapes[0].x0,'2015-04-24'); assert.equal(highlighted.props.layout.shapes[0].x1,'2019-03-15')
 assert.equal(highlighted.props.data.length,2); assert.equal(highlighted.props.data[1].x[0],'2018-12-24'); assert.equal(highlighted.props.data[1].y[0],-.1663)
 const heat=MonthlyReturnHeatmap({years:['2025'],months:['Jan','Feb','Mar'],values:[[.25],[0],[null]],language:'en',...cb})
 assert.deepEqual(heat.props.data[0].z.map(row=>Array.from(row)).flat(),[.25,0,null]); assert.equal(heat.props.data[0].hoverongaps,false); heat.props.onInitialized();heat.props.onError();assert.equal(ready,3);assert.equal(errors,2)
})
test('binned and sampled percentage distributions share units while preserving raw fractions and callbacks',()=>{
 let ready=0,errors=0; const cb={language:'en',onRendered:()=>ready++,onError:()=>errors++}
 const bin=hctx.exports.SharedReturnHistogram({...cb,histogram:[{lower_fraction:-.1,upper_fraction:0,count:2},{lower_fraction:0,upper_fraction:.25,count:1}]})
 const sample=hctx.exports.SharedReturnHistogram({...cb,samples:[-.1,0,.25]})
 const nearZero=hctx.exports.SharedReturnHistogram({...cb,histogram:[{lower_fraction:-0.00001,upper_fraction:0.0001,count:1}]})
 assert.equal(nearZero.props.data[0].customdata[0],'0.00% → 0.01%')
 assert.equal(bin.props.data[0].type,'bar');assert.match(bin.props.data[0].customdata[0],/10\.00%/);assert.equal(sample.props.data[0].type,'histogram');assert.deepEqual(Array.from(sample.props.data[0].x),[-.1,0,.25]);assert.equal(sample.props.data[0].xbins.size,.1);assert.equal(sample.props.data[0].xbins.start,-.1);assert.ok(sample.props.data[0].xbins.end>.25);assert.equal(bin.props.data[0].marker.color,sample.props.data[0].marker.color)
 bin.props.onInitialized();sample.props.onUpdate();bin.props.onError();assert.equal(ready,2);assert.equal(errors,1)
})
test('shared summary displays missing, zero, negative and source labels without substitutions',()=>{
 const metric=(label,value)=>({label,value})
 const html=renderToStaticMarkup(React.createElement(DrawdownSummary,{maximum:metric('MDD','-25.00%'),opening:metric('Opening','—'),terminal:metric('Terminal','0'),period:metric('Return','0.00%'),average:metric('Episode','—'),recovery:metric('Recovery','1.2')}))
 assert.match(html,/-25\.00%/);assert.match(html,/Opening/);assert.match(html,/—/);assert.match(html,/0\.00%/)
 const trade=renderToStaticMarkup(React.createElement(TradeSummary,{basis:'Closed',items:[{key:'mean',label:'Mean',value:'—'},{key:'factor',label:'Saved basis',value:'0'}]}))
 assert.match(trade,/Saved basis/);assert.match(trade,/—/);assert.match(trade,/>0</)
})

test('benchmark view preserves fraction, zero, missing and source-specific labels',()=>{
 const s=readFileSync(new URL('../src/components/AccountBenchmark.tsx',import.meta.url),'utf8')
 const part=s.slice(s.indexOf('export const nativeNumber'),s.indexOf('export function useNativeBenchmark'))+s.slice(s.indexOf('export function benchmarkBarGeometry'),s.indexOf('export function AccountBenchmarkSummary'))+s.slice(s.indexOf('type ComparisonMetric'),s.indexOf('export function pairedAccountTraces'))
 const ctx={React,exports:{},Intl,InfoHint:()=>null,metricTone:()=>'',signedDifference:v=>v==null?'—':`${(v*100).toFixed(2)}%`}
 transpile(part,ctx)
 const metric=value=>({value}), metrics={total_return:metric(-.25),cagr:metric(0),sharpe:metric(null),calmar:metric(1.2)}
 for(const source of ['account','reference']){
  const html=renderToStaticMarkup(React.createElement(ctx.exports.BenchmarkComparisonView,{language:'en',source,primary:{total_return:.25,cagr:0,sharpe:0,calmar:null},metrics,excess:{total_return:null,cagr:null},informationRatio:metric(null)}))
  assert.match(html,/25\.00%/);assert.match(html,/-25\.00%/);assert.match(html,/0\.00%/);assert.match(html,/—/)
  assert.match(html,source==='account'?/Benchmark account/:/Buy-and-hold reference/)
 }
})

test('amount and percentage histograms retain separate units',()=>{
 const native=readFileSync(new URL('../src/components/PerpetualBacktestDetail.tsx',import.meta.url),'utf8')
 assert.match(native,/PnL amount range/);assert.match(native,/report\.histogram\.map/)
 const pct=hctx.exports.SharedReturnHistogram({language:'en',samples:[0],onRendered:()=>{},onError:()=>{}})
 assert.match(pct.props.layout.xTitle,/percentage/);assert.doesNotMatch(pct.props.layout.xTitle,/amount/)
})

import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'

const read=file=>readFileSync(new URL(file,import.meta.url),'utf8')
const compile=(source,dependencies={},bindings={})=>{
  const context={exports:{},React,require:name=>dependencies[name]||{},...bindings}
  vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
  return context.exports
}
const roles=compile(read('../src/components/metricPresentation.ts'))
const hint={InfoHint:({body})=>React.createElement('span',null,body)}
const benchmark=compile(read('../src/components/AccountBenchmark.tsx'),{'./metricPresentation':roles,'./InfoHint':hint})
const render=(Component,props)=>renderToStaticMarkup(React.createElement(Component,props))
const find=(node,predicate)=>{
  if(!node || typeof node!=='object')return null
  if(predicate(node))return node
  for(const child of React.Children.toArray(node.props?.children)){const found=find(child,predicate);if(found)return found}
  return null
}

test('numeric roles reserve direction for returns and net PnL, never coerce missing values or neutral ratios',()=>{
  for(const key of ['std','annualized_std','sharpe','sortino','calmar','profit_factor','win_rate','trade_count','wallet','duration']){
    for(const value of [-10,0,10,null,undefined,NaN,Infinity])assert.equal(roles.metricTone(key,value),'tone-neutral')
  }
  for(const value of [null,undefined,NaN,Infinity,'1'])assert.equal(roles.metricTone('total_return',value),'tone-neutral')
  assert.equal(roles.metricTone('total_return',1),'tone-positive');assert.equal(roles.metricTone('max_drawdown',-.4),'tone-negative')
  assert.equal(roles.metricTone('avg_trade_return',0),'tone-neutral')
  for(const [value,tone] of [['999999999999999999999999999','tone-positive'],['-999999999999999999999999999','tone-negative'],['-000','tone-neutral'],[null,'tone-neutral']])assert.equal(roles.pnlTone(value),tone)
})

test('benchmark gaps render signed pp with valid direction and preserve missing reason without a verdict',()=>{
  for(const [value,number,direction,tone] of [[4.0699,'+406.99%','Ahead','positive'],[-4.0699,'−406.99%','Behind','negative'],[0,'0.00%','Level','neutral'],[-0,'0.00%','Level','neutral']]){
    const html=render(benchmark.BenchmarkGap,{label:'Total return gap',value,language:'en'})
    assert(html.includes(number));assert(html.includes(direction));assert(html.includes('percentage points'));assert(html.includes('tone-'+tone))
    assert(html.includes('not relative percentage change'))
  }
  const html=render(benchmark.BenchmarkGap,{label:'Annual return gap',value:null,reason:'saved_gap_missing',language:'en'})
  assert(html.includes('title="saved_gap_missing"'));assert(html.includes('>—</strong>'))
  assert(!/Ahead|Behind|Level/.test(html));assert(!html.includes('>pp</span>'))
})

let response
const wrapper=({children})=>React.createElement('section',null,children)
const native=compile(read('../src/components/PerpetualBacktestDetail.tsx'),{
  react:{useEffect:()=>{},useState:initial=>[initial,()=>{}]},'@tanstack/react-query':{useQuery:()=>({data:response,isFetching:false})},
  '../api':{AppApiError:class extends Error{}},'./metricPresentation':roles,'./AccountBenchmark':benchmark,'./InfoHint':hint,
  './SectionCard':{SectionCard:wrapper},'./ResultSources':{ResultSource:()=>null},'./LazyPlot':{Plot:()=>null},
  '../chartTheme':{makeChartLayout:value=>value,plotConfig:{}},'./resultPresentation':{displayDecimal:value=>value},
})

test('longest drawdown displays saved recovered/open/missing endpoints and keeps exact full duration',()=>{
  const duration='198630000000000000',before=duration
  const props={duration,language:'en',time:value=>'UTC '+value,readableTime:value=>value==='100'?'2014-12-29 21:00:00 UTC':value==='200'?'2021-04-15 20:00:00 UTC':'2026-07-31 20:00:00 UTC'}
  const segment={status:'recovered',peak_time_ns:'100',recovery_time_ns:'200',observed_until_time_ns:'300'}
  const recovered=render(native.LongestDrawdown,{...props,segment})
  assert(recovered.includes('2298 d'));assert(recovered.includes('2298 d 23 h 0 min'));assert(recovered.includes(duration+' ns'))
  assert(recovered.includes('Recovered'));assert(recovered.includes('2021-04-15'));assert(!recovered.includes('UTC 300'))
  const open=render(native.LongestDrawdown,{...props,segment:{...segment,status:'open',recovery_time_ns:null}})
  assert(open.includes('Unrecovered'));assert(open.includes('Observed until'));assert(open.includes('UTC 300'))
  const missing=render(native.LongestDrawdown,{...props,segment:{...segment,recovery_time_ns:null}})
  assert(!missing.includes('UTC 300'));assert(missing.includes('>—<'))
  const absent=render(native.LongestDrawdown,{...props,segment:null})
  assert(!absent.includes('Recovered'));assert(!absent.includes('drawdown-timeline'))
  assert.equal(duration,before)
})

test('price metadata and NAV sampling stay in the related toolbar with original controls and counts',()=>{
  response={instruments:['VOO','GLD'],selected_instrument:'GLD',axes:{y:'Raw tradable price (USD)'},price_chart:{instrument:'GLD',bars:[],markers:[],original_bar_count:3918,displayed_bar_count:1998,original_fill_count:100,displayed_fill_count:50}}
  const tree=native.NativePricePanel({runId:'run',candidateId:'candidate',language:'en',kind:'cash'})
  const toolbar=find(tree,node=>node.props?.className==='chart-toolbar')
  const metadata=find(toolbar,node=>node.props?.['data-testid']==='cash-price-counts')
  assert(metadata);assert.equal(metadata.type,'span')
  const html=renderToStaticMarkup(metadata)
  assert(html.includes('Market price (USD)'));assert(html.includes('Full period'));assert(html.includes('3,918'));assert(html.includes('1,998'));assert(html.includes('100'));assert(html.includes('50'))
  assert(find(toolbar,node=>node.props?.['data-testid']==='cash-price-markers-toggle'))
  assert(find(toolbar,node=>node.props?.['data-testid']==='cash-price-mode'))
  assert(find(toolbar,node=>node.type==='select' && node.props['aria-label']==='Price chart instrument'))
  const back=read('../src/pages/BacktestsPage.tsx'),start=back.indexOf('<div className="chart-toolbar"><span className="muted">{text(\'帳戶幣別\''),end=back.indexOf('</div>',start)+6
  const {Toolbar}=compile(`exports.Toolbar=()=>${back.slice(start,end)}`,{}, {text:(_zh,en)=>en,link:{currency:'USD',curve_row_count:3918},series:{x:[1,2],sampling:{mode:'saved'}},pair:null,InfoHint:hint.InfoHint})
  const nav=render(Toolbar,{})
  assert(nav.includes('data-testid="cash-nav-sampling"'));assert(nav.includes('3,918')||nav.includes('3918'));assert(nav.includes('saved'))
})

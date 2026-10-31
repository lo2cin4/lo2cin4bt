import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'

const read=file=>readFileSync(new URL(file,import.meta.url),'utf8')
const compile=(source,bindings={},require=()=>({}))=>{
  const context={exports:{},React,require,...bindings}
  vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
  return context.exports
}
const shared=compile(read('../src/components/StrategyPerformanceMetrics.tsx'))
const {StrategyPerformanceMetrics,STRATEGY_PERFORMANCE_METRICS:definitions}=shared
const keys=Array.from(definitions,item=>item.key)
const expected=['total_return','cagr','max_drawdown','sharpe','sortino','calmar','annualized_std','std','average_drawdown']
const render=(Component,props)=>renderToStaticMarkup(React.createElement(Component,props))
const {metricTone:performanceTone}=compile(read('../src/components/metricPresentation.ts'))

test('shared presentation renders all nine supplied values, null text, zero, exact titles and help without deriving values',()=>{
  assert.deepEqual(keys,expected)
  const metrics=definitions.map(({key,en},i)=>({key,label:React.createElement('span',null,en,React.createElement('button',{title:key+' saved definition'},'?')),value:i===4?'—':i===0?'0.00%':String(i),title:i===4?'null':String(i),testId:key}))
  const before=JSON.stringify(metrics)
  const html=render(StrategyPerformanceMetrics,{metrics,privateStrategy:true,testId:'original-id'})
  for(const key of expected)assert(html.includes(`data-testid="${key}"`))
  assert.match(html,/title="null" data-testid="sortino">—/)
  assert.match(html,/data-testid="total_return">0.00%/)
  assert.match(html,/data-private-strategy="true"/);assert.match(html,/data-testid="original-id"/)
  assert.equal((html.match(/<button/g)||[]).length,9)
  assert.equal((html.split('strategy-performance-secondary')[0].match(/data-metric-key=/g)||[]).length,4)
  assert.equal((html.split('strategy-performance-secondary')[1].match(/data-metric-key=/g)||[]).length,5)
  assert.equal(JSON.stringify(metrics),before)
})

test('actual cash, native perpetual and overview caller bindings pass original values and formatters for every shared metric',()=>{
  const back=read('../src/pages/BacktestsPage.tsx'),overview=read('../src/pages/MetricsOverviewPage.tsx')
  const snippet=(text,start,end)=>{const a=text.indexOf(start);assert(a>=0);const b=text.indexOf(end,a);assert(b>=a);return text.slice(a,b+end.length)}
  const cash=snippet(back,'<StrategyPerformanceMetrics testId="cash-native-metrics"', '))} />')
  const native=snippet(back,'<StrategyPerformanceMetrics privateStrategy', '))} />')
  const selected=snippet(overview,'<StrategyPerformanceMetrics metrics={[',']} />')
  const row=Object.fromEntries(expected.map((key,i)=>[key,i===0?0:i===4?null:i/13]));row.intraday_max_drawdown=-0.77
  const before=JSON.stringify(row)
  for(const [kind,jsx] of [['cash',cash],['native',native],['overview',selected]]){
    const calls=[]
    const format=(key,value)=>{calls.push([key,value]);return value==null?'—':String(value)}
    const bindings={...shared,performanceTone,metricTone:performanceTone,language:'en',nativeSelected:false,SelectedNativeAnalysis:()=>React.createElement('span',null,'saved average'),detail:{},runId:'r',backtestId:'c',row,metrics:row,selectedRow:row,text:(_zh,en)=>en,
      labelWithHint:label=>label,METRIC_HELP_KEY_BY_METRIC_KEY:{},toneClass:()=>'',formatMetric:format,formatMetricValue:format,
      metricLabel:(_language,label)=>label,InfoHint:()=>null,metricHelp:{}}
    const {Caller}=compile(`exports.Caller=()=>${jsx}`,bindings)
    const html=render(Caller,{})
    for(const key of expected){
      assert(html.includes(`data-metric-key="${key}"`),kind+key)
      if(kind==='native' && key==='average_drawdown'){assert(html.includes('saved average'));continue}
      if(kind==='cash' && key==='sortino'){assert(html.includes('—'));continue}
      assert(calls.some(([actual,value])=>actual===key && Object.is(value,row[key])),kind+key)
    }
    if(kind==='cash')for(const key of expected)assert(html.includes(`data-testid="cash-native-${key}"`))
    if(kind==='native')assert(html.includes('data-private-strategy="true"'))
    if(kind==='overview')assert(html.includes('data-metric-key="intraday_max_drawdown"'))
  }
  const start=back.indexOf('  const performance = native ? detail.summary.performance'),end=back.indexOf('  const firstTime',start)
  const {project}=compile(`exports.project=detail=>{const native=true;${back.slice(start,end)};return metrics}`)
  const published={'Total_return':0,'Annualized_return (CAGR)':0.23,Sharpe:0.4,Sortino:null,Calmar:0.7,Max_drawdown:-0.2,Std:0.05,Annualized_std:0.3}
  const projected=project({summary:{performance:published}})
  assert.deepEqual(JSON.parse(JSON.stringify(projected)),{total_return:0,cagr:0.23,sharpe:0.4,sortino:null,calmar:0.7,max_drawdown:-0.2,std:0.05,annualized_std:0.3})
  assert.equal(JSON.stringify(row),before)
})

test('PM color repair binds finite signed overview values and preserves negative lead semantics',()=>{
  for(const key of expected){
    for(const value of [null,undefined,NaN,Infinity,-Infinity,'0','1'])assert.equal(performanceTone(key,value),'tone-neutral')
    assert.equal(performanceTone(key,0),'tone-neutral')
    assert.equal(performanceTone(key,1),['total_return','cagr','max_drawdown','average_drawdown'].includes(key)?'tone-positive':'tone-neutral')
    assert.equal(performanceTone(key,-1),['total_return','cagr','max_drawdown','average_drawdown'].includes(key)?'tone-negative':'tone-neutral')
  }
  assert.equal(performanceTone('intraday_max_drawdown',-.5),'tone-negative')
  const page=read('../src/pages/MetricsOverviewPage.tsx'),start=page.indexOf('<StrategyPerformanceMetrics metrics={['),end=page.indexOf(']} />',start)
  const jsx=page.slice(start,end+6),selectedRow=Object.fromEntries(expected.map(key=>[key,key==='total_return'||key==='max_drawdown'?-.2:1]))
  selectedRow.intraday_max_drawdown=-.3
  const {Caller}=compile(`exports.Caller=()=>${jsx}`,{...shared,performanceTone,metricTone:performanceTone,selectedRow,nativeSelected:false,language:'en',metricHelp:{},InfoHint:()=>null,metricLabel:(_lang,label)=>label,formatMetricValue:(_key,value)=>String(value)})
  const html=render(Caller,{})
  assert.match(html,/class="strategy-performance-value tone-negative" title="-0.2" data-testid="overview-strategy-total_return"/)
  assert.match(html,/class="strategy-performance-value tone-neutral" title="1" data-testid="overview-strategy-sortino"/)
  assert.match(html,/class="strategy-performance-value tone-neutral" title="1" data-testid="overview-strategy-std"/)
  assert.match(html,/class="strategy-performance-value tone-negative" title="-0.3"/)
  // Numeric roles are now shared; actual colors remain PM browser acceptance.

})

test('compact time basis is one native details with unchanged preview, all rows and source; full mode remains available',()=>{
  let captured
  const {TimeContextPanel,timeContextRows}=compile(read('../src/components/TimeContextPanel.tsx'),{},name=>
    name==='../store'?{useAppStore:fn=>fn({language:'en'})}:name==='./SectionCard'?{SectionCard:({children})=>React.createElement('section',null,children)}:
    name==='./InfoHint'?{InfoHint:()=>'?'}:name==='./ResultSources'?{ResultSource:({data})=>{captured=data;return React.createElement('span',null,'saved source')}}:{})
  const stream={stream_id:'day',bar_spec:{step:1,unit:'day'},source:{kind:'external',provider_id:'saved'},timestamp_semantics:{timestamp_convention:'bar_close',availability_policy:'bar_close'}}
  const summary={time_context:{execution:stream,decision:stream,timestamp:{time_standard:'UTC'},session:{calendar_id:'XNYS',timezone:'America/New_York',session_scope:'regular',session_label_policy:'exchange_local_date'}},annualization:{schema_version:'metrics_annualization.v1',periods_per_year:252,risk_free_rate_annual:0,basis:'session_close_projection'}}
  const before=JSON.stringify(summary),tree=TimeContextPanel({summary})
  assert.equal(tree.type,'details');assert.equal(tree.props.open,undefined)
  const html=render(TimeContextPanel,{summary})
  assert.match(html,/title="1 day \| UTC \| 252 periods\/year"/)
  for(const row of timeContextRows(summary,'en'))assert(html.includes(row.value),row.label)
  assert.equal(captured.time_context,summary.time_context);assert.equal(captured.annualization,summary.annualization)
  assert.match(render(TimeContextPanel,{summary,compact:false}),/^<section>/)
  assert.equal(render(TimeContextPanel,{summary:{}}),'')
  assert.equal(JSON.stringify(summary),before)
})

test('native average observer reads the existing verified cache without enabling either fetch',()=>{
  const source=read('../src/components/SelectedNativeAnalysis.tsx')
  const calls=[]
  let report={run_id:'run',candidate_id:'candidate',schema_version:'perpetual_equity_report.v1',scope:'candidate',currency:'USDT',money_scale:2,available:true,source_hash:'a'.repeat(64),statistics:{average_drawdown:-.0255}}
  const {SelectedNativeAnalysis}=compile(source,{},name=>name==='@tanstack/react-query'?{useQuery:options=>{calls.push(options);return {data:options.queryKey[0]==='perpetual-equity-report'?report:undefined}}}:name==='./metricPresentation'?{metricTone:performanceTone}:{})
  const props={valueOnly:true,detail:{run_id:'run',backtest_id:'candidate',execution_spec:{account:{identity:{base_currency:'USDT'},scales:{money_scale:2}}}},runId:'run',candidateId:'candidate',language:'en'}
  assert.match(render(SelectedNativeAnalysis,props),/tone-negative.*title="-0.0255">-2.55%/)
  assert.equal(calls.length,2);assert(calls.every(call=>call.enabled===false))
  report={...report,candidate_id:'wrong'};assert.match(render(SelectedNativeAnalysis,props),/>—<\/span>/)
  report={...report,candidate_id:'candidate',statistics:{average_drawdown:null,average_drawdown_reason:'saved_missing'}}
  assert.match(render(SelectedNativeAnalysis,props),/title="saved_missing">—/)
})

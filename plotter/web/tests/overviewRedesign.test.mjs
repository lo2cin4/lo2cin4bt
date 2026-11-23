import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'

const compile=(source,require,bindings={})=>{
  const context={exports:{},React,require,...bindings}
  vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
  return context.exports
}
test('account comparison binds actual report values and same-candidate strategy without deriving missing values',()=>{
  const presentation=compile(readFileSync(new URL('../src/components/metricPresentation.ts',import.meta.url),'utf8'),()=>({}))
  const metric=value=>({value,reason:null})
  const report={available:true,candidate_id:'voo',benchmark_metrics:{total_return:metric(5.5365),cagr:metric(.1284),sharpe:metric(.60),calmar:metric(.42)},information_ratio:metric(null),excess:{total_return:-4.0699,cagr:-.0686,reason:null}}
  const before=JSON.stringify(report)
  const {AccountBenchmarkSummary,SelectedAccountBenchmark}=compile(readFileSync(new URL('../src/components/AccountBenchmark.tsx',import.meta.url),'utf8'),name=>name==='./metricPresentation'?presentation:name==='@tanstack/react-query'?{useQuery:()=>({data:report,isFetching:false})}:name==='./SelectedNativeAnalysis'?{useSelectedCandidateDetail:()=>({data:{result_type:'cash_ledger_only'}})}:name==='./perpetualBenchmark'?{validBenchmark:(_report,_detail,_run,candidate)=>candidate===report.candidate_id}:name==='./InfoHint'?{InfoHint:()=>'?'}:name==='./ResultSources'?{ResultSource:()=>React.createElement('span',null,'saved account source')}:{})
  const props={detail:{result_type:'cash_ledger_only'},runId:'run',candidateId:'voo',language:'en',strategy:{backtest_id:'voo',total_return:1.4666,cagr:.0598,sharpe:.20,calmar:null,bah_total_return:4.9406}}
  const render=p=>renderToStaticMarkup(React.createElement(AccountBenchmarkSummary,p))
  const html=render(props)
  for(const value of ['146.66%','553.65%','5.98%','12.84%','0.20','0.60','0.42','−406.99','−6.86'])assert(html.includes(value),value)
  assert(!html.includes('494.06'))
  assert.match(html,/<span>Calmar<\/span><strong>Strategy —<\/strong>/)
  const other=render({...props,strategy:{...props.strategy,backtest_id:'other'}})
  assert(!other.includes('146.66%'))
  assert(other.includes('553.65%'))
  const matrix=renderToStaticMarkup(React.createElement(SelectedAccountBenchmark,props))
  assert(matrix.includes('146.66%'));assert(matrix.includes('553.65%'))
  assert.equal(JSON.stringify(report),before)
})
test('sortable header has left directional shape, next action and a separate hint control',()=>{
  const page=readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx',import.meta.url),'utf8')
  const source=page.slice(page.indexOf('function PortfolioSortableHeader'),page.indexOf('type EquityScale'))+'\nexports.Header=PortfolioSortableHeader'
  const {Header}=compile(source,()=>({}))
  let chosen=''
  const props={label:'Sharpe',language:'en',sortKey:'sharpe',activeKey:'sharpe',direction:'desc',onChange:key=>chosen=key,hint:React.createElement('button',{'data-hint':true},'?')}
  const element=Header(props),button=element.props.children[0]
  assert.equal(element.props['aria-sort'],'descending')
  assert.equal(button.props['aria-label'],'Sort Sharpe ascending')
  assert.equal(button.props.children[0].props.children,'▼')
  button.props.onClick();assert.equal(chosen,'sharpe')
  const html=renderToStaticMarkup(element)
  assert.match(html,/<\/button><button data-hint="true">/)
  assert.equal(Header({...props,direction:'asc'}).props.children[0].props.children[0].props.children,'▲')
  assert.equal(Header({...props,activeKey:'sortino'}).props.children[0].props.children[0].props.children,'▽')
})
test('overview retains an eligible selection outside Top3 and initializes from the visible ranking',()=>{
  const page=readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx',import.meta.url),'utf8')
  const expression=page.match(/const selectedRow = ([^\r\n]+)/)[1]
  const {select}=compile(`exports.select=(eligibleRows:any[],filteredRows:any[],selectedBacktestId:string)=>${expression}`,()=>({}))
  const eligible=[{backtest_id:'unranked'},{backtest_id:'first-visible'},{backtest_id:'second-visible'}]
  const visible=[eligible[1],eligible[2]]
  assert.equal(select(eligible,visible,''),visible[0])
  assert.equal(select(eligible,visible,'missing'),visible[0])
  assert.equal(select(eligible,visible,'unranked'),eligible[0])
  assert.equal(select(eligible,[...visible].reverse(),'unranked'),eligible[0])
})
test('table header sorting and deliberate chart grouping keep independent state',()=>{
  const page=readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx',import.meta.url),'utf8')
  const header=page.match(/onChange=\{\(\)=>\{(setSortDirection[^}]+)\}\}/)[1]
  const dropdown=page.match(/onChange=\{\(event\) => \{(setSelectedCategory[^}]+)\}\}/)[1]
  const state={category:'top_3_sharpe',key:'',direction:'desc',page:2,selected:'existing',checked:['existing']}
  const bindings={tableSortKey:'',objective:{key:'sharpe'},sortDirection:'desc',item:{key:'sortino'},setSortDirection:v=>state.direction=v,setTableSortKey:v=>state.key=v,setSelectedCategory:v=>state.category=v,setPage:v=>state.page=v}
  const actions=compile(`exports.header=()=>{${header}};exports.dropdown=event=>{${dropdown}}`,()=>({}),bindings)
  actions.header()
  assert.deepEqual(state,{category:'top_3_sharpe',key:'sortino',direction:'desc',page:1,selected:'existing',checked:['existing']})
  actions.dropdown({target:{value:'top_3_calmar'}})
  assert.equal(state.category,'top_3_calmar');assert.equal(state.key,'');assert.equal(state.direction,'desc')
  assert.match(page,/\}, \[overviewQuery\.data, effectiveCategory\]\)/)
})
test('compact curve toggle hides only its line and names account versus market sources',()=>{
  const {BenchmarkToggleButton}=compile(readFileSync(new URL('../src/components/BenchmarkToggleButton.tsx',import.meta.url),'utf8'),()=>({}))
  let visible=true
  const button=BenchmarkToggleButton({visible,language:'en',onChange:v=>visible=v})
  assert.equal(button.props['aria-pressed'],true)
  assert.equal(button.props['aria-label'],'Hide Benchmark curve')
  button.props.onClick();assert.equal(visible,false)
  const market=renderToStaticMarkup(React.createElement(BenchmarkToggleButton,{visible:false,language:'en',marketReference:true,onChange:()=>{}}))
  assert(market.includes('Market price curve'));assert(!market.includes('Benchmark curve'))
  const page=readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx',import.meta.url),'utf8')
  const start=page.indexOf('  const curveUsesPriceReference ='),end=page.indexOf('  const formatCell =',start)
  const {source}=compile(`exports.source=(accountPair,referenceAvailable,cashPriceReference,seriesQuery,benchmarkVisible,language,curveCurrency)=>{${page.slice(start,end)};return {curveUsesPriceReference,equityAxisLabel}}`,()=>({}))
  const args=[true,true,{data:{benchmark_series:{}}},true,'en','USD']
  const paired=source({},...args),price=source(null,...args)
  assert.equal(paired.curveUsesPriceReference,false);assert.equal(paired.equityAxisLabel,'Account equity (USD)')
  assert.equal(price.curveUsesPriceReference,true);assert.equal(price.equityAxisLabel,'Strategy equity / Market price comparison')
})
test('cash price toolbar retains multi-instrument selection and its existing candidate handler',()=>{
  let response={},setters=[],index=0
  const wrapper=({children,title,actions})=>React.createElement('section',null,title,actions,children)
  const {NativePricePanel}=compile(readFileSync(new URL('../src/components/PerpetualBacktestDetail.tsx',import.meta.url),'utf8'),name=>name==='react'?{useEffect:()=>{},useState:initial=>{const slot=index++;return [initial,value=>setters.push([slot,value])]}}:name==='@tanstack/react-query'?{useQuery:()=>({data:response,isFetching:false})}:name==='../api'?{AppApiError:class extends Error{},api:{}}:name==='./SectionCard'?{SectionCard:wrapper}:name==='./InfoHint'?{InfoHint:()=>null}:name==='./ResultSources'?{ResultSource:()=>null}:name==='./LazyPlot'?{Plot:()=>null}:name==='../chartTheme'?{makeChartLayout:v=>v,plotConfig:{}}:{})
  const render=(instruments,kind='cash')=>{
    response={instruments,selected_instrument:'VOO',axes:{y:'Raw tradable price (USD)'},price_chart:{instrument:'VOO',bars:[],markers:[],original_bar_count:0,displayed_bar_count:0,original_fill_count:0,displayed_fill_count:0}}
    index=0;setters=[]
    return NativePricePanel({runId:'run',candidateId:'candidate',language:'en',kind})
  }
  const find=(node,predicate)=>{
    if(!node || typeof node!=='object')return null
    if(predicate(node))return node
    for(const child of React.Children.toArray(node.props?.children)){const found=find(child,predicate);if(found)return found}
    return null
  }
  const tree=render(['VOO','GLD'])
  const toolbar=find(tree,node=>node.props?.className==='chart-toolbar')
  const selector=find(toolbar,node=>node.type==='select' && node.props['aria-label']==='Price chart instrument')
  assert(selector)
  assert.deepEqual(React.Children.toArray(selector.props.children).map(option=>option.props.value),['VOO','GLD'])
  assert.equal(selector.props.value,'VOO')
  selector.props.onChange({target:{value:'GLD'}})
  assert.equal(JSON.stringify(setters),JSON.stringify([[2,{run:'run',candidate:'candidate',symbol:'GLD'}],[1,null]]))
  assert.equal(find(render(['VOO']),node=>node.type==='select' && node.props['aria-label']==='Price chart instrument'),null)
  assert.equal(find(render(['VOO','GLD'],'perpetual'),node=>node.type==='select' && node.props['aria-label']==='Price chart instrument'),null)
})
test('trade primary profit factor keeps saved zero/null semantics in label-over-value markup',()=>{
  const presentation=compile(readFileSync(new URL('../src/components/metricPresentation.ts',import.meta.url),'utf8'),()=>({}))
  const visuals=compile(readFileSync(new URL('../src/components/BacktestAnalysisVisuals.tsx',import.meta.url),'utf8'),name=>name==='./metricPresentation'?presentation:{})
  const benchmark=compile(readFileSync(new URL('../src/components/AccountBenchmark.tsx',import.meta.url),'utf8'),name=>name==='./metricPresentation'?presentation:{})
  const source=readFileSync(new URL('../src/components/PerpetualBacktestDetail.tsx',import.meta.url),'utf8')+'\nexports.NativeCycleMetrics=NativeCycleMetrics'
  const {NativeCycleMetrics}=compile(source,name=>name==='./BacktestAnalysisVisuals'?visuals:name==='./metricPresentation'?presentation:name==='./AccountBenchmark'?benchmark:name==='./InfoHint'?{InfoHint:()=>null}:name==='./resultPresentation'?{displayDecimal:v=>v}:{})
  const account={identity:{base_currency:'USD'},scales:{money_scale:2}}
  const html=value=>renderToStaticMarkup(React.createElement(NativeCycleMetrics,{language:'en',account,report:{statistics:{completed_count:2,open_count:0,profit_factor:value,completed_net_realized_atoms:'100'},cycle_metrics:null}}))
  assert.match(html(1.66),/data-testid="trade-report-profit-factor"><div class="metric-label">Profit factor\s*<\/div><div class="metric-value[^"]*">1\.66<\/div>/)
  assert.match(html(0),/data-testid="trade-report-profit-factor"><div class="metric-label">Profit factor\s*<\/div><div class="metric-value[^"]*">0\.00<\/div>/)
  assert.match(html(null),/data-testid="trade-report-profit-factor"><div class="metric-label">Profit factor\s*<\/div><div class="metric-value[^"]*">Not provided<\/div>/)
})

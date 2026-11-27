import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'

const read=file=>readFileSync(new URL(file,import.meta.url),'utf8')
const compile=(source,deps={},bindings={})=>{
  const context={exports:{},React,require:name=>deps[name]||{},...bindings}
  const result=ts.transpileModule(source,{reportDiagnostics:true,compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}})
  assert.equal((result.diagnostics||[]).filter(d=>d.category===ts.DiagnosticCategory.Error).length,0)
  vm.runInNewContext(result.outputText,context);return context.exports
}
const render=(C,props)=>renderToStaticMarkup(React.createElement(C,props))
const roles=compile(read('../src/components/metricPresentation.ts'))
const hint={InfoHint:({body})=>React.createElement('span',null,body)}
const benchmark=compile(read('../src/components/AccountBenchmark.tsx'),{'./metricPresentation':roles,'./InfoHint':hint})

test('signed display preserves original percentage-point conversion with numeric-only values in both languages',()=>{
  for(const language of ['en','zh-Hant'])for(const [value,expected] of [[-3.474,'−347.40%'],[-4.0699,'−406.99%'],[-.0686,'−6.86%'],[.125,'+12.50%'],[0,'0.00%'],[-0,'0.00%'],[null,'—'],[NaN,'—']]){
    assert.equal(roles.signedDifference(value,language),expected)
    const html=render(benchmark.BenchmarkGap,{label:'Return gap',value,language})
    const cell=html.match(/<strong[^>]*>([^<]*)<\/strong>/)[1]
    assert.equal(cell,expected);assert(!/[A-Za-z\u3400-\u9fff]/.test(cell))
    assert(html.includes(language==='en'?'percentage points':'百分點'))
  }
})

let captured=[]
const sources={ResultSource:({data})=>{captured.push(data);return null}}
const store={'../store':{useAppStore:fn=>fn({language:'en'})}}
const time=compile(read('../src/components/TimeContextPanel.tsx'),{...store,'./ResultSources':sources,'./InfoHint':hint,'./SectionCard':{SectionCard:({children})=>React.createElement('article',null,children)}})
const rules=compile(read('../src/components/StrategyRulesPanel.tsx'),{...store,'./ResultSources':sources,'./TimeContextPanel':time,'../strategyPresentation':{configuredCostSummary:value=>value,localizeExecutionSummary:(_key,value)=>value,savedStrategySummaryValue:(summary,key)=>summary[key]}})
const stream={stream_id:'day',bar_spec:{step:1,unit:'day'},source:{kind:'external',provider_id:'saved'},timestamp_semantics:{timestamp_convention:'bar_close',availability_policy:'bar_close'}}
const summary={asset_label:'VOO / GLD',frequency_label:'1 day',mode_label:'saved mode',workflow_label:'single backtest',workflow_id:'single_backtest',execution_label:'saved next open',cost_label:'saved cost',entry_rule:'saved entry condition '.repeat(15),exit_rule:'saved exit condition',parameter_domain_label:'fixed parameters',time_context:{execution:stream,decision:stream,timestamp:{time_standard:'UTC'},session:{calendar_id:'XNYS',timezone:'America/New_York',session_scope:'regular'}},annualization:{schema_version:'metrics_annualization.v1',periods_per_year:252,risk_free_rate_annual:0,basis:'session_close_projection'}}

test('one settings disclosure preserves rules, all six time facts, exact source and noncompact compatibility',()=>{
  captured=[]
  const tree=rules.StrategyRulesPanel({summary,timeSummary:summary,includeTime:true,collapsible:true})
  assert.equal(tree.type,'details');assert.equal(tree.props['data-private-strategy'],true)
  const html=render(rules.StrategyRulesPanel,{summary,timeSummary:summary,includeTime:true,collapsible:true})
  assert(html.includes('Strategy and backtest settings'));assert(html.includes('Trading rules'));assert(html.includes('Time and costs'))
  assert(html.includes(summary.entry_rule));assert(html.includes(summary.exit_rule));assert(html.includes('saved cost'))
  assert.equal((html.match(/<details/g)||[]).length,1);assert(!html.includes('<article'))
  for(const row of time.timeContextRows(summary,'en'))assert(html.includes(row.value),row.label)
  assert.match(render(time.TimeContextPanel,{summary,compact:false}),/^<article>/)
  const router=read('../src/router.tsx'),start=router.indexOf('  const timeSummary ='),end=router.indexOf('  const strategyLoading',start)
  const {binding}=compile(`exports.binding=(isBacktestsPage,detailMatches,detailStrategySummary,detailSummaryQuery,overviewMatches,overviewStrategySummary,overviewQuery,runStrategySummary)=>{${router.slice(start,end)};return timeSummary}`)
  const selected=binding(true,true,{time_context:{saved:'detail'}},{data:{annualization:{saved:1}}},true,summary,{data:{annualization:{saved:2}}},{})
  assert.equal(selected.time_context.saved,'detail');assert.equal(selected.annualization.saved,1)
  const rejected=binding(true,false,{time_context:{wrong:true}},{data:{}},false,{}, {data:{}},{time_context:{saved:'run'}})
  assert.equal(rejected.time_context.saved,'run')
})

test('singleton risk is de-duplication plus null legacy exposure, not missing shared performance',()=>{
  const page=read('../src/pages/MetricsOverviewPage.tsx'),start=page.indexOf('        const riskAndStability ='),end=page.indexOf('        const availableBenchmark',start)
  const block=page.slice(start,end),risk=block.slice(0,block.indexOf('        const benchmarkContext'))+block.slice(block.indexOf('        const hasValue'))
  const {remaining}=compile(`exports.remaining=(selectedRow,nativeOverview,cashOverview)=>{${risk};return remainingRisk}`)
  const row={sortino:.174977,calmar:.166405,average_drawdown:-.025457,annualized_std:.140435,exposure_time:null}
  assert.equal(JSON.stringify(remaining(row,false,true)),JSON.stringify([]))
})

let plotted=[]
const sharedOutcome=compile(read('../src/components/SharedTradeOutcome.tsx'),{'./InfoHint':hint,'./LazyPlot':{Plot:props=>{plotted.push(props);return null}},'../chartTheme':{makeChartLayout:v=>v,plotConfig:{}}})
const charts=compile(read('../src/components/PerpetualTradeAnalysisCharts.tsx'),{'./SharedTradeOutcome':sharedOutcome,'./AnalysisDiagram':{AnalysisFlow:()=>null},'./InfoHint':hint,'./LazyPlot':{Plot:props=>{plotted.push(props);return null}},'../chartTheme':{makeChartLayout:v=>v,plotConfig:{}}})
test('donut directly labels unchanged saved counts and percentages, including all-win/all-loss and zero',()=>{
  for(const counts of [[3,2,1],[6,0,0],[0,6,0]]){
    plotted=[];const report={statistics:{completed_count:6,winning_count:counts[0],losing_count:counts[1],breakeven_count:counts[2]},positive_gini:null}
    const html=render(charts.PerpetualTradeAnalysisCharts,{report,language:'en',onRendered:()=>{},onError:()=>{}})
    assert.equal(JSON.stringify(plotted[0].data[0].values),JSON.stringify(counts));assert.equal(plotted[0].data[0].textinfo,'percent')
    assert(plotted[0].data[0].labels.every((label,i)=>label.endsWith(' '+counts[i])))
    assert(html.includes(`Winning ${counts[0]} · Losing ${counts[1]} · Breakeven ${counts[2]}`))
  }
  plotted=[];assert(render(charts.PerpetualTradeAnalysisCharts,{report:{statistics:{completed_count:0},positive_gini:null},language:'en',onRendered:()=>{},onError:()=>{}}).includes('No completed trades'))
  assert.equal(plotted.length,0)
})

const summaryFields=compile(read('../src/components/selectedSummaryFields.ts'))
let trade={available:true,statistics:{completed_count:2,profit_factor:1.5},cycle_metrics:{sample_count:2,population:'all_completed_native_cycles_excluding_open_cycles',completed_cycle_win_fraction:{denominator:2,unit:'fraction',winning_count:1,value:.5,reason:null},mean_net_cycle_return_fraction:{denominator:2,unit:'fraction',value:.0053,reason:null}},positive_gini:.2}
let equity={available:true,statistics:{average_drawdown:-.03,recovery_factor:2},exposure:{available:true,unit:'fraction',definition:'clipped_union_held_duration_over_scored_observation_duration.v1',value:.8774,reason:null}}
const percentage={percentageAnalysis:()=>({available:true,acf:{available:false,reason:'fewer_than_five_completed_cycles'}}),percentageReason:reason=>reason}
const guards={validCashPerformanceContext:()=>true,validCashAnalysisReports:()=>true,validCashLedgerAnalysisContext:()=>true}
const cash=compile(read('../src/components/SelectedCashCycles.tsx'),{'./metricPresentation':roles,'./selectedSummaryFields':summaryFields,'./perpetualPercentage':percentage,'./cashAnalysisContext':guards,'./InfoHint':hint,'./ResultSources':sources,'@tanstack/react-query':{useQuery:()=>({data:{trade,equity,source_hashes:{trade:[]}}})}})
test('selected summary uses original mean sign while neutral ratio/exposure and missing reasons remain intact',()=>{
  const html=render(cash.SelectedCashCycles,{detailQuery:{data:{}},overview:{},runId:'run',candidateId:'candidate',language:'en'})
  assert.match(html,/class="kpi-compact-value tone-positive" title="0.0053">0.53%/)
  assert.match(html,/class="kpi-compact-value tone-neutral" title="0.8774">87.74%/)
  trade={...trade,cycle_metrics:{...trade.cycle_metrics,mean_net_cycle_return_fraction:{denominator:2,unit:'fraction',value:null,reason:'saved_mean_missing'}}}
  assert.match(render(cash.SelectedCashCycles,{detailQuery:{data:{}},overview:{},runId:'run',candidateId:'candidate',language:'en'}),/title="saved_mean_missing">—/)
})

test('native summary binds mean and drawdown raw numbers while keeping ratio/exposure neutral',()=>{
  const identity={run_id:'run',candidate_id:'candidate',scope:'candidate',currency:'USD',money_scale:2,source_hash:'sha256:'+'a'.repeat(64)}
  const reports={equity:{...equity,...identity,schema_version:'perpetual_equity_report.v1'},trade:{...trade,...identity,schema_version:'perpetual_trade_report.v1',cycle_metrics:{...trade.cycle_metrics,mean_net_cycle_return_fraction:{denominator:2,unit:'fraction',value:-.0053,reason:null}}}}
  const native=compile(read('../src/components/SelectedNativeAnalysis.tsx'),{'./metricPresentation':roles,'./selectedSummaryFields':summaryFields,'./perpetualPercentage':percentage,'./InfoHint':hint,'@tanstack/react-query':{useQuery:options=>({data:reports[options.queryKey[0].includes('equity')?'equity':'trade'],isFetching:false})}})
  const props={detail:{run_id:'run',backtest_id:'candidate',execution_spec:{account:{identity:{base_currency:'USD'},scales:{money_scale:2}}}},runId:'run',candidateId:'candidate',language:'en'}
  const html=render(native.SelectedNativeAnalysis,props)
  assert.match(html,/class="kpi-compact-value tone-negative" title="-0.0053" data-testid="selected-native-mean_return">-0.53%/)
  assert.match(html,/class="kpi-compact-value tone-neutral" title="0.8774" data-testid="selected-native-exposure">87.74%/)
  const avgDdHtml=render(native.SelectedNativeAnalysis,{...props,valueOnly:true})
  assert.match(avgDdHtml,/class="tone-negative" title="-0.03">-3.00%/)
})

test('tail-risk rows bind each saved label, bar and signed value together',()=>{
  const native=compile(read('../src/components/PerpetualBacktestDetail.tsx')+'\nexports.Tail=NativeObservationRisk',{'./metricPresentation':roles,'./AccountBenchmark':benchmark,'./InfoHint':hint,'./ResultSources':sources})
  const report={valuation_row_count:101,observation_risk:{available:true,sample_count:100,tail_sample_count:5,annualized:false,frequency:'adjacent_saved_account_valuations',method:'adjacent_saved_valuations_nearest_rank_p05_and_mean_lowest_ceil_0.05N.v2',signed_return_p05:-.0145,worst_05_mean_return:-.022}}
  const html=render(native.Tail,{report,language:'en'})
  const rows=[...html.matchAll(/<div class="tail-risk-row">([\s\S]*?)<\/div>/g)].map(match=>match[1])
  assert.equal(rows.length,4);assert(rows[0].includes('Lower 5% cutoff'));assert(rows[0].includes('−1.45%'))
  assert(rows[1].includes('Lower 5% average'));assert(rows[1].includes('−2.20%'))
  assert(rows[2].includes('Lower 1% cutoff'));assert(rows[2].includes('—'))
  assert(rows[3].includes('Lower 1% average'));assert(rows[3].includes('—'))
  assert(rows.every(row=>row.includes('tail-risk-track') && row.includes('<strong')))
})

test('PM numeric cells keep mean money and recovery durations numeric with exact facts outside',()=>{
  const source=read('../src/components/PerpetualBacktestDetail.tsx')
  const helpers=compile(source+'\nexports.Duration=ReportDurationValue; exports.groupMoney=groupMoney',{'./metricPresentation':roles,'./AccountBenchmark':benchmark})
  const start=source.indexOf('<div className="metric-card compact" data-testid="trade-report-mean-amount"'),end=source.indexOf('</strong>',start)
  const close=source.indexOf('</div>',end)+6
  const {Mean}=compile(`exports.Mean=({stats,account})=>${source.slice(start,close)}`,{}, {pnlTone:roles.pnlTone,groupMoney:helpers.groupMoney,meanPerpetualAmount:helpers.meanPerpetualAmount,exactPerpetualAmount:benchmark.exactPerpetualAmount,text:(_zh,en)=>en,labelHelp:label=>label})
  const account={scales:{money_scale:2},identity:{base_currency:'USD'}}
  for(const [atoms,count,expected,tone] of [['1490',2,'7.45','positive'],['-1490',2,'-7.45','negative'],['0',2,'0.00','neutral'],['425570596',1,'4,255,705.96','positive']]){
    const html=render(Mean,{account,stats:{completed_net_realized_atoms:atoms,mean_pnl:{atoms_numerator:atoms,completed_cycle_denominator:count}}})
    assert(html.includes(`tone-${tone}`));assert.equal(html.match(/<strong[^>]*>([^<]*)<\/strong>/)[1],expected)
    assert(html.includes('</strong> <span class="chart-metadata">USD</span>'));assert(html.includes('USD / '+count))
  }
  const missing=render(Mean,{account,stats:{mean_pnl:null,completed_net_realized_atoms:'0'}})
  assert(missing.includes('>—</strong>'));assert(missing.includes('no completed trades'))
  for(const [ns,value,full] of [['1296000000000000','15','15 d 0 h 0 min'],['4579200000000000','53','53 d 0 h 0 min']]){
    const html=render(helpers.Duration,{value:ns,language:'en',testId:'saved-duration'})
    assert.equal(html.match(/<strong[^>]*>([^<]*)<\/strong>/)[1],value)
    assert(html.includes(full));assert(html.includes(ns+' ns'));assert(html.includes('>days</span>'))
  }
})

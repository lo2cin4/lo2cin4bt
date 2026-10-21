import {expect,test} from '@playwright/test'
test('B3 selected candidate shares five formal values across overview/detail without fan-out or stale values',async({page},testInfo)=>{
  test.setTimeout(120_000)
  const run='generic-native-analysis',a='arbitrary:alpha:fixed',b='arbitrary:beta:fixed',hash='sha256:'+'a'.repeat(64)
  const fields=['average_drawdown','recovery_factor','completed_count','profit_factor','positive_gini']
  const reportIds:string[]=[],detailIds:string[]=[]
  let releaseB!:()=>void
  const gateB=new Promise<void>(resolve=>{releaseB=resolve})
  const rows=[a,b,'missing','summary','foreign','cash','portfolio',...Array.from({length:5},(_,i)=>'unselected-'+i)].map((id,i)=>({backtest_id:id,label:id,sharpe:1.1-i*0.1,total_return:0.2,cagr:0.3,max_drawdown:-0.25,sortino:0.4,calmar:0.5,std:0.6,annualized_std:0.7,trade_count:null}))
  const scales={money_scale:8,price_scale:8,quantity_scale:3}
  await page.route('**/api/app/**',async route=>{
    const url=new URL(route.request().url()),p=url.pathname
    if(p.endsWith('/metrics/runs'))return route.fulfill({json:[{run_id:run,display_label:run,status:'completed'}]})
    if(p.endsWith('/overview'))return route.fulfill({json:{run_id:run,strategy_summary:{display_label:run},rows,available_categories:[{id:'top_3_sharpe',label:'All fixture candidates'}],categories:{top_3_sharpe:rows.map(r=>r.backtest_id)}}})
    if(p.endsWith('/series'))return route.fulfill({json:{series:[]}})
    const parts=p.split('/'),id=decodeURIComponent(parts[5]||''),kind=parts[6]
    if(kind==='perpetual-equity-report'||kind==='perpetual-trade-report'){
      reportIds.push(id)
      if(id==='broken')return route.fulfill({status:409,json:{error:{code:'fixture_source_invalid',message:'source verification failed'}}})
      if(id===b)await gateB
      const common={run_id:run,candidate_id:id==='foreign'?'other':id,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,available:id!=='missing',reason:id==='missing'?'not_generated':null,capability_status:'available'}
      if(kind==='perpetual-equity-report')return route.fulfill({json:{...common,schema_version:'perpetual_equity_report.v1',valuation_row_count:43201,definitions:{},statistics:id==='missing'?null:{average_drawdown:id===b?-0.2:-0.125,recovery_factor:id===b?-0.8:-0.7,maximum_drawdown:-0.6,total_simple_return:0.2,opening_equity_atoms:'100',terminal_equity_atoms:'120',start_time_ns:'1',end_time_ns:'2',recovery_segment_count:0,recovered_segment_count:0,longest_observed_duration_ns:'0'},display_points:[],recovery_segments:[],recovery_segments_omitted_count:0,months:[],years:[]}})
      return route.fulfill({json:{...common,schema_version:'perpetual_trade_report.v1',cycle_row_count:265,histogram_basis:'net_realized_currency_amount',statistics:id==='missing'?null:{completed_count:id===b?99:264,open_count:id===b?166:1,winning_count:id===b?90:100,losing_count:id===b?9:160,breakeven_count:id===b?0:4,completed_net_realized_atoms:'100',positive_net_realized_atoms:'200',negative_net_realized_atoms:'-100',mean_pnl:{atoms_numerator:'100',completed_cycle_denominator:id===b?99:264},profit_factor:id===b?1.8:1.5,profit_factor_reason:null},histogram:[],positive_top_20_percent:null,concentration_reason:'fixture',positive_lorenz:null,positive_gini:id===b?0.2:0.4,positive_lorenz_reason:null}})
    }
    if(id==='cash'&&p.includes('/sections/'))return route.fulfill({status:409,json:{error:{code:'fixture_cash_source_unavailable',message:'fixture source is unavailable'}}})
    if(p.includes('/sections/'))return route.fulfill({json:{available:false,reason:'fixture_no_source',rows:[]}})
    if(kind==='perpetual-price-chart'||kind==='market-price-reference')return route.fulfill({json:{available:false,reason:'fixture_no_source'}})
    if(kind==='selected-replay')return route.fulfill({json:{status:'not_started'}})
    if(p.includes('/backtests/')&&!kind){
      detailIds.push(id)
      if(id==='cash')return route.fulfill({json:{result_type:'cash_ledger_only',run_id:run,backtest_id:id}})
      if(id==='portfolio')return route.fulfill({json:{result_type:'portfolio',label:'Portfolio fixture',metrics:{},strategy_summary:{},equity_series:[]}})
      return route.fulfill({json:{result_type:'usdt_perpetual',run_id:run,backtest_id:id,label:id,result_materialization:id==='summary'?'summary_only':'full',summary:{actual_fills:529,closed_trade_statistics_available:true,performance:{Total_return:0.2,'Annualized_return (CAGR)':0.3,Sharpe:1.1,Sortino:0.4,Calmar:0.5,Max_drawdown:-0.25,Std:0.6,Annualized_std:0.7},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
    }
    return route.fulfill({json:[]})
  })
  const values=async()=>Promise.all(fields.map(field=>page.getByTestId('selected-native-'+field).textContent()))
  await page.goto('/metrics?runId='+run)
  await expect(page.getByTestId('selected-native-average_drawdown')).toHaveText('-12.5%')
  const first=await values();expect(first).toEqual(['-12.5%','-0.7','264','1.5','0.4'])
  expect(new Set(reportIds)).toEqual(new Set([a]));expect(new Set(detailIds)).toEqual(new Set([a]))
  await page.getByTestId('selected-native-analysis').screenshot({path:testInfo.outputPath('B3-overview-five.png')})
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(a))
  await expect(page.getByTestId('selected-native-average_drawdown')).toHaveText('-12.5%')
  expect(await values()).toEqual(first)
  await expect(page.getByTestId('native-acf-summary')).toContainText('未提供正式開倉部分來源')
  await expect(page.locator('.snapshot-primary-value').nth(3)).toContainText('-25')
  await expect(page.locator('.snapshot-meta-pill').filter({hasText:'交易次數'})).toContainText('n/a')
  await page.getByTestId('selected-native-analysis').screenshot({path:testInfo.outputPath('B3-detail-five.png')})
  await page.goto('/metrics?runId='+run)
  await page.locator('tbody tr').filter({hasText:b}).getByRole('radio').check()
  await expect(page.getByTestId('selected-native-analysis')).toHaveAttribute('data-candidate-id',b)
  await expect(page.getByTestId('selected-native-average_drawdown')).toContainText('載入所選候選')
  expect(await values()).not.toContain('-12.5%');releaseB()
  await expect(page.getByTestId('selected-native-average_drawdown')).toHaveText('-20%')
  const second=await values();expect(second).toEqual(['-20%','-0.8','99','1.8','0.2'])
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(b))
  await expect(page.getByTestId('selected-native-average_drawdown')).toHaveText('-20%');expect(await values()).toEqual(second)
  for(const [id,message] of [['missing','正式來源沒有提供此值'],['summary','僅保存摘要'],['foreign','報告身份或來源不一致'],['broken','報告讀取或來源驗證失敗']]){
    await page.goto('/metrics/backtests?runId='+run+'&backtestId='+id)
    await expect(page.getByTestId('selected-native-average_drawdown')).toContainText(message)
    for(const text of await values())expect(text).toContain('未提供')
  }
  const requests=reportIds.length
  for(const id of ['cash','portfolio']){
    await page.goto('/metrics/backtests?runId='+run+'&backtestId='+id)
    if(id==='cash')await expect(page.getByTestId('cash-ledger-only-result')).toBeVisible()
    else await expect(page.getByText('Portfolio fixture',{exact:true}).first()).toBeVisible()
    await expect(page.getByTestId('selected-native-analysis')).toHaveCount(0)
  }
  expect(reportIds.length).toBe(requests)
  expect(reportIds).not.toContain('summary');expect(reportIds.some(id=>id.startsWith('unselected-'))).toBe(false)
})

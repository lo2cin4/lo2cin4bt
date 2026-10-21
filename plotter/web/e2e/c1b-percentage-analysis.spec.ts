import {expect,test} from '@playwright/test'

test('C1b native percentage aggregates in the sole page and selected summary never leak across candidates',async({page},testInfo)=>{
  test.setTimeout(120_000)
  const run='generic-c1b',hash='sha256:'+'a'.repeat(64),currency='USDT',ids=['alpha','missing','summary','few','constant','no-group','unavailable']
  const scales={money_scale:8,price_scale:8,quantity_scale:3}
  const reportCalls:string[]=[]
  let releaseMissing!:()=>void
  const missingGate=new Promise<void>(resolve=>{releaseMissing=resolve})
  const rows=ids.map(id=>({backtest_id:id,label:id,total_return:.2,cagr:.3,sharpe:1,max_drawdown:-.2,sortino:.5,calmar:.5,std:.1,annualized_std:.2,trade_count:null}))
  const points=Array.from({length:10},(_,i)=>({lag:i+1,correlation:i===0?.25:-.02*i}))
  await page.route('**/api/app/**',async route=>{
    const path=new URL(route.request().url()).pathname,parts=path.split('/'),id=decodeURIComponent(parts[5]||''),kind=parts[6]
    if(path.endsWith('/metrics/runs'))return route.fulfill({json:[{run_id:run,display_label:run,status:'completed'}]})
    if(path.endsWith('/overview'))return route.fulfill({json:{run_id:run,strategy_summary:{display_label:run},rows,available_categories:[{id:'top_3_sharpe',label:'Fixture candidates'}],categories:{top_3_sharpe:ids}}})
    if(path.endsWith('/series'))return route.fulfill({json:{series:[]}})
    if(kind==='perpetual-trade-report'){
      reportCalls.push(id)
      if(id==='missing')await missingGate
      const n=id==='few'?3:264,all=n+1
      const percentage={available:true,reason:null,definition:'cycle_net_including_fees_funding_over_opening_notional.v1',source_hashes:{cycles:hash,fills:hash,journal:hash},cycle_row_count:all,fill_row_count:529,completed_count:n,
        mean_winning_fraction:id==='no-group'?null:.012345,mean_losing_fraction:-.02345,
        histogram:Array.from({length:20},(_,i)=>({lower_fraction:-.1+i*.01,upper_fraction:-.1+(i+1)*.01,count:i===0?n-1:i===19?1:0})),
        acf:id==='few'?{available:false,reason:'fewer_than_five_completed_cycles'}:id==='constant'?{available:false,reason:'zero_variance'}:{available:true,reason:null,points,reference_band:.12062966115974606},
        // Deliberately unrelated to the aggregate; the UI must not recompute from these.
        audit_samples:[{cycle_id:'display-only',exit_time_ns:'1',opening_notional_atoms:'1',net_realized_atoms:'999',net_return_fraction:999}]}
      const report={schema_version:'perpetual_trade_report.v1',run_id:run,candidate_id:id,source_hash:hash,scope:'candidate',currency,money_scale:8,available:true,reason:null,capability_status:'mixed',cycle_row_count:all,histogram_basis:'net_realized_currency_amount',
        statistics:{completed_count:n,open_count:1,winning_count:1,losing_count:n-1,breakeven_count:0,completed_net_realized_atoms:'100000000',positive_net_realized_atoms:'500000000',negative_net_realized_atoms:'-400000000',mean_pnl:{atoms_numerator:'100000000',completed_cycle_denominator:n},profit_factor:1.25,profit_factor_reason:null},
        histogram:[{lower_atoms:'-400000000',upper_atoms:'500000000',count:n}],positive_top_20_percent:null,concentration_reason:'fixture',positive_lorenz:null,positive_gini:.4,positive_lorenz_reason:null,
        ...(id==='missing'?{}:{percentage_analysis:id==='unavailable'?{available:false,reason:'opening_evidence_unavailable'}:percentage})}
      return route.fulfill({json:report})
    }
    if(path.includes('/sections/'))return route.fulfill({json:{available:false,reason:'page_is_not_population',rows:[]}})
    if(kind==='perpetual-equity-report'||kind==='perpetual-price-chart'||kind==='market-price-reference')return route.fulfill({json:{available:false,reason:'fixture_no_source'}})
    if(kind==='selected-replay')return route.fulfill({json:{status:'not_started'}})
    if(path.includes('/backtests/')&&!kind)return route.fulfill({json:{result_type:'usdt_perpetual',run_id:run,backtest_id:id,label:id,result_materialization:id==='summary'?'summary_only':'full',summary:{actual_fills:529,performance:{},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},execution_spec:{account:{scales,identity:{base_currency:currency,instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics?runId='+run)
  await expect(page.getByTestId('native-acf-summary')).toContainText('lag 1: 0.25 · 全量已平倉週期: 264')
  await page.goto('/metrics/backtests?runId='+run+'&backtestId=alpha')
  await expect(page.getByTestId('perpetual-result')).toHaveCount(1)
  await expect(page.getByTestId('trade-percentage-mean-win')).toHaveText('1.2345%')
  await expect(page.getByTestId('trade-percentage-mean-loss')).toHaveText('-2.345%')
  await expect(page.getByTestId('trade-percentage-population')).toContainText('264 / 529')
  await expect(page.getByTestId('native-acf-summary')).toContainText('lag 1: 0.25')
  const histogram=page.getByTestId('trade-percentage-histogram').locator('.js-plotly-plot')
  await expect(histogram).toBeVisible()
  expect(await histogram.evaluate((el:any)=>el.data[0].y)).toEqual([263,...Array(18).fill(0),1])
  const axis=await histogram.evaluate((el:any)=>({ticks:el.layout.xaxis.ticktext,angle:el.layout.xaxis.tickangle,hover:el.data[0].customdata}))
  expect(axis.ticks.length).toBeLessThanOrEqual(5);expect(axis.angle).toBe(0)
  expect(axis.ticks.every((label:string)=>label.length<=6)).toBe(true)
  expect(axis.hover).toHaveLength(20);expect(axis.hover[0]).toBe('-10% → -9%')
  const acf=page.getByTestId('trade-percentage-acf').locator('.js-plotly-plot')
  await expect(acf).toBeVisible()
  expect(await acf.evaluate((el:any)=>({lags:el.data[0].x,values:el.data[0].y,upper:el.data[1].y,lower:el.data[2].y}))).toEqual({lags:points.map(p=>p.lag),values:points.map(p=>p.correlation),upper:points.map(()=>.12062966115974606),lower:points.map(()=>-.12062966115974606)})
  await expect(page.getByTestId('trade-percentage-acf-band')).toContainText('不作顯著性判決')
  await expect(page.getByTestId('trade-report-amount-basis')).toContainText('USDT 金額分佈')
  const amount=page.getByTestId('trade-report-histogram').locator('.js-plotly-plot')
  await expect(amount).toBeVisible()
  expect(await amount.evaluate((el:any)=>el.layout.xaxis.title.text)).toContain('USDT')
  await expect(page.locator('section[data-screenshot-section="perpetual_trade_quality"]')).toHaveAttribute('data-capture-state','ready')
  await page.getByTestId('trade-percentage-analysis').screenshot({path:testInfo.outputPath('C1b-percentage-desktop.png')})
  await page.setViewportSize({width:390,height:844})
  await page.getByTestId('trade-percentage-analysis').screenshot({path:testInfo.outputPath('C1b-percentage-mobile.png')})
  await page.goto('/metrics?runId='+run)
  await page.locator('tbody tr').filter({hasText:'missing'}).getByRole('radio').check()
  await expect(page.getByTestId('native-acf-summary')).toContainText('載入所選候選')
  await expect(page.getByTestId('native-acf-summary')).not.toContainText('0.25');releaseMissing()
  await expect(page.getByTestId('native-acf-summary')).toContainText('未提供正式開倉部分來源')
  for(const [id,reason] of [['missing','未提供正式開倉部分來源'],['unavailable','封存帳本來源缺失'],['few','少於五個'],['constant','沒有變異']]){
    await page.goto('/metrics/backtests?runId='+run+'&backtestId='+id)
    await expect(page.getByTestId('native-acf-summary')).toContainText(reason)
    await expect(page.getByTestId('trade-percentage-acf')).toHaveCount(0)
    if(id==='missing'||id==='unavailable')await expect(page.getByTestId('trade-percentage-mean-win')).toHaveCount(0)
  }
  await page.goto('/metrics/backtests?runId='+run+'&backtestId=no-group')
  await expect(page.getByTestId('trade-percentage-mean-win')).toHaveText('未提供：沒有盈利週期')
  await page.goto('/metrics/backtests?runId='+run+'&backtestId=summary')
  await expect(page.getByTestId('native-acf-summary')).toContainText('僅保存摘要')
  await expect(page.getByTestId('trade-percentage-mean-win')).toHaveCount(0)
  expect(reportCalls).not.toContain('summary')
})

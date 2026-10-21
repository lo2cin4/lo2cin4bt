import { expect, test } from '@playwright/test'
const run='b1-risk-report', candidate='generic_config:single_backtest:fixed'
const scales={money_scale:8,price_scale:8,quantity_scale:3}
test('B1 native risk values and exact segment highlight in sole old page',async({page},testInfo)=>{
  test.setTimeout(90_000)
  const hash='sha256:'+'a'.repeat(64)
  const equityReport={schema_version:'perpetual_equity_report.v1',run_id:run,candidate_id:candidate,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,
    available:true,reason:null,capability_status:'available',valuation_row_count:43201,definitions:{anchor:'denominator only; excluded from session groups',coverage:'observed/partial'},
    statistics:{opening_equity_atoms:'9007199254740993',terminal_equity_atoms:'8007199254740993',start_time_ns:'1780272000000000000',end_time_ns:'1780272060000000000',total_simple_return:-0.1,total_return_reason:null,maximum_drawdown:-0.25,maximum_drawdown_reason:null,average_drawdown:-0.2,average_drawdown_reason:null,recovery_factor:-0.4,recovery_factor_reason:null,recovered_duration_p75_ns:'10000000000',recovered_duration_p90_ns:'10000000000',recovery_percentile_reason:null,deepest_drawdown_row_index:12345,recovery_segment_count:2,recovered_segment_count:1,longest_observed_duration_ns:'60000000000'},
    display_points:[{row_index:0,observation_time_ns:'1780272000000000000',session_label:'2026-05-31',opening_equity_anchor:true,equity_atoms:'9007199254740993',running_peak_atoms:'9007199254740993',drawdown:0,drawdown_reason:null},
      {row_index:12345,observation_time_ns:'1780272000000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'7007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.25,drawdown_reason:null},
      {row_index:43200,observation_time_ns:'1780272060000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'8007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.1,drawdown_reason:null}],
    recovery_segments:[{peak_row_index:0,first_underwater_row_index:1,recovery_row_index:2,peak_time_ns:'1780272000000000000',recovery_time_ns:'1780272010000000000',observed_until_time_ns:'1780272010000000000',duration_ns:'10000000000',status:'recovered'},
      {peak_row_index:2,first_underwater_row_index:3,recovery_row_index:null,peak_time_ns:'1780272010000000000',recovery_time_ns:null,observed_until_time_ns:'1780272060000000000',duration_ns:'50000000000',status:'open'}],recovery_segments_omitted_count:0,
    months:[{period:'2026-06',coverage:'observed',partial:true,first_session_label:'2026-06-01',last_session_label:'2026-06-30',observation_count:43200,baseline_equity_atoms:'9007199254740993',ending_equity_atoms:'8007199254740993',simple_return:0.1234567,reason:null}],
    years:[{period:'2026',coverage:'observed',partial:true,first_session_label:'2026-06-01',last_session_label:'2026-06-30',observation_count:43200,baseline_equity_atoms:'9007199254740993',ending_equity_atoms:'8007199254740993',simple_return:null,reason:'non_positive_period_baseline'}]}

  await page.route('**/api/app/**',async route=>{
    const url=new URL(route.request().url())
    if(url.pathname.endsWith('/perpetual-equity-report')) return route.fulfill({json:equityReport})
    if(url.pathname.endsWith('/perpetual-trade-report')) return route.fulfill({status:409,json:{error:{code:'fixture_no_trade',message:'B1 scope'}}})
    if(url.pathname.includes('/sections/')) return route.fulfill({json:{available:false,reason:'fixture_no_rows',rows:[]}})
    if(url.pathname.endsWith('/series')) return route.fulfill({json:{series:[]}})
    if(url.pathname.endsWith('/overview')) return route.fulfill({json:{rows:[]}})
    if(url.pathname.endsWith('/perpetual-price-chart')||url.pathname.endsWith('/market-price-reference')) return route.fulfill({json:{available:false,reason:'fixture_no_chart'}})
    if(url.pathname.endsWith('/selected-replay')) return route.fulfill({json:{status:'not_started'}})
    if(url.pathname.includes('/backtests/')) return route.fulfill({json:{result_type:'usdt_perpetual',label:'Generic B1',result_materialization:'full',summary:{actual_fills:0,performance:{},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  await expect(page.getByTestId('perpetual-result')).toHaveCount(1)
  await expect(page.getByTestId('equity-report-average-drawdown')).toHaveText('-20%')
  await expect(page.getByTestId('equity-report-recovery-factor')).toHaveText('-0.4')
  for(const p of ['p75','p90']) await expect(page.getByTestId('equity-report-recovery-'+p)).toHaveAttribute('title','10000000000 ns')
  await expect(page.getByTestId('equity-report-counts')).toContainText('43201 / 3')
  await expect(page.getByTestId('equity-report-highlight')).toContainText('尚未恢復')
  const plot=page.getByTestId('equity-report-drawdown').locator('.js-plotly-plot')
  await expect(plot).toBeVisible()
  const shape=await plot.evaluate((el:any)=>({shape:el.layout.shapes[0],xs:el.data[0].x}))
  expect(shape.shape.xref).toBe('x'); expect(shape.shape.yref).toBe('paper')
  expect(shape.shape.x0).not.toBe(shape.xs[0]); expect(shape.shape.x1).toBe(shape.xs[2])
  const label=await page.getByTestId('equity-report-highlight').textContent()
  expect(label).toContain(shape.shape.x0+' → '+shape.shape.x1)
  await page.setViewportSize({width:390,height:844})
  await page.getByTestId('perpetual-equity-report').screenshot({path:testInfo.outputPath('B1-mocked-risk.png')})
})
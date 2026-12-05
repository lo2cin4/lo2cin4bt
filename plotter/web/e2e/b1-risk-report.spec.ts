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
      {row_index:12345,observation_time_ns:'1780272040000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'7007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.25,drawdown_reason:null},
      {row_index:43200,observation_time_ns:'1780272060000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'8007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.1,drawdown_reason:null}],
    maximum_drawdown_segment:{peak_row_index:2,first_underwater_row_index:3,trough_row_index:12345,recovery_row_index:null,peak_time_ns:'1780272010000000000',trough_time_ns:'1780272040000000000',recovery_time_ns:null,observed_until_time_ns:'1780272060000000000',duration_ns:'50000000000',drawdown:-0.25,status:'open'},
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
  await expect(page.getByTestId('equity-report-average-drawdown')).toHaveText('-20.00%')
  await expect(page.getByTestId('equity-report-recovery-factor')).toHaveText('-0.40')
  for(const p of ['p75','p90']) await expect(page.getByTestId('equity-report-recovery-'+p)).toHaveAttribute('title',/10000000000 ns/)
  await expect(page.getByTestId('equity-report-counts')).toContainText('43201 / 3')
  await expect(page.getByTestId('equity-report-longest-duration')).toContainText('尚未恢復')
  await expect(page.getByTestId('equity-report-highlight')).toContainText('觀察至')
  const plot=page.getByTestId('equity-report-drawdown').locator('.js-plotly-plot')
  await expect(plot).toBeVisible()
  const shape=await plot.evaluate((el:any)=>({shape:el.layout.shapes[0],xs:el.data[0].x,trough:el.data[1]}))
  expect(shape.shape.xref).toBe('x'); expect(shape.shape.yref).toBe('paper')
  expect(shape.shape.x0).not.toBe(shape.xs[0]); expect(shape.shape.x1).toBe(shape.xs[2])
  expect(shape.trough.x[0]).toBe(shape.xs[1]); expect(shape.trough.y[0]).toBe(-0.25)
  await expect(page.getByTestId('equity-report-mdd-highlight')).toContainText('-25.00%')
  await page.setViewportSize({width:390,height:844})
  await page.getByTestId('perpetual-equity-report').screenshot({path:testInfo.outputPath('B1-mocked-risk.png')})
})

test('drawdown chart highlights deeper later episode rather than earlier longer episode',async({page})=>{
  test.setTimeout(90_000)
  const hash='sha256:'+'b'.repeat(64)
  // Earlier longer shallow drawdown (1999-2006, 2759d, -14.76%) vs later deeper drawdown (2015-2019, 1421d, -16.63%)
  const equityReport={schema_version:'perpetual_equity_report.v1',run_id:run,candidate_id:candidate,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,
    available:true,reason:null,capability_status:'available',valuation_row_count:16332,definitions:{},
    statistics:{opening_equity_atoms:'100000000000000',terminal_equity_atoms:'646147847428300',start_time_ns:'925243200000000000',end_time_ns:'1552680000000000000',total_simple_return:5.46,total_return_reason:null,maximum_drawdown:-0.16626545114758443,maximum_drawdown_reason:null,average_drawdown:-0.01615,average_drawdown_reason:null,recovery_factor:32.85,recovery_factor_reason:null,recovered_duration_p75_ns:'1036800000000000',recovered_duration_p90_ns:'3974400000000000',recovery_percentile_reason:null,deepest_drawdown_row_index:14344,recovery_segment_count:2,recovered_segment_count:2,longest_observed_duration_ns:'238381200000000000'},
    display_points:[
      {row_index:9396,observation_time_ns:'925243200000000000',session_label:'1999-04-27',opening_equity_anchor:true,equity_atoms:'487542774706500',running_peak_atoms:'487542774706500',drawdown:0,drawdown_reason:null},
      {row_index:10368,observation_time_ns:'1047416400000000000',session_label:'2003-03-11',opening_equity_anchor:false,equity_atoms:'415589601222700',running_peak_atoms:'487542774706500',drawdown:-0.1475833,drawdown_reason:null},
      {row_index:11298,observation_time_ns:'1163624400000000000',session_label:'2006-11-15',opening_equity_anchor:false,equity_atoms:'488426128000000',running_peak_atoms:'488426128000000',drawdown:0,drawdown_reason:null},
      {row_index:13420,observation_time_ns:'1429905600000000000',session_label:'2015-04-24',opening_equity_anchor:false,equity_atoms:'625879459974700',running_peak_atoms:'625879459974700',drawdown:0,drawdown_reason:null},
      {row_index:14344,observation_time_ns:'1545674400000000000',session_label:'2018-12-24',opening_equity_anchor:false,equity_atoms:'521817329198000',running_peak_atoms:'625879459974700',drawdown:-0.16626545114758443,drawdown_reason:null},
      {row_index:14399,observation_time_ns:'1552680000000000000',session_label:'2019-03-15',opening_equity_anchor:false,equity_atoms:'626416551000000',running_peak_atoms:'626416551000000',drawdown:0,drawdown_reason:null}],
    maximum_drawdown_segment:{peak_row_index:13420,first_underwater_row_index:13421,trough_row_index:14344,recovery_row_index:14399,peak_time_ns:'1429905600000000000',trough_time_ns:'1545674400000000000',recovery_time_ns:'1552680000000000000',observed_until_time_ns:'1552680000000000000',duration_ns:'122774400000000000',drawdown:-0.16626545114758443,status:'recovered'},
    recovery_segments:[
      {peak_row_index:9396,first_underwater_row_index:9397,recovery_row_index:11298,peak_time_ns:'925243200000000000',recovery_time_ns:'1163624400000000000',observed_until_time_ns:'1163624400000000000',duration_ns:'238381200000000000',status:'recovered'},
      {peak_row_index:13420,first_underwater_row_index:13421,recovery_row_index:14399,peak_time_ns:'1429905600000000000',recovery_time_ns:'1552680000000000000',observed_until_time_ns:'1552680000000000000',duration_ns:'122774400000000000',status:'recovered'}],
    recovery_segments_omitted_count:0,months:[],years:[]}

  await page.route('**/api/app/**',async route=>{
    const url=new URL(route.request().url())
    if(url.pathname.endsWith('/perpetual-equity-report')) return route.fulfill({json:equityReport})
    if(url.pathname.endsWith('/perpetual-trade-report')) return route.fulfill({status:409,json:{error:{code:'fixture_no_trade',message:'B1 scope'}}})
    if(url.pathname.includes('/sections/')) return route.fulfill({json:{available:false,reason:'fixture_no_rows',rows:[]}})
    if(url.pathname.endsWith('/series')) return route.fulfill({json:{series:[]}})
    if(url.pathname.endsWith('/overview')) return route.fulfill({json:{rows:[]}})
    if(url.pathname.endsWith('/perpetual-price-chart')||url.pathname.endsWith('/market-price-reference')) return route.fulfill({json:{available:false,reason:'fixture_no_chart'}})
    if(url.pathname.endsWith('/selected-replay')) return route.fulfill({json:{status:'not_started'}})
    if(url.pathname.includes('/backtests/')) return route.fulfill({json:{result_type:'usdt_perpetual',label:'Midterms MDD Regression',result_materialization:'full',summary:{actual_fills:0,performance:{},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  const plot=page.getByTestId('equity-report-drawdown').locator('.js-plotly-plot')
  await expect(plot).toBeVisible()
  const chart=await plot.evaluate((el:any)=>({shape:el.layout.shapes[0],trough:el.data[1]}))
  expect(chart.shape.x0).toContain('2015-04-24')
  expect(chart.shape.x1).toContain('2019-03-15')
  expect(chart.trough.x[0]).toContain('2018-12-24')
  expect(chart.trough.y[0]).toBeCloseTo(-0.16626545,6)
  await expect(page.getByTestId('equity-report-mdd-highlight')).toContainText('2015-04-24')
  await expect(page.getByTestId('equity-report-mdd-highlight')).toContainText('2018-12-24')
  await expect(page.getByTestId('equity-report-mdd-highlight')).toContainText('2019-03-15')
  await expect(page.getByTestId('equity-report-highlight')).toContainText('1999-04-27')
  await expect(page.getByTestId('equity-report-highlight')).toContainText('2006-11-15')
})
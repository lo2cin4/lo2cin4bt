import { expect,test } from '@playwright/test'
test('B2 full native outcomes and positive-profit concentration in the sole old page',async({page},testInfo)=>{
  test.setTimeout(90_000)
  const run='generic-b2',candidate='arbitrary:matrix:fixed',hash='sha256:'+'a'.repeat(64)
  const scales={money_scale:8,price_scale:8,quantity_scale:3}
  let noWinners=false
  const report={schema_version:'perpetual_trade_report.v1',run_id:run,candidate_id:candidate,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,
    available:true,reason:null,capability_status:'mixed',cycle_row_count:265,histogram_basis:'net_realized_currency_amount',
    statistics:{completed_count:264,open_count:1,winning_count:100,losing_count:160,breakeven_count:4,completed_net_realized_atoms:'10000000000',positive_net_realized_atoms:'20000000000',negative_net_realized_atoms:'-10000000000',mean_pnl:{atoms_numerator:'10000000000',completed_cycle_denominator:264},profit_factor:2,profit_factor_reason:null},
    histogram:[{lower_atoms:'-10000000000',upper_atoms:'20000000000',count:264}],
    positive_top_20_percent:{population:'positive_completed_cycles_top_ceil_20_percent',positive_cycle_count:100,selected_cycle_count:20,selected_positive_atoms:'10000000000',all_positive_atoms:'20000000000',fraction:0.5},concentration_reason:null,
    positive_lorenz:{population:'positive_completed_cycles_ascending_net_realized_atoms',positive_cycle_count:100,all_positive_atoms:'20000000000',display_points:[{positive_cycle_index:0,cycle_fraction:0,profit_fraction:0},{positive_cycle_index:50,cycle_fraction:0.5,profit_fraction:0.2},{positive_cycle_index:100,cycle_fraction:1,profit_fraction:1}]},positive_gini:0.4,positive_lorenz_reason:null}
  await page.route('**/api/app/**',async route=>{
    const url=new URL(route.request().url())
    if(url.pathname.endsWith('/perpetual-trade-report')) return route.fulfill({json:noWinners?{...report,statistics:{...report.statistics,winning_count:0,losing_count:260,completed_net_realized_atoms:'-10000000000',positive_net_realized_atoms:'0',mean_pnl:{atoms_numerator:'-10000000000',completed_cycle_denominator:264},profit_factor:0},positive_top_20_percent:null,concentration_reason:'no_positive_pnl',positive_lorenz:null,positive_gini:null,positive_lorenz_reason:'no_positive_pnl'}:report})
    if(url.pathname.includes('/sections/')) return route.fulfill({json:{available:false,reason:'one_page_is_not_population',rows:[{cycle_id:'only-visible-row'}]}})
    if(url.pathname.endsWith('/series')) return route.fulfill({json:{series:[]}})
    if(url.pathname.endsWith('/overview')) return route.fulfill({json:{rows:[]}})
    if(url.pathname.endsWith('/perpetual-equity-report')||url.pathname.endsWith('/perpetual-price-chart')||url.pathname.endsWith('/market-price-reference')) return route.fulfill({json:{available:false,reason:'B2_fixture_no_source'}})
    if(url.pathname.endsWith('/selected-replay')) return route.fulfill({json:{status:'not_started'}})
    if(url.pathname.includes('/backtests/')) return route.fulfill({json:{result_type:'usdt_perpetual',label:'Generic B2',result_materialization:'full',summary:{actual_fills:1,performance:{},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  await expect(page.getByTestId('perpetual-result')).toHaveCount(1)
  await expect(page.getByTestId('perpetual-trade-quality')).toHaveCount(1)
  await expect(page.getByTestId('trade-report-full-count')).toContainText('265 / 264')
  for(const [key,value] of [['winning_count','100'],['losing_count','160'],['breakeven_count','4']]) await expect(page.getByTestId('trade-report-'+key)).toHaveText(value)
  const donut=page.getByTestId('trade-report-outcome-donut').locator('.js-plotly-plot')
  await expect(donut).toBeVisible()
  expect(await donut.evaluate((el:any)=>el.data[0].values)).toEqual([100,160,4])
  const lorenz=page.getByTestId('trade-report-positive-lorenz').locator('.js-plotly-plot')
  await expect(lorenz).toBeVisible()
  expect(await lorenz.evaluate((el:any)=>({x:el.data[0].x,y:el.data[0].y,equality:el.data[1].y}))).toEqual({x:[0,0.5,1],y:[0,0.2,1],equality:[0,1]})
  await expect(page.getByTestId('trade-report-positive-gini')).toHaveText('Gini: 0.4')
  await expect(page.getByTestId('trade-report-lorenz-count')).toContainText('100 / 3')
  await expect(page.getByTestId('trade-report-mean-amount')).toContainText('100.00000000 USDT / 264')
  await expect(page.getByTestId('trade-report-profit-factor')).toContainText('倍數')
  await expect(page.getByTestId('trade-report-concentration')).toContainText('20 / 100')
  await expect(page.locator('section[data-screenshot-section="perpetual_trade_quality"]')).toHaveAttribute('data-capture-state','ready')
  await page.setViewportSize({width:390,height:844})
  await page.getByTestId('perpetual-trade-quality').screenshot({path:testInfo.outputPath('B2-mocked-trade-analysis.png')})
  noWinners=true;await page.reload()
  await expect(page.getByTestId('trade-report-lorenz-unavailable')).toContainText('沒有已平倉正盈利週期')
  await expect(page.getByTestId('trade-report-positive-lorenz')).toHaveCount(0)
  await expect(page.getByTestId('trade-report-positive-gini')).toContainText('未提供')
})

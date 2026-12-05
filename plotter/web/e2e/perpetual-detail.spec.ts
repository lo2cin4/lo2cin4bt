import { expect, test } from '@playwright/test'
import { readFileSync } from 'node:fs'

const run = 'perpetual-view-contract'
const candidate = 'generic_config:single_backtest:fixed'
const scales = { money_scale: 8, price_scale: 8, quantity_scale: 3 }

test('C2c equity and trade reports render Rust values and unavailable at 390px', async ({page}, testInfo) => {
  test.setTimeout(90_000)
  let state = 'mixed'
  let reportRequests = 0
  let equityRequests = 0
  let captureFailure = false
  let releaseReports!: () => void
  const reportsGate = new Promise<void>(resolve=>{releaseReports=resolve})
  const hash = 'sha256:' + 'a'.repeat(64)
  const report = {schema_version:'perpetual_trade_report.v1',run_id:run,candidate_id:candidate,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,
    available:true,reason:null,capability_status:'mixed',histogram_basis:'net_realized_currency_amount',
    statistics:{completed_count:3,open_count:1,winning_count:1,losing_count:1,breakeven_count:1,
      completed_net_realized_atoms:'9007199254740993',positive_net_realized_atoms:'9007199354740993',negative_net_realized_atoms:'-100000000',
      mean_pnl:{atoms_numerator:'9007199254740993',completed_cycle_denominator:3},profit_factor:90071993.54740994,profit_factor_reason:null},
    histogram:[{lower_atoms:'-100000000',upper_atoms:'0',count:2},{lower_atoms:'1',upper_atoms:'9007199354740993',count:1}],
    positive_top_20_percent:{population:'positive_completed_cycles_top_ceil_20_percent',positive_cycle_count:1,selected_cycle_count:1,selected_positive_atoms:'9007199354740993',all_positive_atoms:'9007199354740993',fraction:1},concentration_reason:null}
  const equityReport={schema_version:'perpetual_equity_report.v1',run_id:run,candidate_id:candidate,source_hash:hash,scope:'candidate',currency:'USDT',money_scale:8,
    available:true,reason:null,capability_status:'available',valuation_row_count:43201,definitions:{anchor:'denominator only; excluded from session groups',coverage:'observed/partial'},
    statistics:{opening_equity_atoms:'9007199254740993',terminal_equity_atoms:'8007199254740993',start_time_ns:'1780272000000000000',end_time_ns:'1780272060000000000',total_simple_return:-0.1,total_return_reason:null,maximum_drawdown:-0.25,maximum_drawdown_reason:null,deepest_drawdown_row_index:12345,recovery_segment_count:2,recovered_segment_count:1,longest_observed_duration_ns:'60000000000'},
    display_points:[{row_index:0,observation_time_ns:'1780272000000000000',session_label:'2026-05-31',opening_equity_anchor:true,equity_atoms:'9007199254740993',running_peak_atoms:'9007199254740993',drawdown:0,drawdown_reason:null},
      {row_index:12345,observation_time_ns:'1780272000000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'7007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.25,drawdown_reason:null},
      {row_index:43200,observation_time_ns:'1780272060000000000',session_label:'2026-06-01',opening_equity_anchor:false,equity_atoms:'8007199254740993',running_peak_atoms:'9007199254740993',drawdown:-0.1,drawdown_reason:null}],
    maximum_drawdown_segment:{peak_row_index:2,first_underwater_row_index:3,trough_row_index:12345,recovery_row_index:null,peak_time_ns:'1780272010000000000',trough_time_ns:'1780272000000000000',recovery_time_ns:null,observed_until_time_ns:'1780272060000000000',duration_ns:'50000000000',drawdown:-0.25,status:'open'},
    recovery_segments:[{peak_row_index:0,first_underwater_row_index:1,recovery_row_index:2,peak_time_ns:'1780272000000000000',recovery_time_ns:'1780272010000000000',observed_until_time_ns:'1780272010000000000',duration_ns:'10000000000',status:'recovered'},
      {peak_row_index:2,first_underwater_row_index:3,recovery_row_index:null,peak_time_ns:'1780272010000000000',recovery_time_ns:null,observed_until_time_ns:'1780272060000000000',duration_ns:'50000000000',status:'open'}],recovery_segments_omitted_count:0,
    months:[{period:'2026-06',coverage:'observed',partial:true,first_session_label:'2026-06-01',last_session_label:'2026-06-30',observation_count:43200,baseline_equity_atoms:'9007199254740993',ending_equity_atoms:'8007199254740993',simple_return:0.1234567,reason:null}],
    years:[{period:'2026',coverage:'observed',partial:true,first_session_label:'2026-06-01',last_session_label:'2026-06-30',observation_count:43200,baseline_equity_atoms:'9007199254740993',ending_equity_atoms:'8007199254740993',simple_return:null,reason:'non_positive_period_baseline'}]}
  await page.route('**/api/app/**', async route => {
    const url = new URL(route.request().url())
    if(url.pathname.endsWith('/screenshots')) return route.fulfill(captureFailure ? {status:409,json:{error:{code:'capture_failed',message:'fixture failure'}}} : {json:{output_dir:'fixture',files:['summary.png','quality.png','equity.png']}})
    if(url.pathname.endsWith('/perpetual-equity-report')) {
      equityRequests++
      if(state==='mixed') await reportsGate
      if(state==='error') return route.fulfill({status:409,json:{error:{code:'perpetual_equity_report_invalid',message:'source mismatch'}}})
      if(state==='identity') return route.fulfill({json:{...equityReport,candidate_id:'foreign'}})
      if(state==='unavailable') return route.fulfill({json:{...equityReport,available:false,reason:'valuation_budget_exceeded',statistics:null,display_points:[],recovery_segments:[],months:[],years:[]}})
      return route.fulfill({json:equityReport})
    }
    if(url.pathname.endsWith('/perpetual-trade-report')) {
      reportRequests++
      if(state==='mixed') await reportsGate
      if(state==='error') return route.fulfill({status:409,json:{error:{code:'perpetual_trade_report_invalid',message:'source mismatch'}}})
      if(state==='identity') return route.fulfill({json:{...report,candidate_id:'wrong-candidate'}})
      if(state==='unavailable') return route.fulfill({json:{...report,available:false,statistics:null,capability_status:'unavailable',reason:'cycle_budget_exceeded',histogram:[],positive_top_20_percent:null}})
      if(state==='zero') return route.fulfill({json:{...report,capability_status:'no_completed_cycles',statistics:{...report.statistics,completed_count:0,winning_count:0,losing_count:0,breakeven_count:0,completed_net_realized_atoms:'0',positive_net_realized_atoms:'0',negative_net_realized_atoms:'0',mean_pnl:null,profit_factor:null,profit_factor_reason:'no_completed_cycles'},histogram:[],positive_top_20_percent:null,concentration_reason:'no_positive_pnl'}})
      if(state==='winning') return route.fulfill({json:{...report,capability_status:'all_winning',statistics:{...report.statistics,profit_factor:null,profit_factor_reason:'no_losing_pnl'}}})
      return route.fulfill({json:report})
    }
    if(url.pathname.endsWith('/perpetual-price-chart')) return route.fulfill({json:{available:false,reason:'mock_no_chart'}})
    if(url.pathname.includes('/sections/')) return route.fulfill({json:{available:false,reason:'mock_no_rows',rows:[]}})
    if(url.pathname.endsWith('/selected-replay')) return route.fulfill({json:{status:'not_started'}})
    if(url.pathname.endsWith('/series')) return route.fulfill({json:{series:[]}})
    if(url.pathname.endsWith('/overview')) return route.fulfill({json:{rows:[]}})
    if(url.pathname.includes('/backtests/')) return route.fulfill({json:{result_type:'usdt_perpetual',label:'Generic perpetual',result_materialization:state==='summary'?'summary_only':'full',
      summary:{actual_fills:3,closed_trade_statistics_available:true,performance:{},terminal:{wallet:'0',equity:'0',quantity:'0',fees:'0',funding_net:'0'}},
      execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TESTUSDT'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}},open_eligibility:'first_strictly_later_open',capacity_policy:'known_completed_volume.v1',liquidation_policy:'reject_unsupported.v1'}}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  const captureRoot=page.getByTestId('perpetual-result')
  await expect(captureRoot).toHaveAttribute('data-capture-run-id',run)
  await expect(captureRoot).toHaveAttribute('data-capture-candidate-id',candidate)
  const captureSection=(id:string)=>page.locator(`section[data-screenshot-section="${id}"]`)
  await expect(captureSection('perpetual_trade_quality')).toHaveAttribute('data-capture-state','loading')
  await expect(captureSection('perpetual_equity_report')).toHaveAttribute('data-capture-state','loading')
  releaseReports()
  const card = page.getByTestId('perpetual-trade-quality')
  await expect(page.getByTestId('trade-report-completed_count')).toHaveText('3')
  await expect(page.getByTestId('trade-report-open_count')).toHaveText('1')
  await expect(page.getByTestId('trade-report-completed_net_realized_atoms')).toHaveText('90071992.54740993 USDT')
  await expect(page.getByTestId('trade-report-profit-factor')).toContainText(String(report.statistics.profit_factor))
  await expect(page.getByTestId('trade-report-profit-factor')).toContainText('獲利因子')
  await expect(page.getByTestId('trade-report-concentration')).toContainText('90071993.54740993 USDT')
  await expect(page.getByTestId('trade-report-concentration')).not.toContainText('ceil')
  await expect(page.getByTestId('trade-report-concentration')).toHaveAttribute('title',/ceil\(20%\)/)
  const exactBins=page.getByTestId('trade-report-exact-bins')
  await expect(exactBins).not.toHaveAttribute('open','')
  await expect(exactBins.locator('dl')).not.toBeVisible()
  await exactBins.locator('summary').click()
  await expect(exactBins.locator('summary')).toHaveText('查看全部 2 個區間的精確金額')
  await expect(exactBins.locator('dt')).toHaveText(['-1.00000000 USDT → 0.00000000 USDT','0.00000001 USDT → 90071993.54740993 USDT'])
  await expect(exactBins.locator('dd')).toHaveText(['2 筆','1 筆'])
  await exactBins.locator('summary').click()
  const equityCard=page.getByTestId('perpetual-equity-report')
  await expect(page.getByTestId('equity-report-opening')).toHaveText('90071992.54740993 USDT')
  await expect(page.getByTestId('equity-report-terminal')).toHaveText('80071992.54740993 USDT')
  await expect(page.getByTestId('equity-report-mdd')).toHaveText('-25%')
  await expect(page.getByTestId('equity-report-counts')).toContainText('43201 / 3')
  await expect(page.getByTestId('equity-report-months')).toContainText('觀察區間／非完整期間')
  await expect(page.getByTestId('equity-report-months')).toContainText('12.3457%')
  await expect(page.getByTestId('equity-report-years')).toContainText('non_positive_period_baseline')
  await expect(page.getByTestId('equity-report-years')).toContainText('只涵蓋已觀察期間，並非完整月／年')
  await expect(page.getByTestId('equity-report-year-summary')).not.toContainText('partial=true')
  await expect(page.getByTestId('equity-report-year-summary').locator('span[title]')).toHaveAttribute('title',/coverage=observed · partial=true/)
  await expect(equityCard).toContainText('期初基準點只用作報酬分母與歷史最高淨值的起點')
  await expect(page.getByTestId('equity-report-months')).toContainText('交易日期')
  await expect(equityCard).toContainText('未恢復；觀察至')
  await expect(page.getByTestId('equity-report-recovery-counts')).toContainText('2 / 1 / 0 日 0 小時 1 分鐘')
  await expect(page.getByTestId('equity-report-recovery-counts').locator('[title]')).toHaveAttribute('title','60000000000 ns')
  await expect(page.getByTestId('equity-report-recovery-omitted')).toContainText('省略: 0')
  const dd=page.getByTestId('equity-report-drawdown').locator('.js-plotly-plot')
  await expect(dd).toBeVisible()
  const fullIds=['perpetual_summary','perpetual_equity_curve','perpetual_price','perpetual_trade_quality','perpetual_equity_report','perpetual_source_cost','perpetual_event_detail']
  expect(await captureRoot.locator('section[data-screenshot-section]').evaluateAll(elements=>elements.map(el=>el.getAttribute('data-screenshot-section')).sort())).toEqual([...fullIds].sort())
  for(const id of fullIds) await expect(captureSection(id)).toHaveCount(1)
  for(const id of ['perpetual_summary','perpetual_trade_quality','perpetual_equity_report']) await expect(captureSection(id)).toHaveAttribute('data-capture-state','ready')
  for(const id of ['perpetual_equity_curve','perpetual_price','perpetual_source_cost','perpetual_event_detail']) {
    await expect(captureSection(id)).toHaveAttribute('data-capture-state','unavailable')
    await expect(captureSection(id)).toHaveAttribute('data-capture-reason',/.+/)
  }
  const curve=await dd.evaluate((el:any)=>({y:el.data[0].y,x:el.data[0].x}))
  const monthly=page.getByTestId('equity-report-monthly-heatmap').locator('.js-plotly-plot')
  await expect(monthly).toBeVisible()
  const monthData=await monthly.evaluate((el:any)=>({x:el.data[0].x,z:el.data[0].z,text:el.data[0].text}))
  expect(monthData.x).toEqual(['2026-06']);expect(monthData.z).toEqual([[0.1234567]])
  expect(monthData.text[0][0]).toContain('coverage=observed · partial=true')
  await expect(page.getByTestId('equity-report-months')).toContainText('12.3457%')
  await expect(page.getByTestId('equity-report-year-summary')).toContainText('non_positive_period_baseline')
  expect(curve.y).toEqual([0,-0.25,-0.1]);expect(curve.x[0]).toBe(curve.x[1])
  const chart=page.getByTestId('trade-report-histogram').locator('.js-plotly-plot')
  await expect(chart).toBeVisible()
  const plotted=await chart.evaluate((el:any)=>({x:el.data[0].x,y:el.data[0].y,type:el.layout.xaxis.type}))
  expect(plotted).toEqual({x:['-1.00000000 USDT → 0.00000000 USDT','0.00000001 USDT → 90071993.54740993 USDT'],y:[2,1],type:'category'})
  await card.getByText('報告來源身份').click()
  await expect(page.getByTestId('trade-report-source-hash')).toHaveText(hash)
  await page.setViewportSize({width:390,height:844})
  await expect.poll(()=>chart.evaluate((el:any)=>el._fullLayout.width <= el.parentElement.clientWidth + 1)).toBe(true)
  await expect.poll(()=>dd.evaluate((el:any)=>el._fullLayout.width <= el.parentElement.clientWidth + 1)).toBe(true)
  const metric=page.getByTestId('trade-report-completed_net_realized_atoms')
  const bounds=await metric.evaluate(el=>{const card=el.closest('.metric-card')!;const a=el.getBoundingClientRect(),b=card.getBoundingClientRect();const range=document.createRange();range.selectNodeContents(el);return {left:a.left-b.left,right:b.right-a.right,text:range.toString(),overflow:card.scrollWidth-card.clientWidth}})
  expect(bounds.left).toBeGreaterThanOrEqual(0);expect(bounds.right).toBeGreaterThanOrEqual(0);expect(bounds.overflow).toBeLessThanOrEqual(1);expect(bounds.text).toBe('90071992.54740993 USDT')
  await card.screenshot({path:testInfo.outputPath('C1c-mocked-narrow-quality.png')})
  const equityBounds=await page.getByTestId('equity-report-opening').evaluate(el=>{const card=el.closest('.metric-card')!;const a=el.getBoundingClientRect(),b=card.getBoundingClientRect();return {left:a.left-b.left,right:b.right-a.right,text:el.textContent}})
  expect(equityBounds.left).toBeGreaterThanOrEqual(0);expect(equityBounds.right).toBeGreaterThanOrEqual(0);expect(equityBounds.text).toBe('90071992.54740993 USDT')
  await equityCard.screenshot({path:testInfo.outputPath('C2c-mocked-narrow-equity.png')})
  await page.getByRole('button',{name:'Mosaic 關閉',exact:true}).click()
  await expect(metric).toHaveCSS('visibility','hidden')
  await expect(chart).toHaveCSS('visibility','hidden')
  const mask=await captureSection('perpetual_trade_quality').locator('.section-body').evaluate(el=>{const s=getComputedStyle(el,'::after');return {background:s.backgroundColor,content:s.content}})
  expect(mask).toEqual({background:'rgb(23, 27, 36)',content:'"Mosaic"'})
  await captureSection('perpetual_trade_quality').screenshot({path:testInfo.outputPath('D2-mosaic-narrow.png')})
  await page.getByRole('button',{name:'一鍵下載',exact:true}).click()
  await expect(page.getByRole('button',{name:'已儲存 3 張 PNG',exact:true})).toBeVisible()
  captureFailure=true
  await page.getByRole('button',{name:'已儲存 3 張 PNG',exact:true}).click()
  await expect(page.getByRole('button',{name:'截圖失敗',exact:true})).toBeVisible()
  await expect(page.getByRole('button',{name:'已儲存 3 張 PNG',exact:true})).toHaveCount(0)
  await page.getByRole('button',{name:'Mosaic 已開',exact:true}).click()
  await expect(metric).toHaveCSS('visibility','visible')
  await expect(chart).toHaveCSS('visibility','visible')
  for(const next of ['unavailable','zero','winning','identity','error']) {
    state=next; await page.reload()
    if(next==='unavailable') {await expect(page.getByTestId('trade-report-unavailable')).toContainText('cycle_budget_exceeded');await expect(page.getByTestId('trade-report-completed_count')).toHaveCount(0);await expect(page.getByTestId('equity-report-unavailable')).toContainText('valuation_budget_exceeded');await expect(page.getByTestId('equity-report-drawdown')).toHaveCount(0);await expect(captureSection('perpetual_trade_quality')).toHaveAttribute('data-capture-state','unavailable');await expect(captureSection('perpetual_equity_report')).toHaveAttribute('data-capture-reason','valuation_budget_exceeded')}
    if(next==='zero') {await expect(page.getByTestId('trade-report-zero')).toBeVisible();await expect(page.getByTestId('trade-report-histogram')).toHaveCount(0)}
    if(next==='winning') await expect(page.getByTestId('trade-report-profit-factor')).toContainText('no_losing_pnl')
    if(next==='identity'||next==='error') {await expect(page.getByTestId('trade-report-error')).toBeVisible();await expect(page.getByTestId('trade-report-histogram')).toHaveCount(0);await expect(page.getByTestId('equity-report-error')).toBeVisible();await expect(captureSection('perpetual_trade_quality')).toHaveAttribute('data-capture-state','error');await expect(captureSection('perpetual_equity_report')).toHaveAttribute('data-capture-state','error')}
  }
  const before=reportRequests
  const equityBefore=equityRequests
  state='summary';await page.reload()
  await expect(page.getByTestId('selected-replay-control')).toBeVisible()
  await expect(card).toContainText('僅保存摘要')
  expect(reportRequests).toBe(before)
  expect(equityRequests).toBe(equityBefore)
  await expect(equityCard).toContainText('僅保存摘要')
  await expect(monthly).toHaveCount(0)
  await expect(page.locator('[data-capture-run-id]')).toHaveAttribute('data-capture-run-id',run)
  await expect(page.locator('[data-capture-run-id]')).toHaveAttribute('data-capture-candidate-id',candidate)
  await expect(page.locator('section[data-screenshot-section]')).toHaveCount(1)
  await expect(captureSection('perpetual_summary_replay')).toHaveAttribute('data-capture-state','ready')
  await page.getByRole('button',{name:'Mosaic 關閉',exact:true}).click()
  await expect(captureSection('perpetual_summary_replay').locator('.section-body > p').first()).toHaveCSS('visibility','hidden')
  await page.getByRole('button',{name:'Mosaic 已開',exact:true}).click()
  // The presentation-only polish must preserve the existing cycle -> exact fill link.
  let exactFill: string | null=null
  await page.route('**/sections/**',async route=>{
    const url=new URL(route.request().url()),section=url.pathname.split('/').at(-1)
    exactFill=url.searchParams.get('fill_id')
    const fill={fill_id:'native-exact-fill-0001',event_time_ns:'1780272000000000000',price_atoms:'7302640000000',quantity_atoms:'1234',fee_atoms:'987654321',open_cycle_id:'cycle-1',close_cycle_id:null}
    const rows=section==='perpetual_trade_cycles'?[{cycle_id:'cycle-1',entry_time_ns:'1780272000000000000',exit_time_ns:null,completed:false,side:'long'}]:section==='perpetual_fills'?[fill]:[]
    await route.fulfill({json:{run_id:run,candidate_id:candidate,section,scales,currency:'USDT',rows,pagination:{offset:0,has_next:false,row_count:rows.length,next_cursor:null,page_size:100}}})
  })
  state='mixed';await page.reload()
  await page.getByTestId('perpetual-family').selectOption('perpetual_trade_cycles')
  await page.getByTestId('perpetual-row').filter({hasText:'cycle-1'}).click()
  await page.getByRole('button',{name:'native-exact-fill-0001',exact:true}).click()
  await expect.poll(()=>exactFill).toBe('native-exact-fill-0001')
})

test('perpetual view preserves exact money and resets pagination when changing family', async ({ page }, testInfo) => {
  test.setTimeout(90_000)
  let summaryOnly = false
  let sourceState = 'partial'
  const sourceAudit = {available:true,scope:'run',run_id:run,candidate_audit_available:false,lineage_status:'partial',coverage_level:'indicator',
    audit:{row_count:43200,missing_ratio:0,duplicate_timestamp_count:0,monotonic_time:true,audit_available:false},coverage_audit_status:'not_provided',
    input_sources:[{provider:'binance',symbols:['TESTUSDT'],calendar_id:'CRYPTO_24_7',requested_start:'2026-06-01T00:00:00Z',requested_end:'2026-07-01T00:00:00Z'}],
    warnings:['static_or_current_universe_may_have_survivorship_bias'],seal_receipt:{available:false,reason:'not_declared_in_lineage'}}
  let chartState = 'full'
  const chartRequests: URL[] = []
  const exactFillId = 'outside-page::fill::9007199254740993/&?'
  const markers = [
    {fill_id:'open-fill',event_time_ns:'1780272000000000001',price_atoms:'9007199254740993',side:'Sell',open_cycle_id:'open-cycle'},
    {fill_id:'close-fill',event_time_ns:'1780272060000000002',price_atoms:'100000000',side:'Buy',close_cycle_id:'close-cycle'},
    {fill_id:exactFillId,event_time_ns:'1780272120000000003',price_atoms:'9007199254740993',side:'Sell',open_cycle_id:'new-cycle',close_cycle_id:'old-cycle'},
    {fill_id:'other-fill',event_time_ns:'1780272180000000004',price_atoms:'200000000',side:'Buy'},
  ]
  await page.route('**/perpetual-price-chart', route => {
    const url = new URL(route.request().url()); chartRequests.push(url)
    if(chartState === 'unavailable') return route.fulfill({json:{available:false,reason:'not_generated'}})
    if(chartState === 'invalid') return route.fulfill({status:409,json:{error:{code:'perpetual_chart_invalid',message:'sealed source hash mismatch'}}})
    const id = decodeURIComponent(url.pathname.split('/').at(-2)!)
    return route.fulfill({json:{schema_version:'plot_bundle.v1',chart_type:'perpetual_price',run_id:run,source_hashes:['sealed-hash'],artifact_source_refs:['saved/manifest.json'],
      price_chart:{candidate_id:id,instrument:id === candidate ? 'TESTUSDT' : 'SECONDUSDT',price_scale:8,display_mode:'aggregated_bars_all_markers',source:{bundle_id:'sealed',content_hash:'sealed-hash'},
        original_bar_count:43200,displayed_bar_count:2,original_fill_count:chartState === 'zero' ? 0 : 529,displayed_fill_count:chartState === 'zero' ? 0 : 4,
        bars:[{start_time_ns:'1780272000000000000',end_time_ns:'1780272060000000000',open:1,high:3,low:0.5,close:2,source_row_count:21600},
          {start_time_ns:'1780272060000000000',end_time_ns:'1780272120000000000',open:2,high:4,low:1,close:3,source_row_count:21600}],markers:chartState === 'zero' ? [] : markers}}})
  })
  let equityValues = [1000, 415.27902788]
  await page.route('**/api/app/metrics/runs', route => route.fulfill({ json: [] }))
  await page.route('**/api/app/metrics/' + run + '/overview', route => route.fulfill({ json: { rows: [] } }))
  await page.route('**/api/app/backtests/' + run + '/*', route => route.fulfill({ json: {
    schema_version: 'perpetual_detail.v1', result_type: 'usdt_perpetual', run_id: run, backtest_id: candidate,
    result_materialization: summaryOnly ? 'summary_only' : 'full',
    source_audit: sourceState === 'missing' ? {available:false,scope:'run',reason:'not_generated'} : sourceState === 'invalid' ? {...sourceAudit,scope:'candidate'} : sourceAudit,
    label: 'TESTUSDT', summary: { actual_fills: 2, closed_trade_statistics_available: false, performance: { Sortino: -1.25, Calmar: -2, Std: 0.2, Annualized_std: 0.3 }, trade_summary: { completed_count: 264, winning_count: 30, open_count: 1 },
      terminal: { wallet: '9007199254740993', equity: '9007199254740993', quantity: '-8', fees: '100', funding_net: '-50' } },
    execution_spec: { account: { scales, identity: { base_currency: 'USDT', instrument: 'TESTUSDT' },
      initial_margin_bps: 1000, maintenance_margin_bps: 500 },
      cost: { fee: { notional_bps: 10, fixed_fee: '0' }, slippage: { bps: 5 } },
      open_eligibility: 'first_strictly_later_open', capacity_policy: 'known_completed_volume.v1',
      liquidation_policy: 'reject_unsupported.v1' },
  } }))
  await page.route('**/api/app/metrics/' + run + '/series?*', route => route.fulfill({ json: { series: [{ backtest_id: candidate, x: ['2026-06-01T00:00:00Z','2026-07-01T00:00:00Z'], y: equityValues }] } }))
  await page.route('**/selected-replay', route => route.fulfill({ json: { status: 'not_started' } }))
  const requests: URL[] = []
  let queryBudgetError = false
  await page.route('**/api/app/backtests/' + run + '/*/sections/*?*', route => {
    const url = new URL(route.request().url()); requests.push(url)
    const target = url.searchParams.get('fill_id')
    if (target) return route.fulfill({json:{schema_version:'perpetual_detail_page.v1',section:'perpetual_fills',scales,currency:'USDT',rows:markers.filter(row=>row.fill_id === target),pagination:{next_cursor:null,has_next:false,offset:0,row_count:1,global_row_count:529,page_size:50}}})
    const next = url.searchParams.has('cursor')
    const cycles = url.pathname.endsWith('/perpetual_trade_cycles')
    if (cycles && queryBudgetError) return route.fulfill({ status: 409, json: { error: { code: 'perpetual_query_budget', message: 'cycle sort exceeds bounded memory; narrow the query' } } })
    return route.fulfill({ json: { schema_version: 'perpetual_detail_page.v1', section: url.pathname.split('/').at(-1),
      scales, currency: 'USDT', rows: [{ Backtest_id: candidate, fill_id: next ? 'second-record' : 'first-record',
        event_kind: next ? 'second-record' : 'first-record', position_quantity_atoms: '-8',
        quantity_atoms: '-8', fee_atoms: '100', wallet_atoms: '9007199254740993',
        ...(cycles ? {cycle_id: next ? 'second-cycle' : 'first-cycle', completed:true, net_realized_atoms:'9007199254740993'} : {}) }],
      pagination: { next_cursor: next ? null : 'opaque-next', has_next: !next, offset: next ? 1 : 0, row_count: 2, global_row_count:cycles ? 265 : 2, page_size: 50 } } })
  })
  await page.goto('/metrics/backtests?runId=' + run + '&backtestId=' + encodeURIComponent(candidate))
  await expect(page.getByTestId('perpetual-result')).toBeVisible()
  await expect(page.locator('.snapshot-hero-shell')).toHaveCount(1)
  await expect(page.locator('[data-screenshot-section=perpetual_summary]')).toHaveCount(1)
  await expect(page.getByTestId('perpetual-equity-chart')).toHaveCount(1)
  await expect(page.locator('.snapshot-context-grid')).toHaveCount(1)
  await expect(page.getByTestId('perpetual-wallet')).toContainText('90071992.54740993')
  for (const testId of ['perpetual-wallet', 'perpetual-equity']) {
    const amount = page.getByTestId(testId).locator('.metric-value')
    await expect(amount).toHaveText('90071992.54740993')
    const bounds = await amount.evaluate(element => {
      const card = element.closest('.metric-card')!
      const valueRect = element.getBoundingClientRect()
      const cardRect = card.getBoundingClientRect()
      const range = document.createRange()
      range.selectNodeContents(element)
      return { left: valueRect.left - cardRect.left, right: cardRect.right - valueRect.right,
        overflow: card.scrollWidth - card.clientWidth, copyableText: range.toString() }
    })
    expect(bounds.left).toBeGreaterThanOrEqual(0)
    expect(bounds.right).toBeGreaterThanOrEqual(0)
    expect(bounds.overflow).toBeLessThanOrEqual(1)
    expect(bounds.copyableText).toBe('90071992.54740993')
  }
  await expect(page.getByTestId('perpetual-position')).toContainText('-0.008')
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-record')
  await page.getByTestId('perpetual-next').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('second-record')
  await page.getByTestId('perpetual-previous').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-record')
  await expect(page.getByTestId('perpetual-previous')).toBeDisabled()
  await page.getByTestId('perpetual-next').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('second-record')
  await page.getByTestId('perpetual-family').selectOption('perpetual_account_history')
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-record')
  expect(requests.at(-1)?.searchParams.has('cursor')).toBe(false)
  await expect(page.getByTestId('perpetual-previous')).toBeDisabled()
  await expect(page.getByTestId('perpetual-assumptions')).toBeVisible()
  const auditCard = page.getByTestId('perpetual-source-cost')
  await expect(auditCard).toContainText('僅部分來源脈絡，完整資料稽核未提供')
  await expect(auditCard).toContainText('run')
  await expect(auditCard).toContainText('indicator')
  await expect(auditCard).toContainText('43200')
  await expect(auditCard).toContainText('static_or_current_universe_may_have_survivorship_bias')
  await expect(page.getByTestId('perpetual-simulation-cost')).toContainText('10 bps')
  await expect(page.getByTestId('perpetual-simulation-cost')).toContainText('5 bps')
  await expect(page.getByTestId('perpetual-ledger-cost')).toContainText('90071992.54740993')
  await expect(page.getByTestId('perpetual-ledger-cost')).toContainText('模擬帳本實際結果（所選候選）')
  await expect(page.getByTestId('perpetual-ledger-cost')).toContainText('0.00000100')
  await expect(page.getByTestId('perpetual-ledger-cost')).toContainText('-0.00000050')
  await expect(auditCard).not.toContainText('100% 健康')
  await expect(auditCard).not.toContainText('成本拖累')
  const price = page.getByTestId('perpetual-price-chart').locator('.js-plotly-plot')
  await expect(price).toBeVisible()
  const initialPriceRequests = chartRequests.length
  await expect(page.getByTestId('perpetual-price-counts')).toContainText('43200')
  await expect(page.getByTestId('perpetual-price-counts')).toContainText('529')
  await expect.poll(()=>price.evaluate((el:any)=>el.data[0].type)).toBe('candlestick')
  const priceData = await price.evaluate((el:any)=>el.data)
  expect(priceData[0].open).toEqual([1,2]); expect(priceData[0].text[0]).toContain('21600')
  expect(priceData.slice(1).map((trace:any)=>trace.name)).toEqual(['開倉','平倉','同時開平','其他'])
  expect(priceData[1].text[0]).toContain('90071992.54740993')
  expect(priceData[1].text[0]).toContain('1780272000000000001')
  expect(priceData[3].customdata[0]).toBe(exactFillId)
  await page.getByTestId('perpetual-price-mode').selectOption('line')
  await expect.poll(()=>price.evaluate((el:any)=>el.data[0].y)).toEqual([2,3])
  await page.getByTestId('perpetual-price-markers-toggle').uncheck()
  await expect.poll(()=>price.evaluate((el:any)=>el.data.length)).toBe(1)
  await page.getByTestId('perpetual-price-markers-toggle').check()
  await expect.poll(()=>price.evaluate((el:any)=>el.data.length)).toBe(5)
  // Development StrictMode may abort an initial mount; controls must not refetch.
  expect(chartRequests).toHaveLength(initialPriceRequests)
  // Exercise the Plotly point event with its actual trace customdata identity.
  await price.evaluate((el:any)=>el.emit('plotly_click',{points:[{customdata:el.data[3].customdata[0]}]}))
  await expect.poll(()=>requests.at(-1)!.searchParams.get('fill_id')).toBe(exactFillId)
  await expect(page.getByTestId('perpetual-row')).toHaveCount(1)
  await expect(page.getByTestId('perpetual-row')).toContainText(exactFillId)
  await expect(page.getByTestId('perpetual-selection')).toContainText('9007199254740993')
  await page.getByTestId('perpetual-price-mode').selectOption('candlestick')
  await page.screenshot({path:testInfo.outputPath('B1c-price-and-exact-fill.png'),fullPage:true})
  await page.setViewportSize({width:390,height:844})
  expect(await auditCard.evaluate(el=>el.scrollWidth-el.clientWidth)).toBeLessThanOrEqual(1)
  for (const amount of await page.getByTestId('perpetual-ledger-cost').locator('.metric-value').all()) {
    expect(await amount.evaluate(el=>{const card=el.closest('.metric-card')!.getBoundingClientRect();const r=el.getBoundingClientRect();return r.right<=card.right+1&&r.left>=card.left})).toBe(true)
  }
  await page.screenshot({path:testInfo.outputPath('B2b-narrow-source-cost.png'),fullPage:true})
  expect(await page.getByTestId('perpetual-price-panel').evaluate(el=>el.scrollWidth-el.clientWidth)).toBeLessThanOrEqual(1)
  await page.screenshot({path:testInfo.outputPath('B1c-narrow-price.png'),fullPage:true})
  await page.setViewportSize({width:1280,height:720})
  await expect(page.locator('.snapshot-hero-shell')).toHaveCount(1)
  await expect(page.locator('.snapshot-context-grid')).toContainText('-1.250')
  await expect(page.getByTestId('perpetual-trade-counts')).toContainText('264')
  await expect(page.getByTestId('perpetual-trade-counts')).toContainText('30')
  await expect(page.getByTestId('perpetual-trade-counts')).toContainText('1')
  const equity = page.getByTestId('perpetual-equity-chart').locator('.js-plotly-plot')
  await expect(equity).toBeVisible()
  await expect.poll(() => equity.evaluate((element: any) => element.data?.[0]?.x)).toEqual(['2026-06-01T00:00:00Z','2026-07-01T00:00:00Z'])
  await page.getByTestId('perpetual-equity-scale').selectOption('log')
  await expect.poll(() => equity.evaluate((element: any) => element.layout.yaxis.type)).toBe('log')
  await expect.poll(() => equity.evaluate((element: any) => element.data[0].y)).toEqual(equityValues)
  await page.getByTestId('perpetual-equity-scale').selectOption('linear')
  await expect.poll(() => equity.evaluate((element: any) => element.layout.yaxis.type)).toBe('linear')
  await page.screenshot({ path: testInfo.outputPath('A1-linear-equity-and-pagination.png'), fullPage: true })
  await expect(page.getByTestId('perpetual-wallet').locator('.metric-value')).toContainText('90071992.54740993')
  await page.getByTestId('perpetual-family').selectOption('perpetual_trade_cycles')
  await page.getByTestId('cycle-side').selectOption('long')
  await page.getByTestId('cycle-completed').selectOption('true')
  await page.getByTestId('cycle-entry-from').fill('2026-06-01')
  await page.getByTestId('cycle-entry-to').fill('2026-06-30')
  await page.getByTestId('cycle-min-net').fill('90071992.54740993')
  await page.getByTestId('cycle-sort').selectOption('net_realized_desc')
  const expectedCycleQuery = {side:'long', completed:'true', entry_from_ns:'1780272000000000000',
    entry_to_ns:'1782863999999999999', min_net_realized_atoms:'9007199254740993', sort_by:'net_realized_desc'}
  await expect.poll(() => Object.fromEntries(requests.at(-1)!.searchParams)).toMatchObject(expectedCycleQuery)
  await expect(page.getByTestId('perpetual-row').first()).toContainText('90071992.54740993')
  await expect(page.getByTestId('perpetual-row').first()).toContainText('已平倉')
  await expect(page.getByTestId('perpetual-page-counts')).toContainText('/ 2')
  await expect(page.getByTestId('perpetual-page-counts')).toContainText('265')
  await page.getByTestId('perpetual-next').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('second-cycle')
  expect(Object.fromEntries(requests.at(-1)!.searchParams)).toMatchObject({...expectedCycleQuery,cursor:'opaque-next'})
  await page.getByTestId('perpetual-previous').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-cycle')
  expect(Object.fromEntries(requests.at(-1)!.searchParams)).toMatchObject(expectedCycleQuery)
  await page.getByTestId('perpetual-next').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('second-cycle')
  await page.getByTestId('cycle-side').selectOption('short')
  await expect.poll(() => requests.at(-1)!.searchParams.get('side')).toBe('short')
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-cycle')
  expect(requests.at(-1)!.searchParams.has('cursor')).toBe(false)
  await expect(page.getByTestId('perpetual-previous')).toBeDisabled()
  await page.screenshot({ path: testInfo.outputPath('A2b-cycle-query-controls.png'), fullPage:true })
  const validRequestCount = requests.length
  await page.getByTestId('cycle-min-net').fill('1e3')
  await expect(page.getByTestId('cycle-query-invalid')).toBeVisible()
  await page.waitForTimeout(150)
  expect(requests).toHaveLength(validRequestCount)
  await page.getByTestId('cycle-min-net').fill('0.000000001')
  await expect(page.getByTestId('cycle-query-invalid')).toBeVisible()
  expect(requests).toHaveLength(validRequestCount)
  await page.getByTestId('cycle-min-net').fill('0')
  await expect(page.getByTestId('cycle-query-invalid')).toHaveCount(0)
  await page.getByTestId('cycle-entry-from').fill('2026-07-01')
  await expect(page.getByTestId('cycle-query-invalid')).toBeVisible()
  const invalidDateCount = requests.length
  await page.getByTestId('cycle-entry-to').fill('2026-02-30')
  await expect(page.getByTestId('cycle-query-invalid')).toBeVisible()
  expect(requests).toHaveLength(invalidDateCount)
  await page.getByTestId('cycle-clear').click()
  await expect.poll(() => requests.at(-1)!.searchParams.has('side')).toBe(false)
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-cycle')
  await page.getByTestId('cycle-completed').selectOption('false')
  await page.getByTestId('cycle-min-net').fill('-0.00000001')
  await expect.poll(() => Object.fromEntries(requests.at(-1)!.searchParams)).toMatchObject({completed:'false',min_net_realized_atoms:'-1'})
  await page.getByTestId('cycle-clear').click()
  queryBudgetError = true
  await page.getByTestId('cycle-sort').selectOption('entry_desc')
  await expect(page.getByTestId('perpetual-query-error')).toContainText('縮小')
  queryBudgetError = false
  await page.getByTestId('cycle-clear').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText('first-cycle')
  await page.getByTestId('perpetual-row').first().click()
  await page.getByRole('button', {name:'查看此週期所有成交'}).click()
  await expect.poll(() => requests.at(-1)!.searchParams.get('cycle_id')).toBe('first-cycle')
  const fillRequest = requests.at(-1)!
  expect(fillRequest.pathname).toContain('/perpetual_fills')
  for (const key of Object.keys(expectedCycleQuery)) expect(fillRequest.searchParams.has(key)).toBe(false)
  equityValues = [1000, 0]
  await page.reload()
  await expect(page.getByTestId('perpetual-log-unavailable')).toBeVisible()
  await expect(page.getByTestId('perpetual-equity-scale').locator('option[value="log"]')).toBeDisabled()
  await expect.poll(() => page.getByTestId('perpetual-equity-chart').locator('.js-plotly-plot').evaluate((element: any) => element.layout.yaxis.type)).toBe('linear')
  await page.goto('/metrics/backtests?runId=' + run + '&backtestId=second-candidate')
  await expect.poll(()=>page.getByTestId('perpetual-price-chart').locator('.js-plotly-plot').evaluate((el:any)=>el.data[0].name)).toBe('SECONDUSDT')
  expect(chartRequests.at(-1)!.pathname).toContain('second-candidate')
  chartState = 'unavailable'
  await page.reload()
  await expect(page.getByTestId('perpetual-price-unavailable')).toContainText('not_generated')
  await expect(page.getByTestId('perpetual-price-chart')).toHaveCount(0)
  chartState = 'invalid'
  await page.reload()
  await expect(page.getByTestId('perpetual-price-error')).toContainText('sealed source hash mismatch')
  await expect(page.getByTestId('perpetual-price-chart')).toHaveCount(0)
  chartState = 'zero'
  await page.reload()
  await expect(page.getByTestId('perpetual-price-no-fills')).toBeVisible()
  await expect.poll(()=>page.getByTestId('perpetual-price-chart').locator('.js-plotly-plot').evaluate((el:any)=>el.data.length)).toBe(1)
  const requestsBeforeSummary = chartRequests.length
  sourceState = 'missing'
  await page.reload()
  await expect(page.getByTestId('perpetual-source-unavailable')).toContainText('not_generated')
  await expect(page.getByTestId('perpetual-source-partial')).toHaveCount(0)
  sourceState = 'invalid'
  await page.reload()
  await expect(page.getByTestId('perpetual-source-error')).toBeVisible()
  sourceState = 'partial'
  const beforeSummaryChartRequests = chartRequests.length
  summaryOnly = true
  await page.reload()
  await expect(page.getByTestId('selected-replay-control')).toBeVisible()
  expect(chartRequests).toHaveLength(beforeSummaryChartRequests)
  await expect(page.getByTestId('perpetual-price-panel')).toHaveCount(0)
  await expect(page.getByTestId('selected-replay-control').getByRole('button').first()).toBeEnabled()
  await expect(page.getByTestId('perpetual-equity-chart')).toHaveCount(0)
  if (process.env.LO2CIN4BT_REAL_CASE00_SMOKE === '1') {
    await page.unrouteAll({ behavior: 'ignoreErrors' })
    await page.goto('/metrics/backtests?runId=20261014_139aec21ff0e')
    await expect(page.getByTestId('perpetual-wallet')).toContainText('415.56602788')
    await expect(page.getByTestId('perpetual-trade-counts')).toContainText('264')
    const realChart = page.getByTestId('perpetual-equity-chart').locator('.js-plotly-plot')
    await expect.poll(() => realChart.evaluate((element: any) => element.data?.[0]?.x?.length)).toBe(2000)
    const endpoints = await realChart.evaluate((element: any) => {
      const trace = element.data[0]
      return { start: trace.x[0], end: trace.x.at(-1), opening: trace.y[0], ending: trace.y.at(-1) }
    })
    expect(new Date(endpoints.start).toISOString()).toBe('2026-06-01T00:00:00.000Z')
    expect(new Date(endpoints.end).toISOString()).toBe('2026-07-01T00:00:00.000Z')
    expect(endpoints.opening).toBe(1000)
    expect(endpoints.ending).toBe(415.27902788)
    await expect(page.getByTestId('perpetual-row')).toHaveCount(50)
    await expect(page.getByTestId('perpetual-fill-markers')).toContainText('本頁成交')
    await page.screenshot({ path: testInfo.outputPath('case00-full-equity-and-fills.png'), fullPage: true })
  }

})

test('actual native BTC HTTP records render through the served perpetual view', async ({ page }, testInfo) => {
  const fixture = process.env.LO2CIN4BT_PERPETUAL_HTTP_WIRE
  test.skip(!fixture, 'Requires independently verified actual native HTTP evidence')
  const wire = JSON.parse(readFileSync(fixture!, 'utf8'))
  expect(wire.source).toBe('original_http_routes_over_actual_native_result')
  await page.route('**/api/app/metrics/runs', route => route.fulfill({ json: [] }))
  await page.route('**/api/app/metrics/' + wire.run_id + '/overview', route => route.fulfill({ json: { rows: [] } }))
  await page.route('**/api/app/backtests/' + wire.run_id + '/' + wire.candidate_id,
    route => route.fulfill({ json: wire.detail }))
  await page.route('**/api/app/backtests/' + wire.run_id + '/' + encodeURIComponent(wire.candidate_id) + '/sections/*?*', route => {
    const url = new URL(route.request().url())
    const family = url.pathname.split('/').at(-1)!
    return route.fulfill({ json: wire.sections[family][url.searchParams.has('cursor') ? 'second' : 'first'] })
  })
  await page.goto('/metrics/backtests?runId=' + wire.run_id + '&backtestId=' + encodeURIComponent(wire.candidate_id))
  await expect(page.getByTestId('perpetual-result')).toBeVisible()
  const firstFill = wire.sections.perpetual_fills.first.rows[0]
  await expect(page.getByTestId('perpetual-row').first()).toContainText(firstFill.fill_id)
  await page.getByTestId('perpetual-row').first().click()
  await expect(page.getByTestId('perpetual-selection')).toContainText(firstFill.price_atoms)
  await page.getByTestId('perpetual-next').click()
  await expect(page.getByTestId('perpetual-row').first()).toContainText(wire.sections.perpetual_fills.second.rows[0].fill_id)
  await page.getByTestId('perpetual-family').selectOption('perpetual_account_history')
  await expect(page.getByTestId('perpetual-row')).toHaveCount(17)
  await page.getByTestId('perpetual-row').first().click()
  await expect(page.getByTestId('perpetual-selection')).toContainText(wire.sections.perpetual_account_history.first.rows[0].event_kind)
  await page.screenshot({ path: testInfo.outputPath('actual-btc-perpetual.png'), fullPage: true })
})

test('F1 selected cycle fill branches and exact navigation',async({page})=>{
 const ids=['single','multiple','open','truncated','identity'], entry='1780272000000000000',exit='1780273020000000000', requests:URL[]=[]
 const cycles=ids.map(cycle_id=>({cycle_id,entry_time_ns:entry,exit_time_ns:cycle_id==='open'?null:exit,completed:cycle_id!=='open',side:'long'}))
 const fill=(id:string,side:string,n=1)=>({fill_id:id+'-'+side+'-'+n,event_time_ns:side==='open'?entry:exit,price_atoms:side==='open'?'7302640000000':'7286350000000',quantity_atoms:'1234',fee_atoms:'987654321',open_cycle_id:side==='open'?id:'other',close_cycle_id:side==='close'?id:null})
 await page.route('**/api/app/**',async route=>{
  const url=new URL(route.request().url()),p=url.pathname
  if(p.includes('/sections/')){
   const section=p.split('/').at(-1)!,id=url.searchParams.get('cycle_id'),exact=url.searchParams.get('fill_id');if(section==='perpetual_fills')requests.push(url)
   const rows=section==='perpetual_trade_cycles'?cycles:id?[fill(id,'open'),...(id==='multiple'?[fill(id,'open',2)]:[]),...(id==='open'?[]:[fill(id,'close')])]:exact?[fill('single','open')]:[]
   return route.fulfill({json:{run_id:run,candidate_id:id==='identity'?'foreign':candidate,section,scales,currency:'USDT',rows,pagination:{offset:0,has_next:id==='truncated',row_count:rows.length+(id==='truncated'?1:0),next_cursor:id==='truncated'?'next':null,page_size:id?100:50}}})
  }
  if(p.endsWith('/perpetual-price-chart')||p.endsWith('/perpetual-equity-report')||p.endsWith('/perpetual-trade-report'))return route.fulfill({json:{available:false,reason:'focused_fixture'}})
  if(p.endsWith('/series'))return route.fulfill({json:{series:[]}})
  if(p.endsWith('/overview'))return route.fulfill({json:{rows:[]}})
  if(p.includes('/backtests/'))return route.fulfill({json:{result_type:'usdt_perpetual',label:'Non-SMA fixture',summary:{actual_fills:0,performance:{},terminal:{}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'TEST'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
  return route.fulfill({json:[]})
 })
 await page.goto('/metrics/backtests?'+new URLSearchParams({runId:run,backtestId:candidate}))
 await page.getByTestId('perpetual-family').selectOption('perpetual_trade_cycles');await expect(page.getByTestId('perpetual-row')).toHaveCount(5)
 expect(requests.filter(u=>u.searchParams.has('cycle_id'))).toHaveLength(0)
 for(const id of ids){
  await page.getByTestId('perpetual-row').filter({hasText:id}).first().click()
  const panel=page.getByTestId('selected-cycle-fills'),opening=page.getByTestId('cycle-open-fills')
  if(id==='identity'){await expect(page.getByTestId('cycle-fills-incomplete')).toBeVisible();await expect(opening).toHaveCount(0);continue}
  await expect(opening).toContainText('73026.40000000')
  if(id==='open'){await expect(page.getByTestId('cycle-holding-duration')).toContainText('未平倉');await expect(panel).not.toContainText('72863.50000000')}
  else{await expect(page.getByTestId('cycle-holding-duration')).toContainText('17 分鐘');await expect(page.getByTestId('cycle-holding-duration')).toHaveAttribute('title','1020000000000 ns');await expect(page.getByTestId('cycle-close-fills')).toContainText('72863.50000000')}
  if(id==='single'){await expect(opening).toContainText('單筆成交價');await expect(panel).toContainText('1.234');await expect(panel).toContainText('9.87654321')}
  if(id==='multiple'){await expect(opening).toContainText('逐筆成交');await expect(opening.locator('tbody tr')).toHaveCount(2)}
  if(id==='truncated'){await expect(page.getByTestId('cycle-fills-incomplete')).toContainText('未完整列出');await expect(opening).not.toContainText('單筆成交價')}
  expect(requests.at(-1)!.searchParams.get('page_size')).toBe('100')
 }
 await page.getByTestId('perpetual-row').filter({hasText:'single'}).click();await page.getByRole('button',{name:'single-open-1',exact:true}).click()
 await expect.poll(()=>requests.at(-1)!.searchParams.get('fill_id')).toBe('single-open-1')
})

test('E1c nontradable reference plots native values and explicit sampled gaps',async({page},testInfo)=>{
 let mode='available',requests=0
 const ns=(i:number)=>String(1780272000000000000n+BigInt(i)*60000000000n)
 const points=[{row_index:0,market_index:null,strategy_index:null,missing_rows_before:0},
  {row_index:1,market_index:100,strategy_index:100,missing_rows_before:0},
  {row_index:2,market_index:98.6,strategy_index:102,missing_rows_before:0},
  {row_index:4,market_index:97.123456789,strategy_index:104.987654321,missing_rows_before:1},
  {row_index:5,market_index:null,strategy_index:null,missing_rows_before:0},
  {row_index:6,market_index:101,strategy_index:99,missing_rows_before:0}].map(p=>({...p,observation_time_ns:ns(p.row_index),session_label:'2026-06-01',reference_row_index:p.market_index===null?null:p.row_index-1,missing_reason:p.market_index===null?'fixture_missing':null}))
 const report={schema_version:'market_price_reference.v1',run_id:run,candidate_id:candidate,valuation_source_hash:'a'.repeat(64),reference_source_hash:'b'.repeat(64),feature_id:'independent_non_sma',provider:'provider',symbol:'GENERIC',max_age_ns:'60000000000',available:true,reason:null,tradable:false,base:100,valuation_row_count:7,reference_row_count:6,common_count:4,missing_count:3,missing_reasons:{fixture_missing:3},first_common_time_ns:ns(1),last_common_time_ns:ns(6),display_points:points,definitions:{kind:'Non-tradable dimensionless reporting only'}}
 await page.route('**/api/app/**',async route=>{
  const p=new URL(route.request().url()).pathname
  if(p.endsWith('/market-price-reference')){requests++;if(mode==='unavailable')return route.fulfill({json:{schema_version:report.schema_version,run_id:run,candidate_id:candidate,available:false,reason:'benchmark_reference_missing',tradable:false,base:100,display_points:[],definitions:{}}});return route.fulfill({json:{...report,candidate_id:mode==='identity'?'foreign':candidate}})}
  if(p.includes('/sections/'))return route.fulfill({json:{available:false,reason:'focused_fixture',rows:[]}})
  if(p.endsWith('/perpetual-price-chart')||p.endsWith('/perpetual-trade-report')||p.endsWith('/perpetual-equity-report'))return route.fulfill({json:{available:false,reason:'focused_fixture'}})
  if(p.endsWith('/selected-replay'))return route.fulfill({json:{status:'not_started'}})
  if(p.endsWith('/series'))return route.fulfill({json:{series:[]}})
  if(p.endsWith('/overview'))return route.fulfill({json:{rows:[]}})
  if(p.includes('/backtests/'))return route.fulfill({json:{result_type:'usdt_perpetual',result_materialization:mode==='summary'?'summary_only':'full',label:'Non-SMA CONFIG fixture',summary:{actual_fills:0,performance:{},terminal:{}},execution_spec:{account:{scales,identity:{base_currency:'USDT',instrument:'GENERIC'},initial_margin_bps:1000,maintenance_margin_bps:500},cost:{fee:{notional_bps:10,fixed_fee:'0'},slippage:{bps:5}}}}})
  return route.fulfill({json:[]})
 })
 await page.goto('/metrics/backtests?'+new URLSearchParams({runId:run,backtestId:candidate}))
 const card=page.getByTestId('market-price-reference'),plot=page.getByTestId('market-reference-chart').locator('.js-plotly-plot')
 await expect(plot).toBeVisible();await expect(card).toContainText('非可交易');await expect(card).toContainText('沒有模擬手續費、資金費、滑點、保證金或清算')
 const plotted=await plot.evaluate((el:any)=>el.data.map((t:any)=>({y:t.y,connectgaps:t.connectgaps,name:t.name})))
 expect(plotted[0].y).toEqual([null,100,102,null,104.987654321,null,99]);expect(plotted[1].y).toEqual([null,100,98.6,null,97.123456789,null,101])
 expect(plotted.every((p:any)=>p.connectgaps===false)).toBe(true);expect(plotted[1].name).toContain('非可交易')
 expect(await card.evaluate(el=>el.closest('section')!.hasAttribute('data-screenshot-section'))).toBe(false)
 const section=page.locator('section').filter({has:card})
 await section.screenshot({path:testInfo.outputPath('E1c-mock-desktop.png')});await page.setViewportSize({width:390,height:844})
 await expect.poll(()=>plot.evaluate((el:any)=>el._fullLayout.width<=el.parentElement.clientWidth+1)).toBe(true)
 await section.screenshot({path:testInfo.outputPath('E1c-mock-390.png')})
 mode='unavailable';await page.reload();await expect(page.getByTestId('market-reference-unavailable')).toContainText('benchmark_reference_missing');await expect(plot).toHaveCount(0);await expect(page.getByTestId('perpetual-result')).toBeVisible()
 mode='identity';await page.reload();await expect(page.getByTestId('market-reference-error')).toBeVisible();await expect(plot).toHaveCount(0)
 const before=requests;mode='summary';await page.reload();await expect(page.getByTestId('market-reference-summary')).toContainText('僅保存摘要');await expect(plot).toHaveCount(0);expect(requests).toBe(before)
})

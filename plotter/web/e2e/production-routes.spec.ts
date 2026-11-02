import { expect, test, type Page } from '@playwright/test'

const ROUTES = [
  '/',
  '/run-center',
  '/metrics',
  '/wfa',
  '/metrics/backtests',
  '/metrics/parameter-matrix',
  '/compositions',
] as const

async function expectAppShell(page: Page) {
  await expect(page.locator('.app-shell')).toBeVisible()
  await expect(page.locator('.app-sidebar')).toBeVisible()
  await expect(page.locator('.app-main')).toBeVisible()
  await expect(page.locator('.brand-title')).toHaveText('lo2cin4bt')
  await expect(page.locator('.page-loading')).toHaveCount(0, { timeout: 15_000 })
}

for (const route of ROUTES) {
  test('production route ' + route + ' renders without a blank screen or runtime error', async ({ page }) => {
    const pageErrors: string[] = []
    page.on('pageerror', (error) => pageErrors.push(error.message))
    await page.goto(route)
    await expectAppShell(page)
    await expect(page.locator('.page-error')).toHaveCount(0)
    expect(pageErrors).toEqual([])
  })
}

test('sidebar navigation and language interaction update the visible application', async ({ page }) => {
  await page.goto('/')
  await expectAppShell(page)

  const runCenterLink = page.getByRole('navigation').getByRole('link', { name: '執行中心', exact: true })
  await expect(runCenterLink).toHaveCount(1)
  await runCenterLink.click()
  await expect(page).toHaveURL(/\/run-center$/)
  await expectAppShell(page)

  const englishButton = page.getByRole('button', { name: 'EN', exact: true })
  await expect(englishButton).toHaveCount(1)
  await englishButton.click()
  await expect(page.getByRole('link', { name: 'Run Center', exact: true })).toBeVisible()
})

test('successful backtests use numeric client-side pagination', async ({ page }) => {
  const successfulRuns = Array.from({ length: 21 }, (_, index) => ({
    run_id: `pagination-run-${index + 1}`,
    module: 'autorunner',
    status: 'completed',
    display_label: `Pagination Run ${index + 1}`,
    created_at: `2026-08-22T00:${String(index).padStart(2, '0')}:00+08:00`,
    label_badges: [],
  }))
  await page.route('**/api/app/command-center', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        active_batches: [],
        successful_runs: successfulRuns,
        resource_snapshot: {
          active_batch_count: 0,
          successful_runs: successfulRuns.length,
          failed_runs: 0,
          latest_result_time: successfulRuns[20].created_at,
          scheduler_capacity: 1,
          cpu_count: 1,
          completed_by_module: { autorunner: successfulRuns.length },
          failed_by_module: {},
        },
      }),
    })
  })

  await page.goto('/')
  await expectAppShell(page)
  const successfulSection = page.locator('.section-card').filter({ hasText: '全部成功回測' })
  const rows = successfulSection.locator('tbody tr')
  await expect(rows).toHaveCount(10)
  await expect(successfulSection.getByText('Pagination Run 1', { exact: true })).toBeVisible()
  await expect(successfulSection.getByText('Pagination Run 11', { exact: true })).toHaveCount(0)

  const pageOne = successfulSection.getByRole('button', { name: '第 1 頁' })
  const pageTwo = successfulSection.getByRole('button', { name: '第 2 頁' })
  await expect(pageOne).toHaveAttribute('aria-current', 'page')
  await expect(pageTwo).not.toHaveAttribute('aria-current', 'page')
  await pageTwo.click()
  await expect(pageTwo).toHaveAttribute('aria-current', 'page')
  await expect(rows).toHaveCount(10)
  await expect(successfulSection.getByText('Pagination Run 11', { exact: true })).toBeVisible()
  await expect(successfulSection.getByText('Pagination Run 1', { exact: true })).toHaveCount(0)

  const pageSize = successfulSection.locator('select')
  await pageSize.selectOption('20')
  await expect(rows).toHaveCount(20)
  await expect(successfulSection.getByText('Pagination Run 1', { exact: true })).toBeVisible()
  await expect(successfulSection.getByRole('button', { name: '第 1 頁' })).toHaveAttribute('aria-current', 'page')
})

test('metrics renders a real Plotly chart from the public production contract', async ({ page }) => {
  const runId = 'e2e-contract-run'
  let metricsRunRequestCount = 0
  await page.route('**/api/app/metrics/runs', async (route) => {
    metricsRunRequestCount += 1
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify([{ run_id: runId, display_label: 'E2E Contract Run', status: 'completed' }]),
    })
  })
  await page.route('**/api/app/metrics/' + runId + '/overview', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: '1.28',
        contract_id: 'lo2cin4bt-app-metrics-overview-payload-v1',
        projection_source: 'validated_json_contracts',
        run_id: runId,
        result_type: 'portfolio',
        portfolio: { runs: [] },
        strategy_summary: {
          display_label: 'E2E Contract Run',
          symbol: 'QQQ',
          execution_stream_id: 'execution_1m',
          execution_bar_spec: {
            aggregation: 'time',
            step: 1,
            unit: 'minute',
            price_type: 'last',
            alignment: 'session_open',
          },
          decision_stream_id: 'decision_5m',
          decision_bar_spec: {
            aggregation: 'time',
            step: 5,
            unit: 'minute',
            price_type: 'last',
            alignment: 'session_open',
          },
          frequency_label: '1 minute',
          decision_frequency_label: '5 minutes',
          time_context: {
            execution: {
              stream_id: 'execution_1m',
              role: 'execution',
              source: { kind: 'external', provider_id: 'fixture' },
              bar_spec: {
                aggregation: 'time',
                step: 1,
                unit: 'minute',
                price_type: 'last',
                alignment: 'session_open',
              },
              timestamp_semantics: {
                timestamp_convention: 'bar_close',
                interval_boundary: 'left_open_right_closed',
                bar_open_time_column: 'bar_open_timestamp',
                bar_close_time_column: 'bar_close_timestamp',
                available_time_column: 'available_timestamp',
                session_label_column: 'session_label',
                availability_policy: 'bar_close',
              },
            },
            decision: {
              stream_id: 'decision_5m',
              role: 'decision',
              source: {
                kind: 'derived',
                parent_stream_id: 'execution_1m',
                aggregation_engine: 'shared_rust',
              },
              bar_spec: {
                aggregation: 'time',
                step: 5,
                unit: 'minute',
                price_type: 'last',
                alignment: 'session_open',
              },
              timestamp_semantics: {
                timestamp_convention: 'bar_close',
                interval_boundary: 'left_open_right_closed',
                bar_open_time_column: 'bar_open_timestamp',
                bar_close_time_column: 'bar_close_timestamp',
                available_time_column: 'available_timestamp',
                session_label_column: 'session_label',
                availability_policy: 'bar_close',
              },
            },
            session: {
              calendar_id: 'XNYS',
              timezone: 'America/New_York',
              session_scope: 'regular',
              session_label_policy: 'exchange_local_date',
            },
            timestamp: { time_standard: 'UTC' },
          },
          annualization: {
            schema_version: 'metrics_annualization.v1',
            basis: 'session_close_projection',
            projection_policy: 'last_accepted_equity_per_session',
            periods_per_year: 252,
            risk_free_rate_annual: 0.04,
          },
          logic_steps: [{
            kind: 'Selection',
            label: 'selection',
            detail: (
              'rank by: adjusted momentum score; rank order: desc; '
              + 'long top n: 2; short bottom n: 2; tie breaker: symbol'
            ),
          }],
        },
        default_category: 'top_20_sharpe',
        available_categories: [{ id: 'top_20_sharpe', label: 'Top 20 Sharpe' }],
        rows: [{
          backtest_id: 'candidate-1',
          label: 'Candidate 1',
          sharpe: 1.2,
          total_return: 0.15,
          cagr: 0.1,
          max_drawdown: -0.08,
          trade_count: 4,
          exposure_time: 0.7,
          profit_factor: 1.5,
          date_range_start: '2024-07-03T13:31:00Z',
          date_range_end: '2024-07-03T13:35:00Z',
        }],
        series: [{
          backtest_id: 'candidate-1',
          label: 'Candidate 1',
          x: ['2024-07-03T13:31:00Z', '2024-07-03T13:35:00Z'],
          y: [1, 1.05],
        }],
        annualization: {
          schema_version: 'metrics_annualization.v1',
          basis: 'session_close_projection',
          projection_policy: 'last_accepted_equity_per_session',
          periods_per_year: 252,
          risk_free_rate_annual: 0.04,
        },
        benchmark_series: null,
        categories: { top_20_sharpe: ['candidate-1'] },
        generated_at: '2026-07-12T00:00:00Z',
        source_hashes: ['a'.repeat(64)],
        artifact_source_refs: [],
      }),
    })
  })
  await page.route('**/api/app/metrics/' + runId + '/series?*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: 'metrics_series_payload.v1',
        contract_id: 'lo2cin4bt.metrics_series_payload.v1',
        run_id: runId,
        series: [{
          backtest_id: 'candidate-1',
          label: 'Candidate 1',
          x: ['2024-07-03T13:31:00Z', '2024-07-03T13:35:00Z'],
          y: [1, 1.05],
        }],
        benchmark_series: null,
      }),
    })
  })
  await page.route('**/api/app/metrics/' + runId + '/portfolio-runs/*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: 'metrics_portfolio_run.v1',
        contract_id: 'lo2cin4bt.metrics_portfolio_run.v1',
        run_id: runId,
        portfolio_run: {
          summary: { backtest_id: 'candidate-1', label: 'Candidate 1', sharpe: 1.2 },
          allocation_change_rows: [],
          turnover_summary: {},
          data_quality: { status: 'valid' },
          benchmark_label: 'Benchmark',
        },
      }),
    })
  })
  await page.setViewportSize({ width: 1400, height: 900 })
  await page.goto('/metrics')
  await expectAppShell(page)
  await expect(page.locator('.js-plotly-plot')).toHaveCount(1, { timeout: 20_000 })
  await expect(page.locator('.js-plotly-plot')).toBeVisible()
  expect(await page.locator('.js-plotly-plot svg.main-svg').count()).toBeGreaterThan(0)
  await expect(page.getByTestId('time-context-panel')).toContainText('execution_1m')
  await expect(page.getByTestId('time-context-panel')).toContainText('decision_5m')
  await expect(page.getByTestId('time-context-panel')).toContainText('session_close_projection')
  await expect(page.getByText('直接顯示正式 typed contract；不由前端推斷周期或年化方式。')).toHaveCount(0)
  const selectorBounds = await page.locator('.metrics-selector-stack').boundingBox()
  const rulesBounds = await page.locator('.metrics-header-controls > .metrics-strategy-summary').boundingBox()
  expect(selectorBounds).not.toBeNull()
  expect(rulesBounds).not.toBeNull()
  expect(selectorBounds!.y + selectorBounds!.height).toBeLessThanOrEqual(rulesBounds!.y)
  const chartX = await page.locator('.js-plotly-plot').first().evaluate(
    (element: any) => element.data[0].x,
  )
  expect(chartX).toEqual(['2024-07-03T13:31:00Z', '2024-07-03T13:35:00Z'])
  await expect(page.locator('.portfolio-flow-value')).toHaveText(
    '排名依據：調整後動能分數；排名順序：由高至低；'
    + '做多：選取最強 2 項；做空：選取最弱 2 項；同分處理：按資產代號排序',
  )

  const browserSession = await page.context().newCDPSession(page)
  await browserSession.send('Performance.enable')
  const heapWithChart = (await browserSession.send('Performance.getMetrics')).metrics
    .find((metric) => metric.name === 'JSHeapUsedSize')?.value ?? 0

  await page.locator('a[href="/"]').first().click()
  await expect(page).toHaveURL(/\/$/)
  await expect(page.locator('.js-plotly-plot')).toHaveCount(0)
  await browserSession.send('HeapProfiler.collectGarbage')
  const heapAfterLeavingPage = (await browserSession.send('Performance.getMetrics')).metrics
    .find((metric) => metric.name === 'JSHeapUsedSize')?.value ?? 0

  expect(heapAfterLeavingPage).toBeLessThanOrEqual(heapWithChart + 2_000_000)
  await page.waitForTimeout(5_500)
  expect(metricsRunRequestCount).toBe(1)
  await browserSession.detach()
})

test('backtest allocation timeline keeps distinct intraday timestamps', async ({ page }) => {
  const runId = 'e2e-intraday-detail'
  const backtestId = 'candidate-a'
  const timeContext = {
    execution: {
      stream_id: 'execution_1m',
      role: 'execution',
      source: { kind: 'external', provider_id: 'fixture' },
      bar_spec: {
        aggregation: 'time',
        step: 1,
        unit: 'minute',
        price_type: 'last',
        alignment: 'session_open',
      },
      timestamp_semantics: {
        timestamp_convention: 'bar_close',
        interval_boundary: 'left_open_right_closed',
        availability_policy: 'bar_close',
      },
    },
    decision: {
      stream_id: 'decision_5m',
      role: 'decision',
      source: {
        kind: 'derived',
        parent_stream_id: 'execution_1m',
        aggregation_engine: 'shared_rust',
      },
      bar_spec: {
        aggregation: 'time',
        step: 5,
        unit: 'minute',
        price_type: 'last',
        alignment: 'session_open',
      },
      timestamp_semantics: {
        timestamp_convention: 'bar_close',
        interval_boundary: 'left_open_right_closed',
        availability_policy: 'bar_close',
      },
    },
    session: {
      calendar_id: 'XNYS',
      timezone: 'America/New_York',
      session_scope: 'regular',
      session_label_policy: 'exchange_local_date',
    },
    timestamp: { time_standard: 'UTC' },
  }
  const annualization = {
    schema_version: 'metrics_annualization.v1',
    basis: 'session_close_projection',
    projection_policy: 'last_accepted_equity_per_session',
    periods_per_year: 252,
    risk_free_rate_annual: 0.04,
  }
  const strategySummary = {
    asset_label: 'QQQ',
    mode_label: 'Selection Timing Portfolio',
    workflow_label: 'Single Backtest',
    execution_label: 'next event open',
    cost_label: 'transaction_cost=0.001',
    entry_rule: 'signal',
    exit_rule: 'signal',
    parameter_domain_label: '-',
    time_context: timeContext,
    annualization,
  }
  await page.route('**/api/app/metrics/runs', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify([
        { run_id: runId, display_label: 'Intraday Detail', status: 'completed' },
      ]),
    })
  })
  await page.route(`**/api/app/metrics/${runId}/overview`, async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: '1.28',
        contract_id: 'lo2cin4bt-app-metrics-overview-payload-v1',
        run_id: runId,
        result_type: 'portfolio',
        strategy_summary: strategySummary,
        annualization,
        rows: [{ backtest_id: backtestId, label: 'Candidate A' }],
        series: [],
        categories: {},
        available_categories: [],
      }),
    })
  })
  await page.route(`**/api/app/backtests/${runId}/${backtestId}`, async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        api_projection_schema_version: 'backtest_detail_api.v2',
        contract_id: 'lo2cin4bt-app-portfolio-detail-payload-v1',
        result_type: 'portfolio',
        run_id: runId,
        backtest_id: backtestId,
        label: 'Candidate A',
        strategy_summary: strategySummary,
        time_context: timeContext,
        annualization,
        metrics_matrix: {},
        data_quality: { status: 'valid' },
        turnover_summary: {},
        equity_series: [
          { time: '2024-07-03T13:31:00Z', value: 1 },
          { time: '2024-07-03T13:35:00Z', value: 1.01 },
        ],
        holding_rows: [
          { time: '2024-07-03T13:31:00Z', asset: 'QQQ', target_weight: 1 },
          { time: '2024-07-03T13:35:00Z', asset: 'QQQ', target_weight: 0.5 },
        ],
        portfolio_visual_availability: { allocation_timeline: true },
        rebalance_rows: [],
        allocation_change_rows: [],
        asset_contribution_rows: [],
        drawdown_series: [],
        turnover_distribution: [],
        monthly_return_rows: [],
        yearly_return_rows: [],
      }),
    })
  })

  await page.goto(
    `/metrics/backtests?runId=${runId}&backtestId=${backtestId}`,
  )
  await expectAppShell(page)
  await expect(page.getByTestId('time-context-panel')).toContainText('decision_5m')
  const allocationPlot = page
    .getByTestId('allocation-timeline-chart')
    .locator('.js-plotly-plot')
  await expect(allocationPlot).toBeVisible({ timeout: 20_000 })
  const chartX = await allocationPlot.evaluate(
    (element: any) => element.data[0].x,
  )
  expect(chartX).toEqual([
    '2024-07-03T13:31:00Z',
    '2024-07-03T13:35:00Z',
  ])
  await expect(page.getByText(/逐筆現金金融明細|Cash financial detail/)).toHaveCount(0)
})

test('empty and error states render through the same production UI contracts', async ({ page }) => {
  await page.route('**/api/app/wfa/runs', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '[]' })
  })
  await page.goto('/wfa')
  await expectAppShell(page)
  await expect(page.locator('.missing-state')).toBeVisible()

  await page.unroute('**/api/app/wfa/runs')
  await page.route('**/api/app/command-center', async (route) => {
    await route.fulfill({
      status: 500,
      contentType: 'application/json',
      body: JSON.stringify({ detail: 'forced e2e contract failure' }),
    })
  })
  await page.goto('/')
  await expect(page.locator('.app-shell')).toBeVisible()
  await expect(page.locator('.page-error')).toBeVisible()
})


test('run center retains tracked batches through transient failures and reconciles authoritative changes', async ({ page }) => {
  let session = 'session-a'
  let commandFailure = true
  let batchStatus = 503
  let successfulBatchReads = 0
  let missingBatchReads = 0
  const batchId = 'mock-tracked-batch'
  await page.addInitScript(({ id }) => {
    if (!localStorage.getItem('lo2cin4bt-app-store-v5')) localStorage.setItem('lo2cin4bt-app-store-v5', JSON.stringify({ state: { batchIds: [id], serverSessionId: '' }, version: 11 }))
  }, { id: batchId })
  await page.routeWebSocket('**/api/app/batches/**/stream', () => {})
  await page.route('**/api/app/**', async (route) => {
    const url = new URL(route.request().url())
    if (route.request().method() !== 'GET') return route.abort()
    if (url.pathname.endsWith('/command-center')) {
      if (commandFailure) return route.fulfill({ status: 503, body: 'temporary' })
      return route.fulfill({ json: { server_session_id: session, active_batches: [], successful_runs: [] } })
    }
    if (url.pathname.endsWith('/batches/' + batchId)) {
      if (batchStatus !== 200) {
        if (batchStatus === 404) missingBatchReads += 1
        return route.fulfill({ status: batchStatus, body: 'unavailable' })
      }
      successfulBatchReads += 1
      return route.fulfill({ json: { batch_id: batchId, status: 'running', jobs: [] } })
    }
    return route.fulfill({ json: [] })
  })
  const tracked = () => page.evaluate(() => JSON.parse(localStorage.getItem('lo2cin4bt-app-store-v5') || '{}').state?.batchIds || [])
  await page.goto('/run-center')
  await expect.poll(tracked).toContain(batchId)
  await page.waitForTimeout(2500)
  expect(await tracked()).toContain(batchId)
  commandFailure = false
  await expect.poll(() => page.evaluate(() => JSON.parse(localStorage.getItem('lo2cin4bt-app-store-v5') || '{}').state?.serverSessionId), { timeout: 12000 }).toBe(session)
  expect(await tracked()).toContain(batchId)
  batchStatus = 200
  await expect.poll(() => successfulBatchReads, { timeout: 12000 }).toBeGreaterThan(0)
  expect(await tracked()).toContain(batchId)
  session = 'session-b'
  await expect.poll(tracked, { timeout: 12000 }).not.toContain(batchId)

  // A fresh tracked ID with a confirmed 404 is also removed.
  await page.evaluate((id) => {
    const store = JSON.parse(localStorage.getItem('lo2cin4bt-app-store-v5') || '{}')
    store.state.batchIds = [id]
    store.state.serverSessionId = 'session-b'
    localStorage.setItem('lo2cin4bt-app-store-v5', JSON.stringify(store))
  }, batchId)
  batchStatus = 404
  await page.reload()
  await expect.poll(tracked, { timeout: 12000 }).not.toContain(batchId)
  expect(missingBatchReads).toBeGreaterThan(0)
})


test('cash matrix requests verified summary view', async ({ page }) => {
  const run='mock-cash-run',cid='mock:parameter_matrix:one',h='a'.repeat(64),src='b'.repeat(64),file='sha256:'+'c'.repeat(64),tradeHash='sha256:'+'d'.repeat(64)
  const link={schema_version:'cash_performance_link.v1',available:true,status:'verified',reason:null,result_type:'cash_spot',run_id:run,candidate_id:cid,currency:'USD',money_scale:2,curve_row_count:2,native_result_hash:h,request_hash:h,source_bundle_id:'mdbv3-sha256-'+src,source_content_hash:src,performance_source_hash:file,curve_source_hash:file}
  const native=Object.fromEntries(['total_return','cagr','sharpe','sortino','max_drawdown','calmar','annualized_std','std'].map(k=>[k,0.1]))
  const row={backtest_id:cid,label:'Mock cash',result_type:'cash_spot',params:{day:'mon'},semantic_combo:{day:'mon'},...native}
  const detail={schema_version:'cash_ledger_detail.v1',contract_id:'lo2cin4bt.cash-ledger-only-detail.v1',result_type:'cash_ledger_only',performance_claims:false,run_id:run,backtest_id:cid,candidate_id:cid,native_result_hash:h,request_hash:h,source_bundle_id:link.source_bundle_id,source_content_hash:src,cash_performance_link:link}
  const overview={run_id:run,result_type:'cash_spot',rows:[row],source_hashes:[h],candidate_metadata:{[cid]:{...link}},strategy_summary:{}}
  const trade={schema_version:'cash_trade_report.v1',available:true,run_id:run,candidate_id:cid,scope:'candidate',currency:'USD',money_scale:2,source_hash:tradeHash,statistics:{completed_count:5,profit_factor:1.5},cycle_metrics:{sample_count:5,population:'all_completed_native_cycles_excluding_open_cycles',completed_cycle_win_fraction:{denominator:5,unit:'fraction',winning_count:3,value:0.6,reason:null}}}
  const summary={schema_version:'cash_analysis.v1',delivery_view:'summary',run_id:run,candidate_id:cid,result_type:'cash_ledger_only',performance_claims:false,native_result_hash:h,request_hash:h,source_bundle_id:link.source_bundle_id,source_content_hash:src,equity:{schema_version:'cash_equity_report.v1',available:false,reason:'unavailable'},trade,source_hashes:{equity:[],trade:[tradeHash]},artifact_source_refs:{equity:[],trade:['trade.json']}}
  let summaryReads=0,fullReads=0
  await page.route('**/api/app/**',async route=>{
    if(route.request().method()!=='GET')return route.abort()
    const url=new URL(route.request().url()),path=url.pathname
    if(path.endsWith('/metrics/runs'))return route.fulfill({json:[{run_id:run,status:'completed',display_label:'Mock cash'}]})
    if(path.endsWith('/overview'))return route.fulfill({json:overview})
    if(path.endsWith('/parameter-matrix'))return route.fulfill({json:{run_id:run,result_type:'cash_spot',availability:'table_only_single_axis',rows:[row],shortlist_rows:[],param_axes:['day'],axis_values:{day:['mon']},objectives:['sharpe'],aggregation_modes:['mean'],reduction_modes:['fixed'],default_search_source:'all_existing_results',study_summary:{},cluster_summary:[],parameter_importance:[],plateau_summary:{top_cells:[]},search_source_options:[{id:'all_existing_results',label:'All'}],wfa_pack_previews:{}}})
    if(path.endsWith('/cash-analysis')){if(url.searchParams.get('view')==='summary')summaryReads++;else fullReads++;return route.fulfill({json:summary})}
    if(path.includes('/backtests/'))return route.fulfill({json:detail})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/parameter-matrix?runId='+run)
  await expect(page.getByText('60.00% / 1.50',{exact:false})).toBeVisible({timeout:20000})
  expect(summaryReads).toBeGreaterThan(0)
  expect(fullReads).toBe(0)
})

const directRun = 'mock-direct-run'
const directRow = {backtest_id:'mock:parameter_matrix:one',label:'Direct candidate marker',result_type:'single_asset',params:{day:'mon'},semantic_combo:{day:'mon'},sharpe:0.3,total_return:0.1,max_drawdown:-0.1}
const directMatrix = {run_id:directRun,result_type:'single_asset',availability:'table_only_single_axis',rows:[directRow],shortlist_rows:[],param_axes:['day'],axis_values:{day:['mon']},objectives:['sharpe'],aggregation_modes:['mean'],reduction_modes:['fixed'],default_search_source:'all_existing_results',study_summary:{},cluster_summary:[],parameter_importance:[],plateau_summary:{top_cells:[]},search_source_options:[{id:'all_existing_results',label:'All'}],wfa_pack_previews:{}}

async function directMocks(page:any, runs:(route:any)=>Promise<void>, missing=false, matrixPaths:string[]=[]) {
  await page.route('**/api/app/**',async (route:any)=>{
    if(route.request().method()!=='GET')return route.abort()
    const path=new URL(route.request().url()).pathname
    if(path.endsWith('/metrics/runs'))return runs(route)
    if(path.endsWith('/parameter-matrix')){matrixPaths.push(path);return missing?route.fulfill({status:404,json:{detail:'missing'}}):route.fulfill({json:directMatrix})}
    if(path.endsWith('/overview'))return route.fulfill({json:{run_id:directRun,rows:[directRow],strategy_summary:{}}})
    return route.fulfill({json:[]})
  })
}

test('direct matrix renders before delayed run list and survives late empty list',async ({page})=>{
  let release!:()=>void
  let listCalls=0
  const gate=new Promise<void>(resolve=>{release=resolve})
  await directMocks(page,async route=>{listCalls++;await gate;await route.fulfill({json:[]})})
  await page.goto('/metrics/parameter-matrix?runId='+directRun)
  await expect(page.getByText('day=mon').first()).toBeVisible({timeout:10000})
  expect(listCalls).toBe(0)
  const listResponse=page.waitForResponse(response=>new URL(response.url()).pathname.endsWith('/metrics/runs'))
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  release()
  await listResponse
  expect(listCalls).toBe(1)
  await expect(page.getByText('day=mon').first()).toBeVisible()
})

test('direct matrix survives rejected run list',async ({page})=>{
  await directMocks(page,async route=>{await route.fulfill({status:503,json:{detail:'unavailable'}})})
  await page.goto('/metrics/parameter-matrix?runId='+directRun)
  await expect(page.getByText('day=mon').first()).toBeVisible({timeout:10000})
  const listResponse=page.waitForResponse(response=>new URL(response.url()).pathname.endsWith('/metrics/runs') && response.status()===503)
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  await listResponse
  await expect(page.getByText('day=mon').first()).toBeVisible()
})

test('invalid explicit matrix never falls back to another run',async ({page})=>{
  const matrixPaths:string[]=[]
  await directMocks(page,async route=>{await route.fulfill({json:[{run_id:'other-run',display_label:'Other'}]})},true,matrixPaths)
  await page.goto('/metrics/parameter-matrix?runId=missing-run')
  await expect(page.getByText('day=mon')).toHaveCount(0)
  await expect(page.locator('.page-loading')).toHaveCount(0,{timeout:10000})
  await expect(page.locator('.missing-state, .page-error').first()).toBeVisible()
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  await expect(page.getByRole('option',{name:'Other'})).toBeVisible()
  expect(matrixPaths).toContain('/api/app/metrics/missing-run/parameter-matrix')
  expect(matrixPaths.some(path=>path.includes('/other-run/'))).toBe(false)
})

test('empty matrix run list without selection finishes loading',async ({page})=>{
  await directMocks(page,async route=>{await route.fulfill({json:[]})})
  await page.goto('/metrics/parameter-matrix')
  await expect(page.locator('.page-loading')).toHaveCount(0,{timeout:10000})
  await expect(page.locator('.missing-state').first()).toBeVisible()
})

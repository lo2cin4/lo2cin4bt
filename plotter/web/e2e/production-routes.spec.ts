import { expect, test, type Page } from '@playwright/test'

test('unlisted child result names use only matching saved identity', async ({ page }) => {
  const candidateId = 'saved:candidate:fixed'
  let releaseHeader!: () => void
  const headerGate = new Promise<void>((resolve) => { releaseHeader = resolve })
  await page.route('**/api/app/**', async (route) => {
    const request = route.request()
    const url = new URL(request.url())
    if (request.method() !== 'GET') return route.abort()
    if (url.pathname.endsWith('/metrics/runs')) return route.fulfill({ json: [] })
    if (url.pathname.endsWith('/overview')) {
      if (url.pathname.includes('pending-match')) await headerGate
      const runId = url.pathname.split('/')[4]
      return route.fulfill({ json: { run_id: runId, strategy_summary: {}, candidates: [{ backtest_id: candidateId, parameters: {} }] } })
    }
    if (url.pathname.includes('/backtests/')) {
      if (url.pathname.includes('pending-match')) await headerGate
      const mismatch = url.pathname.includes('identity-mismatch')
      const runId = url.pathname.split('/')[4]
      return route.fulfill({ json: { run_id: runId, backtest_id: mismatch ? 'other-candidate' : candidateId, candidate_id: mismatch ? 'other-candidate' : candidateId, result_type: 'cash_ledger_only', performance_claims: false,
        strategy_summary: { strategy_id: mismatch ? 'wrong_strategy' : 'saved_strategy', asset_label: 'QQQ' } } })
    }
    return route.fulfill({ status: 404, json: { detail: 'fixture unavailable' } })
  })
  const backtestsUrl = (runId: string) => `/metrics/backtests?runId=${runId}&backtestId=${encodeURIComponent(candidateId)}`
  await page.goto(backtestsUrl('pending-match'))
  const selector = page.locator('.metrics-header-select').first()
  await expect(selector).toContainText('載入結果名稱…')
  releaseHeader()
  await expect(selector).toContainText('saved_strategy')
  await expect(selector).toContainText('QQQ')
  await page.goto(backtestsUrl('identity-mismatch'))
  await expect(selector).toContainText('結果名稱未提供')
  await expect(selector).not.toContainText('wrong_strategy')
})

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
  await page.goto('/metrics?runId=' + runId)
  await expectAppShell(page)
  await expect(page.locator('.js-plotly-plot')).toHaveCount(1, { timeout: 20_000 })
  await expect(page.locator('.js-plotly-plot')).toBeVisible()
  expect(await page.locator('.js-plotly-plot svg.main-svg').count()).toBeGreaterThan(0)
  await expect(page.getByTestId('time-context-panel')).toContainText(/執行 K 線\s*1 分鐘/)
  await expect(page.getByTestId('time-context-panel')).toContainText(/決策 K 線\s*5 分鐘/)
  await expect(page.getByTestId('time-context-panel')).toContainText('依每個交易時段最後一次帳戶估值')
  await expect(page.getByText('直接顯示正式 typed contract；不由前端推斷周期或年化方式。')).toHaveCount(0)
  const selectorBounds = await page.locator('.metrics-selector-stack > .metrics-header-field').first().boundingBox()
  const rules = page.locator('.metrics-selector-stack > .metrics-strategy-summary')
  const rulesBounds = await rules.boundingBox()
  expect(selectorBounds).not.toBeNull()
  expect(rulesBounds).not.toBeNull()
  expect(selectorBounds!.x + selectorBounds!.width).toBeLessThanOrEqual(rulesBounds!.x)
  await rules.locator(':scope > summary').click()
  await expect(rules).toHaveAttribute('open', '')
  const expandedBounds = await rules.boundingBox()
  expect(expandedBounds).not.toBeNull()
  expect(selectorBounds!.y + selectorBounds!.height).toBeLessThanOrEqual(expandedBounds!.y)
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
  expect(metricsRunRequestCount).toBe(0)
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
  await page.route(new RegExp(`/api/app/metrics/${runId}/overview(?:\\?|$)`), async (route) => {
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
        candidates: [{ backtest_id: backtestId, parameters: {} }],
        rows: [{ backtest_id: backtestId, label: 'Candidate A' }],
        series: [],
        categories: {},
        available_categories: [],
      }),
    })
  })
  await page.route(new RegExp(`/api/app/backtests/${runId}/${backtestId}(?:\\?|$)`), async (route) => {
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
  await expect(page.getByTestId('time-context-panel')).toContainText(/決策 K 線\s*5 分鐘/)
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
    if (url.pathname.endsWith('/live-status')) {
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
  await expect(page.getByRole('row', { name: /day mon/ }).first()).toBeVisible({timeout:10000})
  expect(listCalls).toBe(0)
  const listResponse=page.waitForResponse(response=>new URL(response.url()).pathname.endsWith('/metrics/runs'))
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  release()
  await listResponse
  expect(listCalls).toBe(1)
  await expect(page.getByRole('row', { name: /day mon/ }).first()).toBeVisible()
})

test('direct matrix survives rejected run list',async ({page})=>{
  await directMocks(page,async route=>{await route.fulfill({status:503,json:{detail:'unavailable'}})})
  await page.goto('/metrics/parameter-matrix?runId='+directRun)
  await expect(page.getByRole('row', { name: /day mon/ }).first()).toBeVisible({timeout:10000})
  const listResponse=page.waitForResponse(response=>new URL(response.url()).pathname.endsWith('/metrics/runs') && response.status()===503)
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  await listResponse
  await expect(page.getByRole('row', { name: /day mon/ }).first()).toBeVisible()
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

test('run center module switching retains search and selections and submits matching paths', async ({ page }) => {
  const payloads: unknown[] = []
  await page.route('**/api/app/**', async route => {
    const path = new URL(route.request().url()).pathname
    if (route.request().method() !== 'GET') {
      if (path.endsWith('/batches')) {
        const payload = route.request().postDataJSON()
        payloads.push(payload)
        const error = payload.module === 'wfa'
          ? {code:'unsupported_wfa',message:'Use rolling or anchored grid WFA.'}
          : {code:'unsupported_extension',message:'Use Pure Rust Formula indicators.'}
        return route.fulfill({status: 422, json: {error}})
      }
      return route.abort()
    }
    if (path.endsWith('/run-center/configs')) return route.fulfill({json:{autorunner:[{label:'Alpha strategy',value:'runs/alpha',summary:{}},{label:'Beta strategy',value:'runs/beta',summary:{}}],wfa:[{label:'Walk strategy',value:'wfa/walk',summary:{}}]}})
    if (path.endsWith('/live-status')) return route.fulfill({json:{server_session_id:'test',active_batches:[],successful_runs:[]}})
    return route.fulfill({json:[]})
  })
  await page.goto('/run-center')
  const backtest = page.getByRole('button', {name:/^(回測|Backtests) \(/i})
  const wfa = page.getByRole('button', {name:/^(前向分析|走勢前推|Walk.Forward).*\(/i})
  await expect(page.locator('.run-module-tabs button')).toHaveCount(2)
  await expect(backtest).toBeVisible()
  const search = page.getByPlaceholder(/搜尋|Search/i).first()
  await search.fill('Alpha')
  await page.getByLabel('Alpha strategy').check()
  await wfa.click()
  await page.getByLabel('Walk strategy').check()
  await backtest.click()
  await expect(search).toHaveValue('Alpha')
  await expect(page.getByLabel('Alpha strategy')).toBeChecked()
  await page.getByRole('button',{name:/執行回測|Run Backtest/i}).click()
  await expect.poll(() => payloads.length).toBe(1)
  expect(payloads[0]).toEqual({module:'autorunner',config_paths:['runs/alpha']})
  await expect(page.locator('.research-feedback-banner')).toContainText(/純 Rust 公式指標|Pure Rust Formula indicators/)
  await wfa.click()
  await page.getByRole('button',{name:/執行.*WFA|Run Walk.Forward/i}).click()
  await expect.poll(() => payloads.length).toBe(2)
  expect(payloads[1]).toEqual({module:'wfa',config_paths:['wfa/walk']})
  await expect(page.locator('.research-feedback-banner')).toContainText(/網格搜尋|grid WFA/)
})

test('catalog filters preserve selected paths and select only visible', async ({ page }) => {
  const payloads: unknown[] = []
  await page.route('**/api/app/**', async route => {
    const path = new URL(route.request().url()).pathname
    if (route.request().method() !== 'GET') {
      if (path.endsWith('/batches')) { payloads.push(route.request().postDataJSON()); return route.fulfill({status:400,json:{detail:'intercepted'}}) }
      return route.abort()
    }
    if (path.endsWith('/run-center/configs')) return route.fulfill({json:{autorunner:[{label:'Built one',value:'runs/built',catalog_kind:'builtin',summary:{}},{label:'Custom one',value:'runs/custom',catalog_kind:'custom',summary:{}},{label:'Unknown one',value:'runs/unknown',summary:{}}],wfa:[]}})
    if (path.endsWith('/live-status')) return route.fulfill({json:{server_session_id:'test',active_batches:[],successful_runs:[]}})
    return route.fulfill({json:[]})
  })
  await page.goto('/run-center')
  await expect(page.getByLabel('Built one')).toBeVisible()
  await expect(page.getByLabel('Custom one')).toHaveCount(0)
  await page.getByLabel('Built one').check()
  await page.getByRole('button',{name:/^(自訂|Custom)$/}).click()
  await page.getByPlaceholder(/搜尋|Search/i).first().fill('Unknown')
  await page.getByRole('button',{name:/^(全選|Select all)$/i}).click()
  await page.getByRole('button',{name:/^(已選|Selected) 2$/}).click()
  await expect(page.getByRole('checkbox', { name: 'Built one', exact: true }).last()).toBeChecked()
  await expect(page.getByRole('checkbox', { name: 'Unknown one', exact: true }).last()).toBeChecked()
  await page.getByRole('button',{name:/執行回測|Run Backtest/i}).click()
  await expect.poll(() => payloads.length).toBe(1)
  expect(payloads[0]).toEqual({module:'autorunner',config_paths:['runs/built','runs/unknown']})
})

test('tracked terminal batch wins over stale active snapshot after socket closes', async ({ page }) => {
  const id = 'mock-terminal-sync', runId = 'mock-completed-run'
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  page.on('console', message => { if (message.type() === 'error') errors.push(message.text()) })
  await page.addInitScript((batchId) => localStorage.setItem('lo2cin4bt-app-store-v5', JSON.stringify({state:{batchIds:[batchId],serverSessionId:'test'},version:11})), id)
  await page.routeWebSocket('**/api/app/batches/**/stream', socket => socket.close())
  const old = {batch_id:id,module:'autorunner',status:'running',updated_at:'2026-11-04T01:00:00Z',jobs:[{job_id:'job',module:'autorunner',status:'running',stage:'dataloader',stage_message:'old dataloader',updated_at:'2026-11-04T01:00:00Z'}]}
  const done = {batch_id:id,module:'autorunner',status:'completed',updated_at:'2026-11-04T01:01:00Z',jobs:[{job_id:'job',module:'autorunner',status:'completed',stage:'completed',run_id:runId,display_label:'Mock sector',updated_at:'2026-11-04T01:01:00Z'}]}
  await page.route('**/api/app/**', route => {
    const path = new URL(route.request().url()).pathname
    if (route.request().method() !== 'GET') return route.abort()
    if (path.endsWith('/run-center/configs')) return route.fulfill({json:{autorunner:[],wfa:[]}})
    if (path.endsWith('/live-status')) return route.fulfill({json:{server_session_id:'test',active_batches:[old],successful_runs:[]}})
    if (path.endsWith('/batches/'+id)) return route.fulfill({json:done})
    return route.fulfill({json:[]})
  })
  await page.goto('/run-center')
  await expect(page.getByText(runId,{exact:true})).toBeVisible({timeout:10000})
  await page.waitForTimeout(2000)
  await expect(page.getByText(runId,{exact:true})).toBeVisible()
  expect(errors.filter(x => x.includes('Maximum update depth'))).toEqual([])
})

test('primary complete while payload processing remains an active job', async ({ page }) => {
  const id='mock-postprocess'
  await page.addInitScript(batchId => localStorage.setItem('lo2cin4bt-app-store-v5', JSON.stringify({state:{batchIds:[batchId],serverSessionId:'test'},version:11})), id)
  await page.routeWebSocket('**/api/app/batches/**/stream', socket => socket.close())
  const batch={batch_id:id,module:'autorunner',status:'running',updated_at:'2026-11-04T02:00:00Z',jobs:[{job_id:'job',module:'autorunner',status:'running',stage:'postprocessing',stage_message:'building payload',run_id:'primary-complete',stage_durations:{valid:3,postprocessing:540}}]}
  await page.route('**/api/app/**', route => {
    const path=new URL(route.request().url()).pathname
    if (route.request().method()!=='GET') return route.abort()
    if (path.endsWith('/run-center/configs')) return route.fulfill({json:{autorunner:[],wfa:[]}})
    if (path.endsWith('/live-status')) return route.fulfill({json:{server_session_id:'test',active_batches:[batch],successful_runs:[]}})
    if (path.endsWith('/batches/'+id)) return route.fulfill({json:batch})
    return route.fulfill({json:[]})
  })
  await page.goto('/run-center')
  await expect(page.getByText('結果整理',{exact:false}).first()).toBeVisible()
  await expect(page.getByRole('article').filter({ hasText: '結果整理' })).toContainText('執行中')
  await expect(page.getByText('primary-complete',{exact:true})).toHaveCount(0)
})

test('backtest explicit run defers list and keeps price mounted when selector opens', async ({page}) => {
  const run='deferred-run', cid='deferred-candidate', paths:string[]=[]
  let release!:()=>void, listCalls=0
  const gate=new Promise<void>(resolve=>{release=resolve})
  await page.route('**/api/app/**', async route=>{
    const url=new URL(route.request().url()), path=url.pathname; paths.push(path)
    if(route.request().method()!=='GET')return route.abort()
    if(path.endsWith('/metrics/runs')){listCalls++;await gate;return route.fulfill({json:[{run_id:run,display_label:'Deferred run'}]})}
    if(path.endsWith('/overview'))return route.fulfill({json:{run_id:run,rows:[{backtest_id:cid,label:'Deferred candidate'}],strategy_summary:{}}})
    if(path.endsWith('/cash-price-chart'))return route.fulfill({json:{available:false,reason:'test_unavailable'}})
    if(path.includes('/sections/') || path.endsWith('/cash-analysis') || path.endsWith('/account-benchmark-report'))return route.fulfill({status:404,json:{detail:'fixture unavailable'}})
    if(path.includes('/backtests/'))return route.fulfill({json:{run_id:run,backtest_id:cid,candidate_id:cid,result_type:'cash_ledger_only',performance_claims:false}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+cid,{waitUntil:'domcontentloaded'})
  await expect.poll(()=>paths.filter(p=>p.endsWith('/cash-price-chart')).length,{timeout:12000}).toBeGreaterThan(0)
  const priceCalls=paths.filter(p=>p.endsWith('/cash-price-chart')).length
  expect(listCalls).toBe(0)
  await page.locator('.metrics-header-select .custom-select-trigger').first().click()
  await expect.poll(()=>listCalls).toBe(1)
  await expect(page.locator('.backtest-analysis-page')).toBeVisible()
  release()
  await expect(page.locator('.backtest-analysis-page')).toBeVisible()
  expect(paths.filter(p=>p.endsWith('/cash-price-chart')).length).toBe(priceCalls)
})

test('backtest without URL run still loads list and picks latest', async ({page}) => {
  const run='latest-run',cid='latest-candidate';let listCalls=0;const paths:string[]=[]
  await page.route('**/api/app/**',async route=>{
    const path=new URL(route.request().url()).pathname;paths.push(path)
    if(path.endsWith('/metrics/runs')){listCalls++;return route.fulfill({json:[{run_id:run,display_label:'Latest run'}]})}
    if(path.endsWith('/overview'))return route.fulfill({json:{run_id:run,candidates:[{backtest_id:cid,parameters:{}}],rows:[{backtest_id:cid,label:'Latest candidate'}],strategy_summary:{}}})
    if(path.endsWith('/cash-price-chart'))return route.fulfill({json:{available:false,reason:'test_unavailable'}})
    if(path.includes('/sections/') || path.endsWith('/cash-analysis') || path.endsWith('/account-benchmark-report'))return route.fulfill({status:404,json:{detail:'fixture unavailable'}})
    if(path.includes('/backtests/'))return route.fulfill({json:{run_id:run,backtest_id:cid,candidate_id:cid,result_type:'cash_ledger_only',performance_claims:false}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests')
  await expect.poll(()=>listCalls).toBeGreaterThan(0)
  await expect(page).toHaveURL(/runId=latest-run/)
  await expect.poll(()=>paths.some(p=>p.includes('/metrics/latest-run/overview')),{timeout:12000}).toBe(true)
})

test('backtest unknown explicit run never substitutes another result', async ({page}) => {
  const paths:string[]=[]
  await page.route('**/api/app/**',async route=>{
    const path=new URL(route.request().url()).pathname;paths.push(path)
    if(path.endsWith('/metrics/runs'))return route.fulfill({json:[{run_id:'other-run',display_label:'Other'}]})
    if(path.includes('/missing-run/'))return route.fulfill({status:404,json:{detail:'missing'}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics/backtests?runId=missing-run&backtestId=missing-candidate')
  await expect(page.locator('.page-loading')).toHaveCount(0,{timeout:12000})
  await expect(page.locator('.page-error, .missing-state').first()).toBeVisible()
  await page.locator('.metrics-header-select .custom-select-trigger').first().click()
  await expect(page.getByRole('option',{name:'Other'})).toBeVisible()
  expect(paths.some(p=>p.includes('/other-run/'))).toBe(false)
  expect(paths.some(p=>p.includes('/missing-run/'))).toBe(true)
})

test('cash account records load only on first expansion per candidate',async ({page})=>{
  const run='lazy-cash-run',one='lazy-one',two='lazy-two',requests:string[]=[]
  await page.route('**/api/app/**',async route=>{
    const path=new URL(route.request().url()).pathname;requests.push(path)
    if(route.request().method()!=='GET')return route.abort()
    if(path.endsWith('/metrics/runs'))return route.fulfill({json:[{run_id:run,display_label:'Lazy cash'}]})
    if(path.endsWith('/overview'))return route.fulfill({json:{run_id:run,candidates:[{backtest_id:one,parameters:{choice:'one'}},{backtest_id:two,parameters:{choice:'two'}}],rows:[{backtest_id:one,label:'Candidate one'},{backtest_id:two,label:'Candidate two'}],strategy_summary:{}}})
    if(path.endsWith('/cash-price-chart'))return route.fulfill({json:{available:false,reason:'test_unavailable'}})
    if(path.endsWith('/sections/cash_valuation'))return route.fulfill({json:{rows:[],pagination:{next_cursor:null},nav_status:'unavailable',series_complete:false}})
    if(path.endsWith('/sections/cash_financial_events'))return route.fulfill({json:{detail_availability:'unavailable',pagination:{next_cursor:null},rows:{}}})
    if(path.includes('/sections/') || path.endsWith('/cash-analysis') || path.endsWith('/account-benchmark-report'))return route.fulfill({status:404,json:{detail:'fixture unavailable'}})
    if(path.includes('/backtests/')){const cid=decodeURIComponent(path).includes(two)?two:one;return route.fulfill({json:{run_id:run,backtest_id:cid,candidate_id:cid,result_type:'cash_ledger_only',performance_claims:false}})}
    return route.fulfill({json:[]})
  })
  const sectionCalls=()=>requests.filter(p=>p.includes('/sections/cash_valuation')||p.includes('/sections/cash_financial_events')||p.includes('/sections/cash_orders'))
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+one,{waitUntil:'domcontentloaded'})
  const details=page.getByTestId('cash-account-records')
  await expect(details).toBeVisible();expect(sectionCalls()).toHaveLength(0)
  const valuationDone=page.waitForResponse(r=>r.url().includes('/sections/cash_valuation'))
  const financialDone=page.waitForResponse(r=>r.url().includes('/sections/cash_financial_events'))
  await details.locator(':scope > summary').click()
  await Promise.all([valuationDone,financialDone])
  await expect.poll(()=>sectionCalls().length).toBeGreaterThanOrEqual(2)
  const count=sectionCalls().length
  await details.locator(':scope > summary').click();await details.locator(':scope > summary').click()
  await expect(details).toHaveAttribute('open','');expect(sectionCalls()).toHaveLength(count)
  await page.locator('.metrics-header-select .custom-select-trigger').nth(1).click()
  await page.getByRole('option',{name:/choice=two/}).click()
  await expect(page).toHaveURL(/backtestId=lazy-two/)
  await expect(details).not.toHaveAttribute('open','')
  expect(sectionCalls().filter(p=>p.includes(two))).toHaveLength(0)
})


test('metrics waits for explicit selection even with a stale stored run', async ({ page }) => {
  const requests: string[] = []
  await page.addInitScript(() => localStorage.setItem('lo2cin4bt-app-store-v5', JSON.stringify({state:{selectedMetricsRunId:'stale-run'},version:11})))
  await page.route('**/api/app/**', async route => {
    const path = new URL(route.request().url()).pathname
    requests.push(path)
    if (path === '/api/app/metrics/runs') return route.fulfill({json:[{run_id:'chosen-run',strategy_summary:{display_label:'Chosen result'},status:'completed'}]})
    if (path.includes('/overview')) return route.fulfill({status:404,json:{detail:'missing'}})
    return route.fulfill({json:[]})
  })
  await page.goto('/metrics')
  await expect(page.getByText('請先選擇回測結果。')).toBeVisible()
  expect(requests.some(path => /\/(overview|series|backtests)(\/|$)/.test(path))).toBe(false)
  await page.locator('.metrics-header-select .custom-select-trigger').click()
  await page.getByRole('option',{name:/Chosen result/}).click()
  await expect(page).toHaveURL(/runId=chosen-run/)
  await expect.poll(() => requests.includes('/api/app/metrics/chosen-run/overview')).toBe(true)
  expect(requests.some(path => path.includes('stale-run'))).toBe(false)
})

test('applied matrix gates filter full candidate set, heatmap and empty results', async ({page}) => {
  const run='mock-gate-run'
  const rows=[
    {backtest_id:'a',params:{x:1,y:1},label:'A',sharpe:1,win_rate:.95},
    {backtest_id:'b',params:{x:2,y:1},label:'B',sharpe:.8,win_rate:.92},
    {backtest_id:'c',params:{x:1,y:2},label:'C',sharpe:.7,win_rate:.4},
    {backtest_id:'d',params:{x:2,y:2},label:'D',sharpe:.6,win_rate:null},
  ]
  const matrix=(mode:string)=>({...directMatrix,run_id:run,availability:'available',rows:rows.map((r,i)=>({...r,pre_review_status:mode==='all'?'not_configured':mode==='zero'?'pre_review_fail':i<2?'pre_review_pass':i===2?'pre_review_fail':'pre_review_unavailable'})),shortlist_rows:[{...rows[0],representative_type:'Top Trial',source:'Saved Candidates'}],param_axes:['x','y'],axis_values:{x:[1,2],y:[1,2]},default_x_axis:'x',default_y_axis:'y',aggregation_modes:['mean'],reduction_modes:['fixed'],pre_review_acceptance_config:mode==='all'?{}:{min_win_rate:.9,...(mode==='zero'?{min_trade_count:99999}:{})},ranking_config:{sharpe:1}})
  await page.route('**/api/app/**',async route=>{const request=route.request();const path=new URL(request.url()).pathname;if(path.endsWith('/review-preview')){const a=request.postDataJSON().acceptance;return route.fulfill({json:matrix(a.min_trade_count===99999?'zero':a.min_win_rate===.9?'pass':'all')})}if(path.endsWith('/parameter-matrix'))return route.fulfill({json:matrix('all')});if(path.endsWith('/overview'))return route.fulfill({json:{run_id:run,rows:[],strategy_summary:{}}});return route.fulfill({json:[]})})
  await page.goto('/metrics/parameter-matrix?runId='+run)
  const table=page.locator('.matrix-comparison-table'),strip=page.locator('.matrix-filter-strip')
  await expect(table.locator('tbody tr')).toHaveCount(4)
  await page.locator('button[aria-controls=matrix-thresholds]').click()
  await strip.getByLabel('最低勝率 (%)').fill('90')
  await expect(table.locator('tbody tr')).toHaveCount(4) // draft is not applied
  await strip.getByRole('button',{name:'套用',exact:true}).click()
  await expect(table.locator('tbody tr')).toHaveCount(2)
  await expect(table.getByRole('row', { name: /^x 1 y 1 / })).toHaveCount(1)
  await expect(table.getByRole('row', { name: /^x 2 y 1 / })).toHaveCount(1) // not in shortlist
  await expect(table.getByRole('row', { name: /^x 1 y 2 / })).toHaveCount(0)
  const counts=await page.locator('.research-heatmap-main .js-plotly-plot').evaluate((e:any)=>e.data[0].customdata.map((r:any[])=>r.map(x=>x[0])))
  expect(counts).toEqual([[1,1],[0,0]])
  await strip.getByLabel('最低交易數').fill('99999')
  await strip.getByRole('button',{name:'套用',exact:true}).click()
  await expect(table.locator('tbody tr')).toHaveCount(0)
  await expect(page.getByText('沒有符合目前條件的組合。')).toBeVisible()
  await strip.getByRole('button',{name:'顯示全部',exact:true}).click()
  await expect(table.locator('tbody tr')).toHaveCount(4)
  await strip.getByLabel('最低交易數').fill('')
  await strip.getByLabel('最低勝率 (%)').fill('')
  await strip.getByRole('button',{name:'套用',exact:true}).click()
  await expect(table.locator('tbody tr')).toHaveCount(4)
  await expect(strip.getByRole('button',{name:'顯示全部',exact:true})).toHaveCount(0)
})

import { expect, test, type Page } from '@playwright/test'

const RUN_ID = 'f7-cash-detail-run'
const BACKTEST_ID = 'candidate-cash'

function detailPayload() {
  return {
    contract_id: 'lo2cin4bt-app-backtest-detail-payload-v1',
    result_type: 'single_asset',
    run_id: RUN_ID,
    backtest_id: BACKTEST_ID,
    label: 'Cash detail candidate',
    metrics_matrix: {},
    strategy_summary: { asset_label: 'TEST' },
    annualization: {},
    data_quality: {},
    ohlc: [{ time: '2026-09-22T10:00:00Z', open: 100, high: 101, low: 99, close: 100 }],
    equity_series: [{ time: '2026-09-22T10:00:00Z', value: 1 }],
    benchmark_series: [],
    buy_markers: [],
    sell_markers: [],
    trade_rows: [],
    risk_diagnostics: {},
    trade_outcome_summary: {},
    monthly_return_rows: [],
    yearly_return_rows: [],
    drawdown_series: [],
    turnover_distribution: [],
  }
}

function fullCashPayload(cursor: string | null) {
  const firstPage = cursor === null
  const orders = firstPage
    ? [{
      stable_event_id: 'cash-order-1',
      event_order: 1,
      fill_id: null,
      event_kind: 'order',
      effective_time_decimal: '20260922.100000000000',
      sequence_decimal: '1.000000000000',
      canonical_payload: '{"event_id":"cash-order-1","event_kind":"order","order_id":"order-1"}',
      order_id: 'order-1',
      quantity_decimal: '0.100000000000',
      cash_delta_atoms: '-123',
    }]
    : []
  const fills = firstPage
    ? [{
      stable_event_id: 'cash-fill-1',
      event_order: 2,
      fill_id: 'fill-1',
      event_kind: 'fill',
      effective_time_decimal: '20260922.100100000000',
      sequence_decimal: '2.000000000000',
      canonical_payload: '{"event_id":"cash-fill-1","event_kind":"fill","fill_id":"fill-1"}',
      fill_id: 'fill-1',
      quantity_decimal: '0.100000000000',
      price_decimal: '123.450000000000',
      fee_decimal: '0.000100000000',
    }]
    : [{
      stable_event_id: 'cash-fill-2',
      event_order: 3,
      fill_id: 'fill-2',
      event_kind: 'partial_fill',
      effective_time_decimal: '20260922.100200000000',
      sequence_decimal: '3.000000000000',
      canonical_payload: '{"event_id":"cash-fill-2","event_kind":"partial_fill","fill_id":"fill-2"}',
      fill_id: 'fill-2',
      quantity_decimal: '0.200000000000',
      price_decimal: '123.550000000000',
      fee_decimal: '0.000200000000',
    }]
  return {
    schema_version: 'cash_financial_detail.v1',
    contract_id: 'lo2cin4bt.cash_financial_detail.v1',
    run_id: RUN_ID,
    candidate_id: BACKTEST_ID,
    section: 'cash_financial_events',
    detail_availability: 'full',
    unavailable_reason: null,
    family_availability: {
      orders: { available: true, reason: null, count: '1' },
      fills: { available: true, reason: null, count: '2' },
      marks: { available: false, reason: 'no_verified_marks_records', count: '0' },
    },
    retention: {
      mode: 'full',
      event_count: '3',
      order_count: '1',
      fill_count: '2',
      mark_count: '0',
      financial_digest: 'digest',
      artifact: { schema: 'cash_financial_events.v1', relative_path: 'fixture.parquet', sha256: 'a'.repeat(64), row_count: 3, byte_count: 123 },
    },
    rows: { orders, fills, marks: [] },
    pagination: {
      cursor,
      next_cursor: firstPage ? 'opaque-page-2' : null,
      page_size: 50,
      has_next: firstPage,
      stable_order: 'committed_event_order',
    },
  }
}

function summaryCashPayload() {
  return {
    ...fullCashPayload(null),
    detail_availability: 'summary',
    unavailable_reason: 'detail_not_retained',
    retention: { ...fullCashPayload(null).retention, mode: 'summary', order_count: null, fill_count: null, mark_count: null },
    rows: { orders: [], fills: [], marks: [] },
    family_availability: {
      orders: { available: false, reason: 'detail_not_retained', count: null },
      fills: { available: false, reason: 'detail_not_retained', count: null },
      marks: { available: false, reason: 'detail_not_retained', count: null },
    },
    pagination: { cursor: null, next_cursor: null, page_size: 50, has_next: false, stable_order: 'committed_event_order' },
  }
}

function valuationRow(index: number) {
  return {
    stable_mark_event_id: `valuation-mark-${index}`,
    source_row_id: `source-row-${index}`,
    source_identity: 'provider:fixture:SNDK:raw',
    event_time_ns: `17202096000000000${index}`,
    available_time_ns: `17202096010000000${index}`,
    sequence_decimal: String(index + 1),
    mark_price_atoms: '123450000000',
    cash_atoms: '1000000000000',
    position_quantity_atoms: '200000000',
    position_basis_atoms: '24000000000',
    entry_fee_pool_atoms: '1000000',
    market_value_atoms: '24690000000',
    unrealized_atoms: '689000000',
    nav_atoms: '1024690000000',
    currency: 'USD',
    currency_source_identity: 'resolver:fixture:SNDK:USD',
    price_scale: '6',
    price_basis: 'raw_tradable',
    corporate_action_status: 'none',
  }
}

function valuationPayload(navStatus: 'available' | 'unavailable' = 'available') {
  const available = navStatus === 'available'
  return {
    schema_version: 'cash_valuation_detail.v1',
    contract_id: 'lo2cin4bt.cash_valuation_detail.v1',
    run_id: RUN_ID,
    candidate_id: BACKTEST_ID,
    section: 'cash_valuation',
    detail_availability: available ? 'full' : 'partial',
    request_id: 'cash-request-1',
    request_hash: 'a'.repeat(64),
    source_bundle_id: 'sealed-source-1',
    source_content_hash: 'b'.repeat(64),
    currency: 'USD',
    valuation_model_id: 'sealed_raw_bar_close_r1',
    status: navStatus,
    nav_status: navStatus,
    series_complete: available,
    expected_mark_count: available ? '2' : '3',
    observed_mark_count: '2',
    window_start: '2026-09-01',
    window_end: '2026-09-03',
    final_nav_atoms: available ? '1024690000000' : null,
    terminal_position_open: true,
    terminal_liquidation: false,
    performance_claims: false,
    total_return_status: 'unavailable',
    unavailable_reason: available ? null : 'required_mark_unavailable',
    artifact: {
      schema_version: 'cash_valuation_series.v1',
      relative_path: 'cash/cash_valuation_series.v1.parquet',
      sha256: 'c'.repeat(64),
      manifest_sha256: 'd'.repeat(64),
      row_count: '2',
    },
    rows: [valuationRow(0), valuationRow(1)],
    pagination: {
      cursor: null,
      next_cursor: null,
      page_size: 50,
      total_count: 2,
      has_more: false,
      stable_order: 'committed_series_order',
    },
  }
}

async function mockBacktest(page: Page, cashMode: 'full' | 'summary') {
  await page.route('**/api/app/metrics/runs', (route) => route.fulfill({ json: [] }))
  await page.route('**/api/app/metrics/' + RUN_ID + '/overview', (route) => route.fulfill({
    json: { run_id: RUN_ID, rows: [], result_type: 'single_asset' },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID, (route) => route.fulfill({
    json: detailPayload(),
  }))
  const cashRequests: string[] = []
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_financial_events?*', (route) => {
    const url = new URL(route.request().url())
    cashRequests.push(url.toString())
    const cursor = url.searchParams.get('cursor')
    return route.fulfill({ json: cashMode === 'summary' ? summaryCashPayload() : fullCashPayload(cursor) })
  })
  return cashRequests
}

test('cash detail keeps exact strings, family availability, cursor, and keyboard selection', async ({ page }) => {
  const cashRequests = await mockBacktest(page, 'full')
  // Data assertions define readiness; fonts and chart chunks can outlive navigation.
  await page.goto('/metrics/backtests?runId=' + RUN_ID + '&backtestId=' + BACKTEST_ID, { waitUntil: 'domcontentloaded' })
  await page.getByTestId('cash-detail-retention').locator('..').locator(':scope > summary').click()
  await expect(page.getByTestId('cash-detail-retention')).toBeVisible({ timeout: 15_000 })
  await expect(page.getByTestId('cash-family-marks-availability')).toContainText('沒有符合規則的已驗證估值資料。')
  await expect(page.getByTestId('cash-financial-row').first()).toContainText('數量: 0.100000000000')
  await expect(page.getByTestId('cash-financial-row').nth(1)).toContainText('價格: 123.450000000000')

  const firstRow = page.getByTestId('cash-financial-row').first()
  await firstRow.focus()
  await firstRow.press('Enter')
  await expect(page.getByTestId('cash-financial-selection')).toContainText('cash-order-1')
  await expect(page.getByTestId('cash-financial-selection')).toContainText('數量: 0.100000000000')
  await expect(page.getByTestId('cash-financial-selection')).toContainText('來源數值缺少換算資料，尚未換算為價格或金額。')
  await page.screenshot({
    path: test.info().outputPath('cash-detail.png'),
    fullPage: true,
  })

  await page.getByTestId('cash-detail-next').click()
  await expect(page.getByTestId('cash-financial-row').first()).toContainText('數量: 0.200000000000')
  await expect(page.getByText('cash-fill-1', { exact: true })).toHaveCount(0)
  const cursorRequest = cashRequests.find((requestUrl) => new URL(requestUrl).searchParams.get('cursor') === 'opaque-page-2')
  expect(cursorRequest).toBeTruthy()
})

test('cash summary state says detail is unavailable without implying replay', async ({ page }) => {
  await mockBacktest(page, 'summary')
  // Data assertions define readiness; fonts and chart chunks can outlive navigation.
  await page.goto('/metrics/backtests?runId=' + RUN_ID + '&backtestId=' + BACKTEST_ID, { waitUntil: 'domcontentloaded' })
  await expect(page.getByTestId('cash-detail-summary')).toContainText('這次只保存摘要，逐筆明細尚未提供。')
  await expect(page.getByTestId('cash-detail-summary')).not.toContainText('可重播')
  await expect(page.getByTestId('cash-financial-row')).toHaveCount(0)
})

test('cash ledger-only result exposes ledger detail without portfolio KPI claims', async ({ page }) => {
  await page.route('**/api/app/metrics/runs', (route) => route.fulfill({
    json: [{ run_id: RUN_ID, display_label: 'Cash ledger run', result_type: 'cash_ledger_only' }],
  }))
  await page.route('**/api/app/metrics/' + RUN_ID + '/overview', (route) => route.fulfill({
    json: {
      run_id: RUN_ID,
      result_type: 'cash_ledger_only',
      metrics_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      rows: [{ backtest_id: BACKTEST_ID, result_type: 'cash_ledger_only' }],
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID, (route) => route.fulfill({
    json: {
      contract_id: 'lo2cin4bt.cash-ledger-only-detail.v1',
      result_type: 'cash_ledger_only',
      run_id: RUN_ID,
      backtest_id: BACKTEST_ID,
      performance_claims: false,
      performance_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      strategy_summary: { display_label: 'Cash ledger candidate' },
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_financial_events?*', (route) => {
    const url = new URL(route.request().url())
    return route.fulfill({ json: fullCashPayload(url.searchParams.get('cursor')) })
  })
  const valuationRequests: string[] = []
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_valuation?*', (route) => {
    valuationRequests.push(route.request().url())
    return route.fulfill({ json: valuationPayload() })
  })

  // Data assertions define readiness; fonts and chart chunks can outlive navigation.
  await page.goto('/metrics/backtests?runId=' + RUN_ID + '&backtestId=' + BACKTEST_ID, { waitUntil: 'domcontentloaded' })
  await expect(page.getByTestId('cash-valuation-no-performance')).toBeVisible()
  await page.getByTestId('cash-detail-retention').locator('..').locator(':scope > summary').click()
  await expect(page.getByTestId('cash-detail-retention')).toBeVisible()
  const valuationSection = page.locator('section[data-screenshot-section="cash_valuation"]')
  await expect(valuationSection).toBeVisible()
  await page.getByTestId('cash-valuation-original').locator(':scope > summary').click()
  await expect(page.getByTestId('cash-valuation-final-nav')).toBeVisible()
  await expect(page.getByTestId('cash-valuation-final-nav')).toContainText('1024690000000')
  await expect(page.getByTestId('cash-valuation-row')).toHaveCount(2)
  await expect(page.getByTestId('cash-valuation-row').first()).toBeVisible()
  await expect(page.getByTestId('cash-valuation-no-performance')).toContainText('尚無已核驗績效；此處保留帳戶淨值紀錄。')
  await expect(page.getByTestId('cash-family-orders')).not.toContainText('valuation-mark-0')
  await expect(page.getByTestId('cash-family-fills')).not.toContainText('valuation-mark-0')
  await expect(page.locator('.snapshot-hero-shell')).toHaveCount(0)
  const sources = page.getByTestId('result-advanced-sources')
  await sources.locator(':scope > summary').click()
  const valuationSource = sources.getByTestId('result-source').filter({
    has: page.locator('summary', { hasText: '原始帳本與估值來源' }),
  })
  await valuationSource.locator(':scope > summary').click()
  await expect(valuationSource.locator('pre')).toBeVisible()
  await expect(valuationSource.locator('pre')).toContainText('"valuation_model_id": "sealed_raw_bar_close_r1"')
  const valuationUrl = new URL(valuationRequests[0])
  expect(valuationUrl.pathname).toContain('/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_valuation')
  expect(valuationUrl.searchParams.get('page_size')).toBe('50')
})

test('cash valuation unavailable keeps prefix rows and hides final NAV', async ({ page }) => {
  await page.route('**/api/app/metrics/runs', (route) => route.fulfill({
    json: [{ run_id: RUN_ID, display_label: 'Cash ledger run', result_type: 'cash_ledger_only' }],
  }))
  await page.route('**/api/app/metrics/' + RUN_ID + '/overview', (route) => route.fulfill({
    json: {
      run_id: RUN_ID,
      result_type: 'cash_ledger_only',
      metrics_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      rows: [{ backtest_id: BACKTEST_ID, result_type: 'cash_ledger_only' }],
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID, (route) => route.fulfill({
    json: {
      contract_id: 'lo2cin4bt.cash-ledger-only-detail.v1',
      result_type: 'cash_ledger_only',
      run_id: RUN_ID,
      backtest_id: BACKTEST_ID,
      performance_claims: false,
      performance_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      strategy_summary: { display_label: 'Cash ledger candidate' },
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_financial_events?*', (route) =>
    route.fulfill({ json: fullCashPayload(null) }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_valuation?*', (route) =>
    route.fulfill({ json: valuationPayload('unavailable') }))

  // Data assertions define readiness; fonts and chart chunks can outlive navigation.
  await page.goto('/metrics/backtests?runId=' + RUN_ID + '&backtestId=' + BACKTEST_ID, { waitUntil: 'domcontentloaded' })
  await expect(page.getByTestId('cash-valuation-unavailable')).toContainText('required_mark_unavailable')
  await expect(page.getByTestId('cash-valuation-error')).toHaveCount(0)
  await page.getByTestId('cash-valuation-original').locator(':scope > summary').click()
  await expect(page.getByTestId('cash-valuation-row').first()).toBeVisible()
  await expect(page.getByTestId('cash-valuation-final-nav')).toHaveCount(0)
  await expect(page.getByTestId('cash-valuation-row')).toHaveCount(2)
  await expect(page.getByTestId('cash-valuation-no-performance')).toContainText('尚無已核驗績效；此處保留帳戶淨值紀錄。')
  await expect(page.getByTestId('cash-valuation-row').first()).toContainText('1024690000000')
})

test('cash valuation request failure is distinct from unavailable data', async ({ page }) => {
  await page.route('**/api/app/metrics/runs', (route) => route.fulfill({
    json: [{ run_id: RUN_ID, display_label: 'Cash ledger run', result_type: 'cash_ledger_only' }],
  }))
  await page.route('**/api/app/metrics/' + RUN_ID + '/overview', (route) => route.fulfill({
    json: {
      run_id: RUN_ID,
      result_type: 'cash_ledger_only',
      metrics_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      rows: [{ backtest_id: BACKTEST_ID, result_type: 'cash_ledger_only' }],
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID, (route) => route.fulfill({
    json: {
      contract_id: 'lo2cin4bt.cash-ledger-only-detail.v1',
      result_type: 'cash_ledger_only',
      run_id: RUN_ID,
      backtest_id: BACKTEST_ID,
      performance_claims: false,
      performance_status: { status: 'unavailable', reason: 'cash_ledger_only_no_performance' },
      strategy_summary: { display_label: 'Cash ledger candidate' },
    },
  }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_financial_events?*', (route) =>
    route.fulfill({ json: fullCashPayload(null) }))
  await page.route('**/api/app/backtests/' + RUN_ID + '/' + BACKTEST_ID + '/sections/cash_valuation?*', (route) =>
    route.abort())

  // Data assertions define readiness; fonts and chart chunks can outlive navigation.
  await page.goto('/metrics/backtests?runId=' + RUN_ID + '&backtestId=' + BACKTEST_ID, { waitUntil: 'domcontentloaded' })
  await expect(page.getByTestId('cash-valuation-error')).toBeVisible()
  await expect(page.getByTestId('cash-valuation-unavailable')).toHaveCount(0)
  await expect(page.getByTestId('cash-valuation-final-nav')).toHaveCount(0)
})

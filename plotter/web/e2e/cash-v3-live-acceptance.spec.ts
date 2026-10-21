import { expect, test } from '@playwright/test'

const HISTORICAL_NO_ORDER_ID_RUN_ID = '20260926_018e1379ff4c'
const RUN_ID = process.env.LO2CIN4BT_CASH_RUN_ID?.trim() || '20260926_140fbce99a86'
const CANDIDATE_ID = 'cash_v3_ordinary_request_atoms_probe:single_backtest:fixed'
const INVALID_RUN_ID = 'missing-cash-v3-run'

function matchesDetailResponse(response: { url(): string }): boolean {
  const url = new URL(response.url())
  return decodeURIComponent(url.pathname) === `/api/app/backtests/${RUN_ID}/${CANDIDATE_ID}`
}

function sectionResponse(response: { url(): string }, section: string): boolean {
  const url = new URL(response.url())
  return url.pathname.endsWith('/sections/' + section)
    && url.pathname.includes('/api/app/backtests/' + RUN_ID + '/')
}

test('real cash v3 run shows every accepted order, fill, mark, and NAV point', async ({ page }, testInfo) => {
  const pageErrors: string[] = []
  page.on('pageerror', (error) => pageErrors.push(error.message))

  const detailResponsePromise = page.waitForResponse(matchesDetailResponse)
  const financialResponsePromise = page.waitForResponse((response) =>
    sectionResponse(response, 'cash_financial_events'))
  const valuationResponsePromise = page.waitForResponse((response) =>
    sectionResponse(response, 'cash_valuation'))
  await page.goto(`/metrics/backtests?runId=${RUN_ID}&backtestId=${encodeURIComponent(CANDIDATE_ID)}`)
  const detailResponse = await detailResponsePromise
  expect(detailResponse.status()).toBe(200)

  const detail = await detailResponse.json()
  expect(detail.run_id).toBe(RUN_ID)
  expect(detail.backtest_id).toBe(CANDIDATE_ID)
  expect(detail.result_type).toBe('cash_ledger_only')
  expect(detail.performance_claims).toBe(false)
  expect(detail.performance_status.status).toBe('unavailable')

  const [financialResponse, valuationResponse] = await Promise.all([
    financialResponsePromise,
    valuationResponsePromise,
  ])
  expect(financialResponse.status()).toBe(200)
  expect(valuationResponse.status()).toBe(200)

  const financial = await financialResponse.json()
  const valuation = await valuationResponse.json()
  expect(financial.run_id).toBe(RUN_ID)
  expect(financial.candidate_id).toBe(CANDIDATE_ID)
  expect(financial.detail_availability).toBe('full')
  expect(financial.retention.event_count).toBe('7')
  expect(financial.retention.artifact.row_count).toBe(7)
  expect(financial.family_availability.orders.count).toBe('1')
  expect(financial.family_availability.fills.count).toBe('1')
  expect(financial.family_availability.marks.count).toBe('5')
  expect(financial.rows.orders).toHaveLength(1)
  expect(financial.rows.fills).toHaveLength(1)
  expect(financial.rows.marks).toHaveLength(5)

  const order = financial.rows.orders[0]
  const fill = financial.rows.fills[0]
  const marks = financial.rows.marks
  expect(order.event_kind).toBe('accepted_order')
  expect(order.stable_event_id).toContain('::cash-entry::submit')
  expect(fill.event_kind).toBe('fill')
  if (RUN_ID === HISTORICAL_NO_ORDER_ID_RUN_ID) {
    // Historical run predates Rust AcceptedOrder.order_id emission.
    expect(order.order_id ?? '').toBe('')
    expect(fill.order_id ?? '').toBe('')
  } else {
    expect(typeof order.order_id).toBe('string')
    expect(order.order_id).not.toBe('')
    expect(fill.order_id).toBe(order.order_id)
  }
  expect(marks.every((row: { event_kind: string }) => row.event_kind === 'mark')).toBe(true)
  expect([order, fill, ...marks]
    .map((row: { event_order: number }) => row.event_order)
    .sort((left: number, right: number) => left - right))
    .toEqual([1, 2, 3, 4, 5, 6, 7])
  expect(new Set([
    order.stable_event_id,
    fill.stable_event_id,
    ...marks.map((row: { stable_event_id: string }) => row.stable_event_id),
  ]).size).toBe(7)

  expect(valuation.run_id).toBe(RUN_ID)
  expect(valuation.candidate_id).toBe(CANDIDATE_ID)
  expect(valuation.status).toBe('available')
  expect(valuation.series_complete).toBe(true)
  expect(valuation.expected_mark_count).toBe('5')
  expect(valuation.observed_mark_count).toBe('5')
  expect(valuation.rows).toHaveLength(5)
  expect(valuation.rows.map((row: { stable_mark_event_id: string }) => row.stable_mark_event_id).sort())
    .toEqual(marks.map((row: { stable_event_id: string }) => row.stable_event_id).sort())
  expect(valuation.rows.map((row: { nav_atoms: string }) => row.nav_atoms))
    .toEqual(['1000494', '1015847', '1015691', '1008450', '1007631'])
  expect(valuation.final_nav_atoms).toBe('1007631')
  expect(valuation.rows.at(-1).nav_atoms).toBe(valuation.final_nav_atoms)
  expect(valuation.terminal_position_open).toBe(true)
  expect(valuation.terminal_liquidation).toBe(false)
  expect(valuation.performance_claims).toBe(false)
  expect(valuation.total_return_status).toBe('unavailable')

  await expect(page.getByTestId('cash-ledger-only-result')).toBeVisible()
  await expect(page.getByTestId('cash-ledger-only-result')).toContainText(/NAV.*估值|valuation/)
  await expect(page.getByTestId('cash-ledger-only-result')).toContainText(/沒有績效指標|performance metrics are unavailable/i)
  await expect(page.getByTestId('cash-valuation-no-performance')).toContainText(/沒有總報酬|no total-return/i)
  await expect(page.getByTestId('cash-valuation-terminal-position')).toContainText(/仍有持倉|open/i)
  await expect(page.locator('.snapshot-hero-shell')).toHaveCount(0)

  const familyRows = {
    orders: page.getByTestId('cash-family-orders').getByTestId('cash-financial-row'),
    fills: page.getByTestId('cash-family-fills').getByTestId('cash-financial-row'),
    marks: page.getByTestId('cash-family-marks').getByTestId('cash-financial-row'),
  }
  await expect(familyRows.orders).toHaveCount(1)
  await expect(familyRows.fills).toHaveCount(1)
  await expect(familyRows.marks).toHaveCount(5)
  await expect(familyRows.orders.first()).toContainText(order.stable_event_id)
  await expect(familyRows.fills.first()).toContainText(fill.stable_event_id)
  await expect(familyRows.marks.first()).toContainText(marks[0].stable_event_id)
  const selectedFinancialRecord = page.getByTestId('cash-financial-selection')
  await familyRows.orders.first().click()
  if (RUN_ID === HISTORICAL_NO_ORDER_ID_RUN_ID) {
    await expect(selectedFinancialRecord).toContainText(/order_id:\s*(未提供|not provided)/i)
  } else {
    await expect(selectedFinancialRecord).toContainText('order_id:')
    await expect(selectedFinancialRecord).toContainText(order.order_id)
  }
  await familyRows.fills.first().click()
  if (RUN_ID === HISTORICAL_NO_ORDER_ID_RUN_ID) {
    await expect(selectedFinancialRecord).toContainText(/order_id:\s*(未提供|not provided)/i)
  } else {
    await expect(selectedFinancialRecord).toContainText('order_id:')
    await expect(selectedFinancialRecord).toContainText(fill.order_id)
  }
  await expect(page.locator('section[data-screenshot-section="cash_valuation"]'))
    .toContainText(/估值 mark 不代表委託或成交|mark is not an order or fill/i)

  for (const row of [order, fill, ...marks]) {
    const rowId = row.stable_event_id
    const family = row.event_kind === 'accepted_order'
      ? familyRows.orders
      : row.event_kind === 'fill'
        ? familyRows.fills
        : familyRows.marks
    const renderedRow = family.filter({ hasText: rowId })
    await expect(renderedRow).toHaveCount(1)
    for (const [key, value] of Object.entries(row)) {
      if ((key.endsWith('_atoms') || key.endsWith('_decimal')) && value !== null) {
        await expect(renderedRow).toContainText(String(value))
      }
    }
  }

  await expect(page.getByTestId('cash-valuation-row')).toHaveCount(5)
  for (const row of valuation.rows) {
    const renderedRow = page.getByTestId('cash-valuation-row').filter({ hasText: row.stable_mark_event_id })
    await expect(renderedRow).toHaveCount(1)
    await expect(renderedRow).toContainText(row.nav_atoms)
  }
  await expect(page.getByTestId('cash-valuation-final-nav')).toContainText('1007631')
  expect(pageErrors).toEqual([])
  await page.screenshot({ path: testInfo.outputPath('cash-v3-ledger-nav.png'), fullPage: true })
})

test('real app shows an error for an unknown run without loading another result', async ({ page }, testInfo) => {
  const pageErrors: string[] = []
  page.on('pageerror', (error) => pageErrors.push(error.message))

  await page.goto(`/metrics/backtests?runId=${INVALID_RUN_ID}&backtestId=${encodeURIComponent(CANDIDATE_ID)}`)
  const error = page.locator('.page-error')
  await expect(error).toBeVisible()
  await expect(error).toContainText(/無法載入回測詳細資料|unable to load backtest detail/i)
  await expect(page.getByTestId('cash-ledger-only-result')).toHaveCount(0)
  await expect(page.getByTestId('cash-valuation-row')).toHaveCount(0)
  await expect(page.getByText('未提供', { exact: true }).first()).toBeVisible()
  expect(pageErrors).toEqual([])
  await page.screenshot({ path: testInfo.outputPath('cash-v3-invalid-run.png'), fullPage: true })
})

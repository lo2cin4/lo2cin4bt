import { expect, test } from '@playwright/test'

// Local acceptance of an actual yfinance/App result; no request interception.
const run = '20260928_0868e844b73b'
const candidate = 'cash_v3_ordinary_request_atoms_probe:single_backtest:fixed'

test('real cash entry and exit agree with committed ledger and displayed PnL', async ({ page }, testInfo) => {
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  const prefix = `/api/app/backtests/${run}/${candidate}`
  const financialResponse = page.waitForResponse(response =>
    decodeURIComponent(new URL(response.url()).pathname) === prefix + '/sections/cash_financial_events')
  const valuationResponse = page.waitForResponse(response =>
    decodeURIComponent(new URL(response.url()).pathname) === prefix + '/sections/cash_valuation')
  await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate)}`)
  const [financeReply, valuationReply] = await Promise.all([financialResponse, valuationResponse])
  expect(financeReply.status()).toBe(200)
  expect(valuationReply.status()).toBe(200)
  const finance = await financeReply.json()
  const valuation = await valuationReply.json()
  expect(finance.rows.fills.map((row: { side: string }) => row.side)).toEqual(['Buy', 'Sell'])
  expect(finance.rows.fills.map((row: { quantity_decimal: string }) => row.quantity_decimal)).toEqual(['12', '12'])
  expect(finance.rows.fills.map((row: { price_decimal: string }) => row.price_decimal)).toEqual(['77279', '76407'])
  for (const fill of finance.rows.fills) {
    const order = finance.rows.orders.find((row: { order_id: string }) => row.order_id === fill.order_id)
    expect(order).toBeTruthy()
    expect(BigInt(order.effective_time_decimal)).toBeLessThan(BigInt(fill.effective_time_decimal))
  }
  expect(valuation.rows.map((row: { position_quantity_atoms: string }) => row.position_quantity_atoms)).toEqual(['0', '12', '0'])
  expect(valuation.final_nav_atoms).toBe('989536')
  expect(valuation.realized_pnl_atoms).toBe('-10464')
  expect(valuation.terminal_position_open).toBe(false)
  const last = valuation.rows[2]
  expect([last.position_basis_atoms, last.entry_fee_pool_atoms, last.market_value_atoms]).toEqual(['0', '0', '0'])
  const sides = page.getByTestId('cash-family-fills').getByTestId('cash-order-side')
  await expect(sides).toHaveCount(2)
  await expect(sides.nth(0)).toHaveText(/買入|Buy/)
  await expect(sides.nth(1)).toHaveText(/賣出|Sell/)
  await expect(page.getByTestId('cash-realized-pnl')).toContainText('-10464')
  await expect(page.getByTestId('cash-valuation-row')).toHaveCount(3)
  await expect(page.getByTestId('cash-valuation-error')).toHaveCount(0)
  await page.screenshot({ path: testInfo.outputPath('closed-cycle.png'), fullPage: true })
  expect(errors).toEqual([])
})

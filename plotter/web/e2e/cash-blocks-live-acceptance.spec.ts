import { expect, test } from '@playwright/test'

// Actual config-only App runs against yfinance. No mocked HTTP responses.
const cases = [
  { kind: 'sma', run: '20260928_0cbe6be57903', fills: ['Buy', 'Sell'], nav: '989536', rows: 3 },
  { kind: 'ema', run: '20260928_2079f7da3800', fills: ['Buy', 'Sell'], nav: '989536', rows: 3 },
  { kind: 'spread', run: '20260928_f6e2f89c37ae', fills: ['Buy'], nav: '1003341', rows: 4 },
]

for (const sample of cases) {
  test(`config-only ${sample.kind} blocks expose actual cash results`, async ({ page }, testInfo) => {
    const errors: string[] = []
    page.on('pageerror', error => errors.push(error.message))
    const candidate = `cash_blocks_${sample.kind}:single_backtest:fixed`
    const prefix = `/api/app/backtests/${sample.run}/${candidate}/sections/`
    const financialReply = page.waitForResponse(response =>
      decodeURIComponent(new URL(response.url()).pathname) === prefix + 'cash_financial_events')
    const valuationReply = page.waitForResponse(response =>
      decodeURIComponent(new URL(response.url()).pathname) === prefix + 'cash_valuation')
    await page.goto(`/metrics/backtests?runId=${sample.run}&backtestId=${encodeURIComponent(candidate)}`)
    const [f, v] = await Promise.all([financialReply, valuationReply])
    expect(f.status()).toBe(200)
    expect(v.status()).toBe(200)
    const finance = await f.json()
    const valuation = await v.json()
    expect(finance.rows.fills.map((row: { side: string }) => row.side)).toEqual(sample.fills)
    expect(valuation.final_nav_atoms).toBe(sample.nav)
    expect(valuation.rows).toHaveLength(sample.rows)
    await expect(page.getByTestId('cash-family-fills').getByTestId('cash-order-side')).toHaveCount(sample.fills.length)
    await expect(page.getByTestId('cash-valuation-error')).toHaveCount(0)
    await page.screenshot({ path: testInfo.outputPath(`${sample.kind}.png`), fullPage: true })
    expect(errors).toEqual([])
  })
}

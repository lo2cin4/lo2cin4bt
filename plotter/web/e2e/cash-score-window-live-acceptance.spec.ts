import { expect, test } from '@playwright/test'

const candidate = 'cash_v3_ordinary_request_atoms_probe:single_backtest:fixed'
// These are actual yfinance/App runs, never intercepted or fulfilled by test routes.
const cases = [
  { mode: 'prehistory', run: '20260927_e66dbb6336dc', nav: '993268', events: '5', fills: 1 },
  { mode: 'cold_start', run: '20260927_199669d1cb0a', nav: '1000000', events: '0', fills: 0 },
]

for (const sample of cases) {
  test(`real SMA3 ${sample.mode} preserves scoring NAV and financial state`, async ({ page }, testInfo) => {
    const errors: string[] = []
    page.on('pageerror', error => errors.push(error.message))
    const prefix = `/api/app/backtests/${sample.run}/${candidate}`
    const responseFor = (suffix: string) => page.waitForResponse(response =>
      decodeURIComponent(new URL(response.url()).pathname) === prefix + suffix)
    const details = responseFor('')
    const finances = responseFor('/sections/cash_financial_events')
    const valuations = responseFor('/sections/cash_valuation')
    await page.goto(`/metrics/backtests?runId=${sample.run}&backtestId=${encodeURIComponent(candidate)}`)
    const replies = await Promise.all([details, finances, valuations])
    for (const reply of replies) expect(reply.status()).toBe(200)
    const [detail, finance, valuation] = await Promise.all(replies.map(reply => reply.json()))
    expect(detail.performance_claims).toBe(false)
    expect(finance.retention.event_count).toBe(sample.events)
    expect(finance.rows.fills).toHaveLength(sample.fills)
    expect(valuation.window_start).toBe('2026-09-22')
    expect(valuation.window_end).toBe('2026-09-24')
    expect(valuation.rows).toHaveLength(3)
    expect(valuation.final_nav_atoms).toBe(sample.nav)
    expect(valuation.rows.map((row: { event_time_ns: string }) =>
      new Date(Number(BigInt(row.event_time_ns) / 1000000n)).toISOString().slice(0, 10)))
      .toEqual(['2026-09-22', '2026-09-23', '2026-09-24'])
    if (sample.fills === 0) {
      expect(finance.status).toBe('no_trade')
      expect(finance.retention.artifact.sha256).toBeNull()
      expect(valuation.rows.every((row: { position_quantity_atoms: string; nav_atoms: string }) =>
        row.position_quantity_atoms === '0' && row.nav_atoms === '1000000')).toBe(true)
      await expect(page.getByTestId('cash-family-orders-availability')).toContainText(
        /No entry signal|沒有入場訊號/)
    } else {
      expect(valuation.rows[0].position_quantity_atoms).toBe('0')
      expect(valuation.rows[1].position_quantity_atoms).toBe('12')
      expect(finance.rows.orders[0].order_id).toBe(finance.rows.fills[0].order_id)
    }
    await expect(page.getByTestId('cash-valuation-row')).toHaveCount(3)
    const firstRow = page.getByTestId('cash-valuation-row').first()
    await expect(firstRow.locator('td').nth(0)).toHaveText('2026-09-22')
    await expect(firstRow.locator('td').nth(3)).toHaveText('1000000')
    await firstRow.locator('summary').click()
    await expect(firstRow.locator('details')).toContainText(valuation.rows[0].stable_mark_event_id)
    await firstRow.locator('summary').click()
    await expect(page.getByTestId('cash-valuation-error')).toHaveCount(0)
    await page.screenshot({ path: testInfo.outputPath(`${sample.mode}.png`), fullPage: true })
    expect(errors).toEqual([])
  })
}

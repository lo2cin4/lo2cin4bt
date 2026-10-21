import { expect, test } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

for (const mode of ['actual-native', 'zero-display-fixture'] as const) {
test(`served metrics view preserves the native HTTP curve: ${mode}`, async ({ page }, testInfo) => {
  const evidence = process.env.LO2CIN4BT_PERPETUAL_METRICS_EVIDENCE
  test.skip(!evidence, 'Requires separately verified actual native HTTP evidence')
  const proof = JSON.parse(readFileSync(join(evidence!, 'acceptance.json'), 'utf8'))
  expect(proof.status).toBe('pass')
  expect(proof.original_http_routes).toBe(true)
  const overview = JSON.parse(readFileSync(join(evidence!, 'overview.json'), 'utf8'))
  const curves = JSON.parse(readFileSync(join(evidence!, 'curves.json'), 'utf8'))
  const run = overview.run_id
  if (mode === 'zero-display-fixture') {
    // Explicit display boundary fixture, never financial acceptance evidence.
    overview.rows[0].trade_count = 0
    overview.rows[0].win_rate = 0
  }
  // Isolated selector fixture only; this does not mark a registry job completed.
  await page.route('**/api/app/metrics/runs', route => route.fulfill({ json: [{ run_id: run }] }))
  await page.route('**/api/app/metrics/' + run + '/overview', route => route.fulfill({ json: overview }))
  await page.route('**/api/app/metrics/' + run + '/series?*', route => route.fulfill({ json: curves }))
  await page.goto('/metrics?runId=' + run)
  const plot = page.locator('.js-plotly-plot').first()
  await expect(plot).toBeVisible()
  await expect.poll(() => plot.evaluate((node: any) => node.data?.[0]?.y?.length)).toBe(proof.exact_native_curve_rows)
  const plotted = await plot.evaluate((node: any) => ({ x: node.data[0].x, y: node.data[0].y }))
  expect(plotted.x).toEqual(curves.series[0].x)
  expect(plotted.y).toEqual(curves.series[0].y)
  if (mode === 'actual-native') expect(overview.rows[0].trade_count).toBeNull()
  expect(overview.categories.top_3_profit_factor).toEqual([])
  await expect(page.locator('.snapshot-meta-value').filter({
    hasText: mode === 'actual-native' ? /^- \/ -$/ : /^0 \/ 0\.0%$/,
  })).toBeVisible()
  const tradeCount = page.locator('.kpi-compact-row').filter({
    has: page.locator('.kpi-compact-label').filter({ hasText: /Trade Count|交易次數/ }),
  }).locator('.kpi-compact-value')
  await expect(tradeCount).toHaveText(mode === 'actual-native' ? '-' : '0')
  await page.screenshot({ path: testInfo.outputPath('actual-perpetual-metrics.png'), fullPage: true })
})
}

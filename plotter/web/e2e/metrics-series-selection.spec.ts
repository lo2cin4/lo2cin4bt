import { expect, test } from '@playwright/test'

const RUN_ID = 'series-selection-run'
const CANDIDATE_COUNT = 12

const rows = Array.from({ length: CANDIDATE_COUNT }, (_, index) => ({
  backtest_id: `candidate-${index + 1}`,
  label: `Candidate ${index + 1}`,
  sharpe: CANDIDATE_COUNT - index,
  total_return: 0.2 - index * 0.005,
  cagr: 0.1 - index * 0.002,
  max_drawdown: -0.1,
  rebalance_count: 20 + index,
  avg_holdings: 2,
  avg_cash_weight: 0.1,
}))

test('select all confirms above ten curves and then loads every curve without a total cap', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 })
  const requestedBatches: string[][] = []

  await page.route('**/api/app/metrics/runs', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify([{ run_id: RUN_ID, display_label: 'Series selection run', status: 'completed' }]),
    })
  })
  await page.route(`**/api/app/metrics/${RUN_ID}/overview`, async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: '1.28',
        contract_id: 'lo2cin4bt-app-metrics-overview-payload-v1',
        projection_source: 'validated_json_contracts',
        run_id: RUN_ID,
        result_type: 'portfolio',
        portfolio: { runs: [] },
        strategy_summary: { display_label: 'Series selection run' },
        default_category: 'top_20_sharpe',
        available_categories: [{ id: 'top_20_sharpe', label: 'Top 20 Sharpe' }],
        rows,
        series: [],
        benchmark_series: null,
        benchmark_status: { status: 'not_configured' },
        categories: { top_20_sharpe: rows.map((row) => row.backtest_id) },
        generated_at: '2026-09-02T00:00:00Z',
        source_hashes: ['a'.repeat(64)],
        artifact_source_refs: [],
      }),
    })
  })
  await page.route(`**/api/app/metrics/${RUN_ID}/portfolio-runs/*`, async (route) => {
    const candidateId = decodeURIComponent(route.request().url().split('/').pop() || '')
    const row = rows.find((item) => item.backtest_id === candidateId) || rows[0]
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ portfolio_run: { summary: row, data_quality: {}, turnover_summary: {} } }),
    })
  })
  await page.route(`**/api/app/metrics/${RUN_ID}/series?*`, async (route) => {
    const url = new URL(route.request().url())
    const candidateIds = (url.searchParams.get('candidate_ids') || '').split(',').filter(Boolean)
    requestedBatches.push(candidateIds)
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        schema_version: 'metrics_series_payload.v1',
        contract_id: 'lo2cin4bt.metrics_series_payload.v1',
        run_id: RUN_ID,
        series: candidateIds.map((candidateId, index) => ({
          backtest_id: candidateId,
          label: candidateId,
          x: ['2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z'],
          y: [100, 101 + index],
        })),
        benchmark_series: null,
      }),
    })
  })

  await page.goto('/metrics?runId=' + RUN_ID)
  await expect(page.locator('.page-loading')).toHaveCount(0, { timeout: 15_000 })
  await expect(page.locator('tbody tr')).toHaveCount(10)
  await page.locator('.backtest-load-all-button').click()

  requestedBatches.length = 0
  await page.getByRole('button', { name: '全選', exact: true }).click()

  const confirmation = page.getByRole('dialog', { name: '確認顯示多條資金曲線' })
  await expect(confirmation).toBeVisible()
  await expect(confirmation).toContainText('12 條資金曲線')
  await confirmation.getByRole('button', { name: '取消', exact: true }).click()
  await expect(confirmation).toHaveCount(0)
  await expect(page.locator('tbody input[type="checkbox"]:checked')).toHaveCount(1)

  await page.getByRole('button', { name: '全選', exact: true }).click()
  const continueButton = confirmation.getByRole('button', { name: '繼續顯示 12 條', exact: true })
  await expect(continueButton).toHaveCSS('border-radius', '999px')
  await continueButton.click()

  await expect.poll(() => new Set(requestedBatches.flat()).size).toBe(CANDIDATE_COUNT)
  expect(requestedBatches.every((batch) => batch.length <= 8)).toBe(true)
  await expect(page.locator('tbody input[type="checkbox"]:checked')).toHaveCount(10)

  await page.getByRole('button', { name: '下一頁', exact: true }).click()
  await expect(page.locator('tbody input[type="checkbox"]:checked')).toHaveCount(2)
  const plot = page.locator('.js-plotly-plot')
  await expect.poll(async () => plot.evaluate((element: any) => element.data.length)).toBe(CANDIDATE_COUNT)

  const legendFitsAbovePlot = () => plot.evaluate(element => {
    const legend = element.querySelector('.legend')?.getBoundingClientRect()
    const title = element.querySelector('.g-xtitle text')?.getBoundingClientRect()
    const area = element.querySelector('.nsewdrag')?.getBoundingClientRect()
    const modebar = element.querySelector('.modebar')?.getBoundingClientRect()
    const frame = element.getBoundingClientRect()
    return Boolean(legend && title && area && modebar
      && legend.top >= frame.top && legend.bottom <= area.top
      && legend.right <= modebar.left
      && title.top > area.bottom && title.bottom <= frame.bottom)
  })
  const axisTitle = plot.locator('.g-xtitle text')
  const filtersFit = async () => {
    const toggle = page.locator('[aria-controls="metrics-thresholds"]')
    await toggle.click()
    const thresholds = page.locator('#metrics-thresholds')
    await expect(thresholds).toBeVisible()
    expect(await thresholds.evaluate(element => {
      const row = element.getBoundingClientRect()
      return Array.from(element.querySelectorAll('input')).every(input => {
        const bounds = input.getBoundingClientRect()
        return bounds.left >= row.left && bounds.right <= row.right + 1
      })
    })).toBe(true)
    await toggle.click()
  }
  await expect(axisTitle).toHaveText('日期')
  await expect.poll(legendFitsAbovePlot).toBe(true)
  const undockedWidth = await plot.locator('.main-svg').first().getAttribute('width')

  await page.getByRole('button', { name: /AI Copilot/ }).click()
  await expect(page.locator('.copilot-dock')).toBeVisible()
  await expect(plot.locator('.main-svg').first()).not.toHaveAttribute('width', undockedWidth!)
  await expect.poll(legendFitsAbovePlot).toBe(true)
  await filtersFit()

  await page.getByRole('button', { name: 'EN', exact: true }).click()
  await expect(axisTitle).toHaveText('Date')
  await page.setViewportSize({ width: 1120, height: 900 })
  await expect.poll(() => plot.locator('.legend .traces').evaluateAll(items =>
    new Set(items.map(item => item.getBoundingClientRect().top)).size,
  )).toBeGreaterThan(1)
  await expect.poll(legendFitsAbovePlot).toBe(true)
  await filtersFit()
})

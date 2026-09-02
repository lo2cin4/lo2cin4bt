import { expect, test } from '@playwright/test'

test('real completed WFA results load in the production page', async ({ page }) => {
  const ids = (process.env.LO2CIN4BT_ACCEPTANCE_WFA_RUNS || '').split(',').filter(Boolean)
  test.skip(!ids.length, 'Supply completed app-managed run IDs for live acceptance.')
  test.setTimeout(60_000)
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  for (const id of ids) {
    const reply = page.waitForResponse((response) => response.url().endsWith(`/api/app/wfa/${id}/dashboard`))
    await page.goto(`/wfa?runId=${id}`)
    const response = await reply
    expect(response.status()).toBe(200)
    expect((await response.json()).rows.length).toBeGreaterThan(0)
    await expect(page.locator('.page-loading')).toHaveCount(0)
    await expect(page.locator('.page-error')).toHaveCount(0)
    await expect(page.locator('tbody tr').first()).toBeVisible()
  }
  expect(errors).toEqual([])
})

test('indexed detail restores all portfolio sections and keeps the last event pageable', async ({ page, request }) => {
  const run = process.env.LO2CIN4BT_ACCEPTANCE_DETAIL_RUN
  const candidate = process.env.LO2CIN4BT_ACCEPTANCE_DETAIL_CANDIDATE
  test.skip(!run || !candidate || process.env.LO2CIN4BT_ACCEPTANCE_INDEXED_DETAIL !== '1', 'Opt in with a saved indexed result.')
  test.setTimeout(60_000)
  const endpoint = `/api/app/backtests/${run}/${encodeURIComponent(candidate!)}`
  const response = await request.get(endpoint)
  expect(response.status()).toBe(200)
  const data = await response.json()
  expect(data.projection_revision).toBe('indexed_detail.v1')
  for (const metric of ['avg_holdings', 'win_rate', 'profit_factor', 'average_win', 'average_loss']) {
    expect(Number.isFinite(data.metrics_matrix[metric])).toBeTruthy()
  }
  expect(data.metrics_matrix.max_drawdown_duration_days).toBeLessThanOrEqual(30)
  expect(data.asset_contribution_rows.length).toBeGreaterThan(0)
  expect(data.allocation_timeline.source_row_count).toBe(2409)
  expect(data.allocation_timeline.rows.at(-1).time).toBe(data.allocation_timeline.source_end)
  for (const section of ['holding_rows', 'rebalance_rows', 'allocation_change_rows']) {
    expect(data.data_delivery.sections[section].total_rows).toBe(2409)
    expect(data[section].length).toBeLessThanOrEqual(50)
    const reply = await request.get(`${endpoint}/sections/${section}?page=49&page_size=50`)
    expect(reply.status()).toBe(200)
    const last = await reply.json()
    expect(last.pagination.total_rows).toBe(2409)
    expect(last.rows.length).toBe(9)
    expect(last.rows.at(-1).time).toBe(data.allocation_timeline.source_end)
  }
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate!)}`)
  const context = page.locator('[data-screenshot-section="portfolio_context"]')
  await expect(context).toBeVisible()
  await expect(context).not.toContainText('n/a')
  await expect(context).toContainText('報酬品質（組合區段）')
  const contribution = page.locator('[data-screenshot-section="asset_contribution"]')
  await contribution.scrollIntoViewIfNeeded()
  await expect(contribution).toContainText('BTCUSDT')
  const events = page.locator('[data-screenshot-section="effective_rebalance"]')
  await events.scrollIntoViewIfNeeded()
  await expect(events.locator('tbody tr')).toHaveCount(10)
  await events.getByRole('button', { name: '下一頁', exact: true }).click()
  await expect(events.locator('.pagination-row')).toContainText('2 / 241')
  await expect(events.locator('tbody tr')).toHaveCount(10)
  expect(errors).toEqual([])
})

test('real selected candidate keeps original panels without the extra detail section', async ({ page }) => {
  const run = process.env.LO2CIN4BT_ACCEPTANCE_DETAIL_RUN
  const candidate = process.env.LO2CIN4BT_ACCEPTANCE_DETAIL_CANDIDATE
  test.skip(!run || !candidate, 'Supply a completed candidate for live acceptance.')
  test.setTimeout(60_000)
  await page.setViewportSize({ width: 1600, height: 1000 })
  const errors: string[] = []
  page.on('pageerror', (error) => errors.push(error.message))
  await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate!)}`)
  await expect(page.locator('[data-screenshot-section="portfolio_context"] .section-title')).toHaveText('投資組合背景資料')
  await expect(page.locator('[data-screenshot-section="asset_contribution"] .section-title')).toHaveText('資產貢獻')
  await expect(page.getByTestId('detail-records')).toHaveCount(0)
  await expect(page.locator('.section-title').filter({ hasText: /^詳細資料$/ })).toHaveCount(0)
  await expect(page.locator('.page-error')).toHaveCount(0)
  expect(errors).toEqual([])
})

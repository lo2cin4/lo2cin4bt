import { expect, test } from '@playwright/test'

test('actual Summary replays through the shared queue and native detail UI', async ({ page }, testInfo) => {
  const run = process.env.LO2CIN4BT_SUMMARY_UI_RUN
  test.skip(!run, 'Requires an owned completed actual App Summary run')
  test.setTimeout(180_000)
  const candidate = 'v230_actual_ioc_matrix:parameter_matrix:period_2'
  const endpoint = `/api/app/backtests/${run}/${encodeURIComponent(candidate)}`
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  const before = await page.request.get(endpoint)
  expect(before.ok()).toBe(true)
  const summary = await before.json()
  const alreadyReplayed = process.env.LO2CIN4BT_SUMMARY_UI_RESUME === '1'
  if (!alreadyReplayed) expect(summary.result_materialization).toBe('summary_only')
  expect(summary.summary.display_timing.first_ready_timestamp).toBeTruthy()
  await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate)}`)
  if (!alreadyReplayed) {
  await expect(page.getByTestId('selected-replay-control')).toBeVisible()
  await expect(page.getByTestId('perpetual-timing')).toContainText(summary.summary.display_timing.first_ready_timestamp)
  await page.screenshot({ path: testInfo.outputPath('actual-summary-ready.png'), fullPage: true })
  await page.getByTestId('selected-replay-control').getByRole('button').first().click()
  await expect.poll(async () => {
    const response = await page.request.get(`/api/app/runs/${run}/candidates/${encodeURIComponent(candidate)}/selected-replay`)
    return (await response.json()).batch_id
  }).toBeTruthy()
  const activeReply = await page.request.get(`/api/app/runs/${run}/candidates/${encodeURIComponent(candidate)}/selected-replay`)
  const active = await activeReply.json()
  await page.reload()
  await expect(page.getByTestId('selected-replay-control')).toBeVisible()
  const refreshed = await page.request.get(`/api/app/runs/${run}/candidates/${encodeURIComponent(candidate)}/selected-replay`)
  expect((await refreshed.json()).batch_id).toBe(active.batch_id)
  }
  await expect(page.getByTestId('perpetual-result')).toBeVisible({ timeout: 120_000 })
  const detail = await (await page.request.get(endpoint)).json()
  expect(detail.summary).toEqual(summary.summary)
  const fills = await (await page.request.get(endpoint + '/sections/perpetual_fills?page_size=50')).json()
  expect(fills.pagination.row_count).toBeGreaterThan(50)
  const gathered = [...fills.rows.map((row: any) => row.fill_id)]
  let cursor = fills.pagination.next_cursor
  while (cursor) {
    const next = await (await page.request.get(endpoint + '/sections/perpetual_fills?page_size=50&cursor=' + encodeURIComponent(cursor))).json()
    gathered.push(...next.rows.map((row: any) => row.fill_id))
    cursor = next.pagination.next_cursor
  }
  expect(gathered.length).toBe(fills.pagination.row_count)
  expect(new Set(gathered).size).toBe(fills.pagination.row_count)
  await expect(page.getByTestId('perpetual-row')).toHaveCount(50)
  await page.getByTestId('perpetual-row').first().click()
  const first = JSON.parse(await page.getByTestId('perpetual-selection').innerText())
  expect(first.fill_id).toBe(fills.rows[0].fill_id)
  await page.locator('.scatterlayer .point').first().click({ force: true })
  expect(JSON.parse(await page.getByTestId('perpetual-selection').innerText()).fill_id).toBe(first.fill_id)
  await page.getByTestId('perpetual-next').click()
  await expect.poll(async () => page.getByTestId('perpetual-row').count()).toBe(Math.min(50, fills.pagination.row_count - 50))
  const orders = await (await page.request.get(endpoint + '/sections/perpetual_orders?page_size=200')).json()
  expect(orders.rows.some((row: any) => BigInt(row.filled_quantity_atoms) > 0n)).toBe(true)
  await page.getByTestId('perpetual-family').selectOption('perpetual_orders')
  await expect(page.getByTestId('perpetual-row').first()).toContainText(orders.rows[0].order_id)
  await page.getByTestId('perpetual-family').selectOption('perpetual_trade_cycles')
  const cycles = await (await page.request.get(endpoint + '/sections/perpetual_trade_cycles?page_size=200')).json()
  expect(cycles.rows.some((row: any) => row.completed === false && row.exit_time_ns === null)).toBe(true)
  await expect(page.getByTestId('perpetual-row').first()).toContainText(cycles.rows[0].instrument)
  await page.getByTestId('perpetual-row').first().click()
  await page.getByRole('button', { name: /此週期所有成交|all fills in this cycle/ }).click()
  await expect.poll(async () => page.getByTestId('perpetual-family').inputValue()).toBe('perpetual_fills')
  await page.screenshot({ path: testInfo.outputPath('actual-native-cycle-drilldown.png'), fullPage: true })
  expect(errors).toEqual([])
  await testInfo.attach('actual-native-api-proof', { body: JSON.stringify({ run, candidate, before: summary, after: detail, fills, orders, cycles }), contentType: 'application/json' })
})


test('actual WFA unselected train Summary opens and replays through the public UI', async ({ page }, testInfo) => {
  const run = process.env.LO2CIN4BT_WFA_UI_RUN
  test.skip(!run, 'Requires the completed owned actual WFA run')
  test.setTimeout(180_000)
  const dashboard = await (await page.request.get(`/api/app/wfa/${run}/dashboard`)).json()
  const candidate = dashboard.diagnostic_rows.find((row: any) => row.linked_backtest_id.endsWith('period_2'))
  expect(dashboard.diagnostic_rows).toHaveLength(2)
  const endpoint = `/api/app/backtests/${candidate.linked_backtest_run_id}/${encodeURIComponent(candidate.linked_backtest_id)}`
  const before = await (await page.request.get(endpoint)).json()
  expect(before.result_materialization).toBe('summary_only')
  await page.goto(`/wfa?runId=${run}`)
  await page.locator('details.diagnostic-details summary').click()
  await expect(page.locator('details.diagnostic-details').getByRole('link')).toHaveCount(2)
  await page.locator('details.diagnostic-details').getByRole('link').first().click()
  await expect(page.getByTestId('selected-replay-control')).toBeVisible()
  await page.screenshot({path: testInfo.outputPath('actual-wfa-train-summary.png'), fullPage:true})
  await page.getByTestId('selected-replay-control').getByRole('button').first().click()
  await expect(page.getByTestId('perpetual-result')).toBeVisible({timeout:120_000})
  const after = await (await page.request.get(endpoint)).json()
  expect(after.summary).toEqual(before.summary)
  await page.screenshot({path:testInfo.outputPath('actual-wfa-train-full.png'), fullPage:true})
  await testInfo.attach('actual-train-replay-proof',{body:JSON.stringify({run,candidate,before,after}),contentType:'application/json'})
})


test('controlled cash partial fill reads original native order and cycle records in UI', async ({ page }, testInfo) => {
  test.skip(process.env.LO2CIN4BT_CASH_UI !== '1', 'Requires owned native controlled cash fixture')
  const candidate='cash_v3_cold_start_window_test:single_backtest:fixed'
  const endpoint='/api/app/backtests/partial/'+encodeURIComponent(candidate)
  const orders=await (await page.request.get(endpoint+'/sections/cash_orders?page_size=50')).json()
  expect(orders.available).toBe(true)
  expect(orders.rows).toHaveLength(12)
  expect(orders.rows.some((row: any) => BigInt(row.order?.filled_quantity_atoms ?? '0') > 0n && BigInt(row.order?.canceled_quantity_atoms ?? '0') > 0n)).toBe(true)
  await page.goto('/metrics/backtests?runId=partial&backtestId='+encodeURIComponent(candidate))
  const section=page.locator('section').filter({has:page.getByText(/訂單與交易週期|Orders and trade cycles/, {exact:true})}).last()
  await expect(section.getByRole('table')).toBeVisible()
  await expect(section.getByRole('row')).toHaveCount(13)
  await section.getByRole('row').nth(1).click()
  await expect(section.locator('pre')).toContainText(orders.rows[0].event_id)
  await section.getByRole('combobox').selectOption('trade_cycles')
  await expect(section.getByRole('table')).toBeVisible()
  await page.screenshot({path:testInfo.outputPath('actual-cash-native-partial.png'),fullPage:true})
  await testInfo.attach('controlled-native-cash-api',{body:JSON.stringify(orders),contentType:'application/json'})
})

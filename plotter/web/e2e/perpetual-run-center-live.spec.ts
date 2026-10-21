import { expect, test } from '@playwright/test'
import { writeFileSync } from 'node:fs'

test('Run Center starts a fresh CONFIG job and shows its real perpetual result', async ({ page }, testInfo) => {
  const configPath=process.env.LO2CIN4BT_UI_PUBLIC_CONFIG
  test.skip(!configPath,'Requires a real provider CONFIG registered in the isolated server workspace')
  test.setTimeout(240_000)
  const catalog=await page.request.get('/api/app/run-center/configs')
  expect(catalog.ok()).toBe(true)
  const registered=(await catalog.json()).autorunner.find((row:any)=>row.value===configPath)
  expect(registered).toBeTruthy()
  await page.goto('/run-center')
  const row=page.locator('.checkbox-row').filter({hasText:'ETHUSDT | Single MA 10 Cross | Binance'})
  await expect(row).toHaveCount(1)
  await row.getByRole('checkbox').check()
  const [response]=await Promise.all([
    page.waitForResponse(response=>response.request().method()==='POST' && response.url().endsWith('/api/app/batches')),
    page.getByRole('button',{name:/執行回測批次|Run Backtest Batch/}).click(),
  ])
  expect(response.ok()).toBe(true)
  expect(response.request().postDataJSON()).toEqual({module:'autorunner',config_paths:[configPath]})
  const submitted=await response.json()
  writeFileSync(testInfo.outputPath('submitted-batch.json'),JSON.stringify(submitted,null,2))
  let batch:any
  await expect.poll(async()=>{
    const response=await page.request.get('/api/app/batches/'+submitted.batch_id)
    expect(response.ok()).toBe(true)
    batch=await response.json()
    return ['completed','partial','failed','canceled'].includes(batch.status) ? batch.status : 'running'
  },{timeout:200_000,intervals:[1000,2000,5000]}).toBe('completed')
  writeFileSync(testInfo.outputPath('completed-batch.json'),JSON.stringify(batch,null,2))
  expect(batch.jobs).toHaveLength(1)
  expect(batch.jobs[0].status).toBe('completed')
  const run=batch.jobs[0].run_id
  const overviewResponse=await page.request.get('/api/app/metrics/'+run+'/overview')
  expect(overviewResponse.ok()).toBe(true)
  const overview=await overviewResponse.json()
  expect(overview.result_type).toBe('usdt_perpetual')
  expect(overview.rows).toHaveLength(1)
  const candidate=overview.rows[0].backtest_id
  expect(candidate).toBe('ui_perpetual_single_ma:single_backtest:fixed')
  writeFileSync(testInfo.outputPath('actual-overview.json'),JSON.stringify(overview,null,2))
  await page.goto('/metrics?runId='+run)
  await expect(page.locator('.js-plotly-plot').first()).toBeVisible()
  await expect(page.locator('.metrics-strategy-summary').first()).toContainText(/手續費 10 基點|fee 10 bps/)
  await page.screenshot({path:testInfo.outputPath('fresh-run-overview.png')})
  const detailResponse=await page.request.get('/api/app/backtests/'+run+'/'+encodeURIComponent(candidate))
  expect(detailResponse.ok()).toBe(true)
  const detail=await detailResponse.json()
  expect(detail.result_type).toBe('usdt_perpetual')
  expect(detail.summary.actual_fills).toBe(24)
  writeFileSync(testInfo.outputPath('actual-detail.json'),JSON.stringify(detail,null,2))
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  await expect(page.getByTestId('perpetual-row')).toHaveCount(24)
  await page.screenshot({path:testInfo.outputPath('fresh-run-detail.png')})
})

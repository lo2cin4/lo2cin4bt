import { expect, test } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

test('real public CONFIG run renders through actual API and served build', async ({ page }, testInfo) => {
  const evidence=process.env.LO2CIN4BT_PUBLIC_RUN_EVIDENCE
  test.skip(!evidence,'Requires actual completed public CONFIG evidence and its live isolated server')
  const proof=JSON.parse(readFileSync(join(evidence!,'acceptance.json'),'utf8'))
  const wire=JSON.parse(readFileSync(join(evidence!,'http-wire.json'),'utf8'))
  expect(proof.actual_public_config_workflow).toBe(true)
  const run=proof.run_id, candidate=proof.candidate_id
  const runs=await page.request.get('/api/app/metrics/runs')
  expect(runs.ok()).toBe(true)
  expect((await runs.json()).map((item:any)=>item.run_id)).toContain(run)
  // All browser requests reach the real server. No routes are intercepted.
  await page.goto('/metrics?runId='+run)
  const plot=page.locator('.js-plotly-plot').first()
  await expect(plot).toBeVisible()
  await expect.poll(()=>plot.evaluate((node:any)=>node.data?.[0]?.y?.length)).toBe(proof.nav_rows)
  const values=await plot.evaluate((node:any)=>({x:node.data[0].x,y:node.data[0].y}))
  expect(values).toEqual({x:wire.curve.series[0].x,y:wire.curve.series[0].y})
  await expect(page.locator('.snapshot-meta-value').filter({hasText:/^- \/ -$/})).toBeVisible()
  const actualOverview=await page.request.get('/api/app/metrics/'+run+'/overview')
  expect(actualOverview.ok()).toBe(true)
  const summary=(await actualOverview.json()).strategy_summary
  expect(summary.entry_rule).toContain(' > 0: long')
  expect(summary.exit_rule).toContain('hold current filled position until target changes')
  const rules=page.locator('.metrics-strategy-summary').first()
  await expect(rules).toContainText(/做多| > 0: long/)
  await expect(rules).toContainText(/做空| < 0: short/)
  await expect(rules).toContainText(/實際已成交的持倉|hold current filled position/)
  await expect(rules).toContainText(/訊號已可用之後的首個開盤|first open strictly after decision availability/)
  await expect(rules).toContainText(/手續費 10 基點|fee 10 bps/)
  await expect(rules).toContainText(/滑價 5 基點|slippage 5 bps/)
  await page.screenshot({path:testInfo.outputPath('actual-public-overview.png'),fullPage:true})
  const url='/api/app/backtests/'+run+'/'+encodeURIComponent(candidate)
  const first=await page.request.get(url+'/sections/perpetual_fills?page_size=50')
  expect(first.ok()).toBe(true)
  const fills=(await first.json()).rows
  expect(fills).toHaveLength(proof.fill_count)
  await page.goto('/metrics/backtests?runId='+run+'&backtestId='+encodeURIComponent(candidate))
  await expect(page.getByTestId('perpetual-result')).toBeVisible()
  await expect(page.getByTestId('perpetual-row')).toHaveCount(fills.length)
  await page.getByTestId('perpetual-row').first().click()
  await expect(page.getByTestId('perpetual-selection')).toContainText(fills[0].price_atoms)
  const historyResponse=await page.request.get(url+'/sections/perpetual_account_history?page_size=50')
  const history=await historyResponse.json()
  const nextResponse=await page.request.get(url+'/sections/perpetual_account_history?page_size=50&cursor='+encodeURIComponent(history.pagination.next_cursor))
  const nextHistory=await nextResponse.json()
  await page.getByTestId('perpetual-family').selectOption('perpetual_account_history')
  await expect(page.getByTestId('perpetual-row')).toHaveCount(50)
  await page.getByTestId('perpetual-row').first().click()
  await expect(page.getByTestId('perpetual-selection')).toContainText('"journal_cursor": '+history.rows[0].journal_cursor)
  await Promise.all([
    page.waitForResponse(response=>response.url().includes('/sections/perpetual_account_history') && response.url().includes('cursor=')),
    page.getByTestId('perpetual-next').click(),
  ])
  await page.getByTestId('perpetual-row').first().click()
  await expect(page.getByTestId('perpetual-selection')).toContainText('"journal_cursor": '+nextHistory.rows[0].journal_cursor)
  await expect(page.getByTestId('perpetual-assumptions')).toBeVisible()
  await page.screenshot({path:testInfo.outputPath('actual-public-detail.png'),fullPage:true})
})

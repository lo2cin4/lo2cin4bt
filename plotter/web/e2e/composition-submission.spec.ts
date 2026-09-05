import { expect, test } from '@playwright/test'

for (const failure of ['lost response', 'malformed receipt']) {
test(`${failure} retains the same intent across retry and refresh`, async ({ page }, testInfo) => {
  const keys: string[] = []
  const bodies: string[] = []
  const identity = { run_id: 'source-a', candidate_id: 'fixed', result_hash: 'r', parameter_hash: 'p', data_version: 'v' }
  await page.route('**/api/app/compositions/catalog?**', route => route.fulfill({ json: {
    rows: route.request().url().includes('kind=results') ? [] : [{ run_id: 'source-a', label: 'Retry source', candidate_count: 1 }],
    page: 1, page_size: 10, total_rows: route.request().url().includes('kind=results') ? 0 : 1,
  } }))
  await page.route('**/api/app/compositions/sources/*/candidates?**', route => route.fulfill({ json: {
    rows: [{ candidate_id: 'fixed', label: 'Fixed', parameters: { n: 1 } }], page: 1, page_size: 10, total_rows: 1,
  } }))
  await page.route('**/api/app/compositions/sources/*/selection?**', route => route.fulfill({ json: {
    identity, valuation_currency: 'USD', period_seconds: 86400, daily: true, symbols: ['ETF'],
  } }))
  await page.route('**/api/app/batches/retry-batch', route => route.fulfill({ json: {
    batch_id: 'retry-batch', status: 'queued', jobs: [{ status: 'queued', stage_message: '等待執行' }],
  } }))
  await page.route('**/api/app/compositions', async route => {
    keys.push(route.request().headers()['idempotency-key'] || '')
    bodies.push(route.request().postData() || '')
    if (keys.length === 1) return failure === 'lost response' ? route.abort('failed') : route.fulfill({ json: { status: 'queued' } })
    return route.fulfill({ json: { batch_id: 'retry-batch', status: 'queued' } })
  })
  await page.goto('/compositions')
  await page.getByRole('button', { name: '＋ 加入策略', exact: true }).click()
  const picker = page.getByRole('dialog', { name: '加入策略', exact: true })
  await picker.getByRole('button').filter({ hasText: 'Retry source' }).click()
  await picker.getByRole('checkbox', { name: 'n = 1', exact: true }).check()
  await picker.getByRole('button', { name: '加入所選策略（1）', exact: true }).click()
  await page.getByLabel('策略 1 配置 %').fill('100')
  await page.getByLabel('組合名稱', { exact: true }).fill('Safe retry')
  await page.getByRole('checkbox', { name: /此為未換匯/ }).check()
  await page.getByRole('button', { name: '檢查並確認配置' }).click()
  await page.getByRole('button', { name: '確定並建立組合' }).click()
  const confirmation = page.getByRole('dialog', { name: '確認策略組合' })
  await expect(confirmation).toBeVisible()
  await expect(confirmation.getByRole('alert')).toBeVisible()
  await page.screenshot({ path: testInfo.outputPath('retry-confirmation.png') })
  expect(keys[0]).toMatch(/^[A-Za-z0-9-]{16,128}$/)
  await page.reload()
  await expect(confirmation).toContainText('Safe retry')
  await confirmation.getByRole('button', { name: /確定並建立組合|重試同一提交/ }).click()
  await expect(page).toHaveURL(/batchId=retry-batch/)
  expect(keys).toHaveLength(2)
  expect(keys[1]).toBe(keys[0])
  expect(bodies[1]).toBe(bodies[0])
  await expect(confirmation).toHaveCount(0)
})
}

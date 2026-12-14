import { expect, test } from '@playwright/test'

// Serve the relocated core G17 fixture as the gateway's isolated workspace.
test('G17 displays committed daily correlations in all three modes', async ({ page, request }) => {
  const response = await request.get('/api/app/compositions/g17')
  expect(response.status()).toBe(200)
  expect(response.headers()['x-lo2cin4bt-read-side']).toBe('native')
  const { correlation_matrix: matrix } = await response.json()
  expect(matrix.overlap_return_count).toBe(3)
  expect(matrix.valid_pair_count).toBe(3)
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  await page.goto('/compositions?runId=g17')
  const panel = page.locator('.section-card').filter({ has: page.locator('table.composition-matrix') })
  const cells = panel.getByRole('cell')
  await expect(cells).toHaveCount(9)
  await expect(panel.locator('.composition-metrics strong')).toHaveText(['-0.33', '0.76', '-1.00', '1.98', '2.67', '3'])
  for (const [mode, name] of [['pearson', /Pearson/], ['spearman', /Spearman/], ['drawdown', /回撤相關性|^Drawdown$/]] as const) {
    const button = panel.getByRole('button', { name })
    await button.click()
    await expect(button).toHaveAttribute('aria-pressed', 'true')
    await expect(cells).toHaveText(matrix[mode].flat().map((value: number) => value.toFixed(2)))
    await expect(cells.nth(1)).toHaveAttribute('title', /alpha[\s\S]+beta/)
  }
  expect(errors).toEqual([])
})

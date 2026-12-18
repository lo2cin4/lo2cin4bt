import { expect, test } from '@playwright/test'

test('the app menu confirms an update in either language before applying it', async ({ page }) => {
  let checks = 0
  const applications: unknown[] = []
  await page.route('**/api/**', route => {
    const request = route.request()
    switch (new URL(request.url()).pathname) {
      case '/api/app/ui/events':
        return route.fulfill({ status: 204 })
      case '/api/factor-research/overview':
        return route.fulfill({ json: { presets: [], factors: [], signals: [], studies: [] } })
      case '/api/app/live-status':
        return route.fulfill({ json: { active_batches: [] } })
      case '/api/app/update-check':
        expect(request.method()).toBe('GET')
        if (++checks === 1) return route.fulfill({ json: { status: 'offline', update_available: false } })
        return route.fulfill({ json: {
          status: 'ok', update_available: true, latest_version: '3.1.0',
          release_notes: 'New release', zip_asset_url: '/zip', sha256_asset_url: '/checksum',
        } })
      case '/api/app/update-apply':
        expect(request.method()).toBe('POST')
        applications.push(request.postDataJSON())
        return route.fulfill({ json: { status: 'updated', new_version: '3.1.0', restart_supported: false } })
      default:
        return route.abort()
    }
  })
  await page.goto('/factors')
  const button = (name: string) => page.getByRole('button', { name })
  await button('應用程式選單').click()
  await button('檢查更新').click()
  await expect(page.getByText('暫時無法檢查更新。')).toBeVisible()
  await expect(button('立即更新')).toHaveCount(0)
  await button('檢查更新').click()
  await expect(button('立即更新')).toBeVisible()
  await button('語言 · English').click()
  await button('App menu · Update available').click()
  const menu = page.locator('#chrome-app-menu')
  await expect(menu).toContainText('New release')
  for (const path of ['outputs/', 'workspace/', 'copilot/']) await expect(menu).toContainText(path)
  expect(applications).toHaveLength(0)
  await button('Update now').click()
  await expect(menu).toContainText('Updated. Restart the app.')
  expect(applications).toEqual([{ expected_version: '3.1.0' }])
  await expect(button('Update now')).toHaveCount(0)
})

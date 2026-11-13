import { expect, test, type Page } from '@playwright/test'

const html = `<!doctype html><html><body><div id="root"></div><script type="module">
import RefreshRuntime from '/@react-refresh'; RefreshRuntime.injectIntoGlobalHook(window); window.$RefreshReg$=()=>{}; window.$RefreshSig$=()=>type=>type; window.__vite_plugin_react_preamble_installed__=true;
await import('/e2e/selected-replay-cancel.fixture.tsx');
</script></body></html>`

async function setup(page: Page, rejectFirst: boolean) {
  let attempts = 0, polls = 0, state = 'running'
  let release!: () => void
  const gate = new Promise<void>(resolve => { release = resolve })
  const unexpected: string[] = []
  await page.addInitScript(() => { (window as any).__unhandled = []; window.addEventListener('unhandledrejection', e => (window as any).__unhandled.push(String(e.reason))) })
  await page.route('**/__replay_test__', route => route.fulfill({ status: 200, contentType: 'text/html', body: html }))
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url()), method = route.request().method()
    if (url.pathname === '/api/app/runs/run/candidates/candidate/selected-replay' && method === 'GET') return route.fulfill({ json:{status:'active',batch_id:'batch'} })
    if (url.pathname === '/api/app/batches/batch' && method === 'GET') { polls++; return route.fulfill({ json:{batch_id:'batch',status:state,jobs:[{stage_message: state === 'running' ? 'Running' : 'Canceled'}]} }) }
    if (url.pathname === '/api/app/batches/batch/cancel' && method === 'POST') {
      attempts++
      if (rejectFirst && attempts === 1) return route.fulfill({ status: 500, json:{detail:'cancel rejected'} })
      await gate
      state = 'canceled'
      return route.fulfill({json:{batch_id:'batch',status:'canceled'}})
    }
    unexpected.push(`${method} ${url.pathname}`)
    return route.abort()
  })
  const pageErrors: string[] = []
  page.on('pageerror', error => pageErrors.push(error.message))
  await page.goto('/__replay_test__')
  await expect(page.getByTestId('selected-replay-control')).toBeVisible({ timeout: 4000 })
  expect(pageErrors).toEqual([])
  await expect(page.getByRole('button', {name:'Cancel replay'})).toBeVisible()
  await expect(page.getByRole('status')).toContainText('Running')
  return { attempts:()=>attempts, polls:()=>polls, unexpected, release }
}

test('cancel rejection stays visible and does not claim canceled', async ({ page }, testInfo) => {
  const observed = await setup(page, true)
  const cancel = page.getByRole('button', {name:'Cancel replay'})
  await cancel.click()
  await expect(page.getByRole('alert')).toContainText('cancel rejected')
  await expect(page.getByRole('status')).toContainText('Running')
  await page.screenshot({path:testInfo.outputPath('cancel-rejection.png')})
  const polls = observed.polls()
  await expect.poll(() => observed.polls()).toBeGreaterThan(polls)
  await cancel.click()
  observed.release()
  await expect(page.getByRole('alert')).toHaveCount(0)
  await expect(page.getByRole('status')).toContainText('Canceled')
  expect(observed.attempts()).toBe(2)
  expect(await page.evaluate(() => (window as any).__unhandled)).toEqual([])
  expect(observed.unexpected).toEqual([])
})

test('cancel success refreshes backend status', async ({ page }, testInfo) => {
  const observed = await setup(page, false)
  const cancel = page.getByRole('button', {name:'Cancel replay'})
  const polls = observed.polls()
  await cancel.click()
  await expect(cancel).toBeDisabled()
  await expect(page.getByRole('status')).toContainText('Running')
  observed.release()
  await expect(page.getByRole('status')).toContainText('Canceled')
  await expect.poll(() => observed.polls()).toBeGreaterThan(polls)
  expect(observed.attempts()).toBe(1)
  expect(await page.evaluate(() => (window as any).__unhandled)).toEqual([])
  expect(observed.unexpected).toEqual([])
  await page.screenshot({path:testInfo.outputPath('cancel-success.png')})
})

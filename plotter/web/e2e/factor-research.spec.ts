import { expect, test } from '@playwright/test'

test('factor demos follow the scheduler to the selected study and preserve the custom JSON', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  const requests: string[] = []
  let running = false
  const job = () => {
    const status = running ? 'running' : 'completed'
    return { module: 'factor_research', batch_id: 'factor-job', status, jobs: [{ status, run_id: 'one' }] }
  }
  const signal = { signal_id: 'demo', model_kind: 'ridge', study_id: 'one' }
  const seal = { holdout_start_ts: 1735689600000000000, dataset_sha256: 'dataset' }
  const receipt = { model_hash: 'fit', trial_count: 1, seal }
  const scores = { count: 4, ic: null, mse: 0.0002, hit_rate: 0.5 }
  const study = {
    manifest: { ...signal, ...seal, ...receipt, holdout_sealed: true, fold_policy: seal },
    receipt, factor_ids: ['trend'],
    factor_eval: [{ decay: [{ horizon: 1, pearson: { count: 1, mean: 0.21, icir: null }, spearman: { mean: 0.15 } }], stationarity: {} }],
    diagnostics: { BTC: { granger: [null], hrp: null, vif: null } },
    importance: { mdi: [], mda: [0.00012], sfi: [-0.00015] },
    oos: { development: scores, holdout: scores },
    anti_overfitting: { psr: 0.5, dsr: null, pbo: null, fdr: null, comparison_count: 2, sessions: 4, trial_count: 2, pbo_sessions: 0 },
    backtest: {
      start_equity: 100, final_equity: 110, total_return: 0.1,
      daily_events: [{ date: '2025-01-01', equity_after_trade: 100 }, { date: '2025-01-02', equity_after_trade: 110 }],
    },
  }
  await page.route('**/api/**', route => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    if (path === '/api/app/ui/events') return route.fulfill({ status: 204 })
    if (path === '/api/app/live-status') return route.fulfill({ json: { active_batches: running ? [job()] : [] } })
    if (path === '/api/app/batches/factor-job') return route.fulfill({ json: job() })
    if (path === '/api/factor-research/overview') return route.fulfill({ json: {
      presets: [{ id: 'btc', symbols: ['BTC'], calendar: 'CRYPTO_24_7' }, { id: 'etfs', symbols: ['QQQ', 'SPY', 'TLT', 'GLD'], calendar: 'XNYS' }],
      factors: [{ factor_id: 'trend', clock: 'daily', path: 'workspace/factors/trend', row_count: 32 }],
      signals: [{ ...signal, path: 'workspace/signals/demo', row_count: 8 }],
      studies: [{ ...signal, signal_id: 'long study label '.repeat(24), preset: 'btc', created_at: '2026-01-01' }],
    } })
    if (path === '/api/factor-research/studies/one') return route.fulfill({ json: study })
    if (path === '/api/factor-research/run') {
      requests.push(request.postData() || '')
      if (!request.postDataJSON().preset) return route.fulfill({ status: 400, json: { error: { message: 'Missing daily bars' } } })
      running = true
      return route.fulfill({ json: job() })
    }
    return route.abort()
  })
  await page.goto('/factors')
  await page.getByRole('button', { name: '執行 BTC 24/7 範例' }).click()
  const spinner = page.locator('a[href="/factors"] .nav-spinner')
  await expect(spinner).toBeVisible()
  await expect(page.getByRole('button', { name: '執行美國 ETF 範例' })).toBeDisabled()
  running = false
  await expect(page).toHaveURL(/factors\?studyId=one$/)
  await expect(spinner).toHaveCount(0)
  await expect(page.getByText('一次性留出集保管庫 · 已使用')).toBeVisible()
  const checkLayout = async (label: string) => {
    const cards = page.locator('.result-summary-grid').filter({ hasText: 'PSR' }).locator('.metric-card')
    await expect(cards).toHaveCount(4)
    const bottoms = await cards.evaluateAll(nodes => nodes.map(node => node.getBoundingClientRect().bottom))
    expect(new Set(bottoms).size).toBe(1)
    const saved = page.getByRole('combobox', { name: label })
    await expect(saved).toHaveValue('one')
    await expect(saved).toHaveCSS('text-overflow', 'ellipsis')
    expect(await saved.evaluate(el => parseFloat(getComputedStyle(el).paddingInlineEnd))).toBeGreaterThanOrEqual(24)
    expect(await saved.evaluate(el => el.clientWidth <= el.parentElement!.clientWidth)).toBe(true)
  }
  await checkLayout('已儲存的研究')
  await page.getByRole('button', { name: '應用程式選單' }).click()
  await page.getByRole('button', { name: '語言 · English' }).click()
  await expect(page.getByRole('table', { name: 'Factor evaluation' })).toContainText('0.21')
  await checkLayout('Saved studies')
  await page.getByText(/Sealed factor store/).click()
  await expect(page.getByText('workspace/factors/trend')).toBeVisible()
  await page.getByText(/Signals · alpha_signal/).click()
  await expect(page.getByText('workspace/signals/demo')).toBeVisible()
  await page.getByText('Continuous cash-weight backtest').scrollIntoViewIfNeeded()
  await expect(page.locator('.js-plotly-plot')).toBeVisible()
  await page.getByRole('button', { name: 'Run US ETF demo' }).click()
  await expect(spinner).toBeVisible()
  running = false
  await expect(page).toHaveURL(/factors\?studyId=one$/)
  await page.getByText(/Custom JSON/).click()
  const input = page.getByRole('textbox', { name: 'ResearchRequest JSON' })
  await input.fill('[')
  await page.getByRole('button', { name: 'Run study' }).click()
  await expect(page.getByRole('alert')).toContainText('Enter one ResearchRequest')
  const json = '{"signal_id":"sample","model":{"seed":18446744073709551613}}'
  await input.fill(json)
  await page.getByRole('button', { name: 'Run study' }).click()
  await expect(page.getByRole('alert')).toContainText('Missing daily bars')
  expect(requests).toEqual(['{"preset":"btc"}', '{"preset":"etfs"}', json])
  expect(errors).toEqual([])
})

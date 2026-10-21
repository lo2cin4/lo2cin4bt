import { expect, test, type Download } from '@playwright/test'

// Run only against a separately approved real fixture server and built frontend.
// Map these cases to real committed run IDs; missing fixtures fail, never skip.
const cases = [
  ['legacy75', 'strategy_composition_bundle.v1', 75],
  ['saved78', 'strategy_composition_analysis_bundle.v2', 78],
  ['singlepoint78', 'strategy_composition_analysis_bundle.v2', 78],
  ['reconfigure78', 'strategy_composition_bundle.v2', 78],
] as const

async function bytes(download: Download) {
  expect(await download.failure()).toBeNull()
  const stream = await download.createReadStream()
  expect(stream).toBeTruthy()
  const chunks: Buffer[] = []
  for await (const chunk of stream!) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

for (const [fixture, schema, count] of cases) {
  test(`actual committed ${fixture}: metrics, nulls, tables, downloads and reopen`, async ({ page, request }, testInfo) => {
    test.setTimeout(120_000)
    const ids = JSON.parse(process.env.LO2CIN4BT_E2E_COMPOSITION_RUNS || '{}')
    const run = ids[fixture]
    expect(typeof run, `Supply actual ${fixture} run in LO2CIN4BT_E2E_COMPOSITION_RUNS`).toBe('string')
    expect(run.length).toBeGreaterThan(0)
    const endpoint = `/api/app/compositions/${encodeURIComponent(run)}`
    const response = await request.get(endpoint)
    expect(response.status()).toBe(200)
    const overview = await response.json()
    expect(overview.schema_version).toBe(schema)
    const definitions = overview.metric_definitions
    expect(Object.keys(definitions)).toHaveLength(count)
    const values = Object.fromEntries(Object.keys(definitions).map(id => {
      const [namespace, key] = id.split('.')
      return [id, overview[namespace][key]]
    }))
    expect(Object.values(values).some((value: any) => value.value === null)).toBe(true)
    if (fixture === 'singlepoint78') {
      expect(overview.return_interval_count).toBe(0)
      expect(overview.effective_window.start_time_ms).toBe(overview.effective_window.end_time_ms)
    }
    const network: object[] = [], errors: string[] = [], mutations: string[] = []
    const failures: string[] = [], badResponses: string[] = []
    page.on('pageerror', error => errors.push(error.message))
    page.on('request', req => {
      const url = new URL(req.url())
      if (!url.pathname.startsWith('/api/')) return
      network.push({ event: 'request', method: req.method(), path: url.pathname + url.search, at: Date.now() })
      if (!['GET', 'HEAD', 'OPTIONS'].includes(req.method())) mutations.push(`${req.method()} ${url.pathname}`)
    })
    page.on('response', res => {
      const url = new URL(res.url())
      if (!url.pathname.startsWith('/api/')) return
      network.push({ event: 'response', status: res.status(), path: url.pathname + url.search, at: Date.now() })
      if (res.status() >= 400) badResponses.push(`${res.status()} ${url.pathname}`)
    })
    page.on('requestfailed', req => {
      const entry = `${req.method()} ${new URL(req.url()).pathname}: ${req.failure()?.errorText}`
      failures.push(entry)
    })
    try {
      await page.goto(`/compositions?runId=${encodeURIComponent(run)}`)
      const result = page.getByTestId('composition-result')
      await expect(result).toBeVisible()
      await expect(result.locator('[data-metric-id]')).toHaveCount(count)
      for (const [id, definition] of Object.entries(definitions) as [string, any][]) {
        const card = result.locator(`[data-metric-id="${id}"]`)
        await expect(card).toHaveAttribute('title', `${definition.definition}\n${definition.formula_id}\n${definition.cost_scope}`)
        await expect(card).toContainText(`${definition.sample_count} · ${definition.sample_basis}`)
        if (values[id].value === null) {
          await expect(card.locator('strong')).toHaveText('—')
          await expect(card.locator('small[title]')).toHaveAttribute('title', values[id].unavailable_reason)
        }
      }
      for (const [surface, label] of [['export', /匯出指標 JSON|Export metrics JSON/], ['ai-readable', /下載 AI 結構化資料|Download structured AI data/]] as const) {
        const apiResponse = await request.get(`${endpoint}/${surface}`)
        expect(apiResponse.status()).toBe(200)
        const expected = await apiResponse.json()
        expect(expected.metric_values).toEqual(values)
        expect(expected.metric_definitions).toEqual(definitions)
        expect(expected.manifest_content_hash).toMatch(/^sha256:[0-9a-f]{64}$/)
        for (let repeat = 0; repeat < 2; repeat++) {
          const downloaded = page.waitForEvent('download')
          await result.getByRole('button', { name: label }).click()
          expect(JSON.parse((await bytes(await downloaded)).toString('utf8'))).toEqual(expected)
        }
      }
      const selector = result.getByLabel(/分析資料種類|Analysis table/)
      const table = result.locator('.section-card').filter({ has: selector })
      for (const [role, descriptor] of Object.entries(overview.tables) as [string, any][]) {
        if (await selector.inputValue() !== role) {
          const loaded = page.waitForResponse(res => {
            const url = new URL(res.url())
            return url.pathname === `${endpoint}/tables/${role}` && url.searchParams.get('page') === '1'
          })
          await selector.selectOption(role)
          expect((await loaded).status()).toBe(200)
        }
        await expect(table.locator('tbody tr')).toHaveCount(Math.min(descriptor.row_count, 10))
        const link = result.getByRole('link', { name: /下載完整 Parquet|Download full Parquet/ })
        await expect(link).toHaveAttribute('href', `${endpoint}/tables/${role}/download`)
        const raw = await request.get(`${endpoint}/tables/${role}/download`)
        expect(raw.status()).toBe(200)
        const expected = await raw.body()
        expect(expected.subarray(0, 4).toString()).toBe('PAR1')
        const downloaded = page.waitForEvent('download')
        await link.click()
        expect(await bytes(await downloaded)).toEqual(expected)
      }
      await page.reload()
      await expect(page.getByTestId('composition-result').locator('[data-metric-id]')).toHaveCount(count)
      expect(mutations).toEqual([])
      expect(errors).toEqual([])
      expect(badResponses).toEqual([])
      // Record navigation cancellations separately; they are not HTTP success.
      expect(failures.filter(value => !value.includes('ERR_ABORTED'))).toEqual([])
      const gets = network.filter((entry: any) => entry.event === 'request' && entry.method === 'GET') as any[]
      for (const surface of ['export', 'ai-readable']) {
        expect(gets.filter(entry => entry.path === `${endpoint}/${surface}`)).toHaveLength(2)
      }
    } finally {
      await testInfo.attach('actual-api-request-counts', { body: JSON.stringify({ run, schema, network, errors, failures, badResponses, mutations }, null, 2), contentType: 'application/json' })
    }
  })
}

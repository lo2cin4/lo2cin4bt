import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'

function compileTsModule(relativePath, mocks = {}) {
  const source = readFileSync(new URL(relativePath, import.meta.url), 'utf8')
  const transpiled = ts.transpileModule(source, {
    compilerOptions: {
      module: ts.ModuleKind.CommonJS,
      target: ts.ScriptTarget.ES2022,
      jsx: ts.JsxEmit.React,
    },
  }).outputText
  const moduleObj = { exports: {} }
  const context = {
    module: moduleObj,
    exports: moduleObj.exports,
    require: (specifier) => {
      if (specifier in mocks) return mocks[specifier]
      throw new Error(`Unexpected require: ${specifier}`)
    },
    URLSearchParams,
    Date,
    Number,
    String,
    Array,
    Set,
    Map,
    Math,
    Object,
    JSON,
    Error,
    RegExp,
    BigInt,
    WebSocket: class FakeWebSocket {
      constructor(url) { this.url = url }
    },
    window: { location: { protocol: 'http:', host: '127.0.0.1:2424' } },
    fetch: (...args) => globalThis.fetch(...args),
  }
  vm.runInNewContext(transpiled, context)
  return moduleObj.exports
}

test('[H21] toFiniteNumber rejects null, undefined, empty/whitespace strings, booleans, NaN, and Infinity', async () => {
  const { toFiniteNumber } = await import('../src/frontendTruth.js')
  assert.equal(toFiniteNumber(0), 0)
  assert.equal(toFiniteNumber(-42.5), -42.5)
  assert.equal(toFiniteNumber(' 3.14 '), 3.14)
  assert.equal(toFiniteNumber('0'), 0)
  assert.equal(toFiniteNumber(null), null)
  assert.equal(toFiniteNumber(undefined), null)
  assert.equal(toFiniteNumber(''), null)
  assert.equal(toFiniteNumber('   \t\n '), null)
  assert.equal(toFiniteNumber(true), null)
  assert.equal(toFiniteNumber(false), null)
  assert.equal(toFiniteNumber(Number.NaN), null)
  assert.equal(toFiniteNumber(Number.POSITIVE_INFINITY), null)
  assert.equal(toFiniteNumber(Number.NEGATIVE_INFINITY), null)
  assert.equal(toFiniteNumber('NaN'), null)
  assert.equal(toFiniteNumber('Infinity'), null)
  assert.equal(toFiniteNumber('-'), null)
  assert.equal(toFiniteNumber({}), null)
  assert.equal(toFiniteNumber([]), null)
})

test('[M27] compareNullable enforces strict weak ordering with missing/non-finite values at the end in both directions', async () => {
  const { compareNullable } = await import('../src/frontendTruth.js')
  const sample = [null, 10, undefined, -5, Number.NaN, 0, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 3]
  const asc = [...sample].sort((a, b) => compareNullable(a, b, 'asc'))
  assert.deepEqual(asc.slice(0, 4), [-5, 0, 3, 10])
  assert.equal(asc.slice(4).length, 5)

  const desc = [...sample].sort((a, b) => compareNullable(a, b, 'desc'))
  assert.deepEqual(desc.slice(0, 4), [10, 3, 0, -5])
  assert.equal(desc.slice(4).length, 5)

  // Irreflexivity & antisymmetry
  for (const dir of ['asc', 'desc']) {
    for (const v of [null, undefined, Number.NaN, 0, 5, 'abc']) {
      assert.equal(compareNullable(v, v, dir), 0)
    }
    assert.equal(compareNullable(null, 5, dir), 1)
    assert.equal(compareNullable(5, null, dir), -1)
    assert.equal(compareNullable(Number.NaN, 5, dir), 1)
    assert.equal(compareNullable(5, Number.NaN, dir), -1)
  }

  // Strings sort correctly with null/undefined at end
  const dates = [null, '2025-03-01', undefined, '2025-01-01', '2025-02-01']
  assert.deepEqual([...dates].sort((a, b) => compareNullable(a, b, 'asc')).slice(0, 3), ['2025-01-01', '2025-02-01', '2025-03-01'])
  assert.deepEqual([...dates].sort((a, b) => compareNullable(a, b, 'desc')).slice(0, 3), ['2025-03-01', '2025-02-01', '2025-01-01'])
})

test('[M29] escapePlotlyText escapes &, <, >, ", and single quotes safely', async () => {
  const { escapePlotlyText } = await import('../src/frontendTruth.js')
  assert.equal(escapePlotlyText('<img src=x onerror="alert(\'xss\')">&'), '&lt;img src=x onerror=&quot;alert(&#39;xss&#39;)&quot;&gt;&amp;')
  assert.equal(escapePlotlyText(null), '')
  assert.equal(escapePlotlyText(undefined), '')
  assert.equal(escapePlotlyText(123.45), '123.45')
})

test('[M25] safeUtcString and safeIsoString guard against non-finite and out-of-range timestamps without RangeError', async () => {
  const { safeUtcString, safeIsoString } = await import('../src/frontendTruth.js')
  assert.equal(safeIsoString(0), '1970-01-01T00:00:00.000Z')
  assert.equal(safeUtcString(0), '1970-01-01 00:00:00 UTC')
  assert.equal(safeIsoString(Number.NaN), null)
  assert.equal(safeIsoString(undefined), null)
  assert.equal(safeIsoString(null), null)
  assert.equal(safeIsoString(1e20), null)
  assert.equal(safeUtcString(Number.NaN), '—')
  assert.equal(safeUtcString(1e20, 'N/A'), 'N/A')
})

test('[M26] parseNumericFilterInput ignores partial inputs and passesNumericMinFilter rejects missing/non-finite values (including max_drawdown)', async () => {
  const { parseNumericFilterInput, passesNumericMinFilter } = await import('../src/frontendTruth.js')
  for (const partial of ['', '  ', '-', '+', '.', '-.', '+.']) {
    assert.equal(parseNumericFilterInput(partial), null)
    assert.equal(passesNumericMinFilter(null, partial), true)
    assert.equal(passesNumericMinFilter(-0.5, partial), true)
  }
  assert.equal(parseNumericFilterInput('-0.2'), -0.2)
  assert.equal(passesNumericMinFilter(-0.1, '-0.2'), true)
  assert.equal(passesNumericMinFilter(-0.3, '-0.2'), false)
  // Missing / non-finite max_drawdown must NOT pass an active drawdown filter
  assert.equal(passesNumericMinFilter(null, '-0.2'), false)
  assert.equal(passesNumericMinFilter(undefined, '-0.2'), false)
  assert.equal(passesNumericMinFilter(Number.NaN, '-0.2'), false)
  assert.equal(passesNumericMinFilter('', '-0.2'), false)
})

test('[H22] shouldFetchSectionPage enables section query when page > 1 or pageSize > 50', async () => {
  const { shouldFetchSectionPage } = await import('../src/frontendTruth.js')
  assert.equal(shouldFetchSectionPage(1, 10), false)
  assert.equal(shouldFetchSectionPage(1, 50), false)
  assert.equal(shouldFetchSectionPage(1, 100), true)
  assert.equal(shouldFetchSectionPage(2, 10), true)
  assert.equal(shouldFetchSectionPage(2, 100), true)
})

test('[H21 + M29] tradeMarkers rejects null/empty/boolean numeric fields and escapes dynamic text in markers', async () => {
  const truth = await import('../src/frontendTruth.js')
  const { buildTradeMarkerTraces, buildPriceTradeMarkerTraces } = compileTsModule('../src/tradeMarkers.ts', {
    './frontendTruth.js': truth,
  })
  // Row with null/empty/boolean weights and no explicit action must NOT infer a delta from 0 or 1
  const tracesNull = buildTradeMarkerTraces({
    equitySeries: [{ time: '2025-01-01T00:00:00Z', value: 100 }],
    tradeRows: [
      { Time: '2025-01-01T00:00:00Z', Before_weight: '', Target_weight: true, Asset: 'BTC' },
      { Time: '2025-01-01T00:00:00Z', Before_weight: null, Target_weight: false, Asset: 'ETH' },
    ],
    equityScale: 'linear',
    chartValue: (v) => Number(v),
    language: 'en',
  })
  assert.equal(tracesNull.length, 0)

  // Dynamic text in markerText is escaped
  const priceTraces = buildPriceTradeMarkerTraces({
    tradeRows: [
      {
        Time: '2025-01-01T00:00:00Z',
        Action: 'buy',
        Asset: '<script>BTC&ETH</script>',
        Fill_price: 100,
        Phase: 'open<b>1</b>',
      },
    ],
    language: 'en',
  })
  assert.equal(priceTraces.length, 1)
  const text = priceTraces[0].text[0]
  assert.ok(text.includes('&lt;script&gt;BTC&amp;ETH&lt;/script&gt;'))
  assert.ok(text.includes('open&lt;b&gt;1&lt;/b&gt;'))
  assert.ok(!text.includes('<script>'))
})

test('[H21] runProgress does not coerce null/empty/boolean progress fields into 0/0', async () => {
  const { formatStructuredProgressLabel } = await import('../src/pages/runProgress.ts')
  const label = formatStructuredProgressLabel({
    schema_version: 'run_progress.v1',
    substep_current: null,
    substep_total: '',
    unit: 'page',
    unit_current: false,
    unit_total: true,
    rows_current: '',
    rows_total: null,
    message: 'Starting',
  }, 'en')
  assert.equal(label, 'Starting')
})

test('[H24] api encodes all dynamic path segments and threads AbortSignal to fetch', async () => {
  const calls = []
  const originalFetch = globalThis.fetch
  globalThis.fetch = async (url, options = {}) => {
    calls.push({ url: String(url), options })
    return {
      ok: true,
      status: 200,
      json: async () => ({ series: [], rows: [] }),
    }
  }
  try {
    const metricsSeriesDelivery = compileTsModule('../src/metricsSeriesDelivery.ts')
    const { api, createBatchSocket } = compileTsModule('../src/api.ts', {
      './metricsSeriesDelivery': metricsSeriesDelivery,
    })
    const controller = new AbortController()
    const weirdId = 'run/a?b#c%20d'
    const encoded = encodeURIComponent(weirdId)

    await api.getBatch(weirdId, controller.signal)
    await api.cancelBatch(weirdId)
    await api.metricsOverview(weirdId, controller.signal)
    await api.metricsPortfolioRun(weirdId, weirdId, controller.signal)
    await api.metricsSeries(weirdId, ['cand/1'], controller.signal)
    await api.parameterMatrix(weirdId, 'basic', controller.signal)
    await api.parameterMatrixCandidateDetail(weirdId, weirdId, controller.signal)
    await api.parameterMatrixReviewPreview(weirdId, {})
    await api.wfaDashboard(weirdId, controller.signal)
    await api.backtestDetail(weirdId, weirdId, controller.signal, 'summary')
    await api.backtestDetailSection(weirdId, weirdId, 'trade/rows', 1, 50, controller.signal)
    await api.cashNativeProjection(weirdId, weirdId, 'orders', 1, 50, controller.signal)
    await api.selectedReplayStatus(weirdId, weirdId, controller.signal)
    await api.commandCenter(controller.signal)

    // Check URL helpers
    assert.ok(api.parameterMatrixCandidateDetailRawUrl(weirdId, weirdId).includes(`/metrics/${encoded}/parameter-matrix/candidates/${encoded}/detail/raw`))
    assert.ok(api.backtestCsvUrl(weirdId, weirdId).includes(`/backtests/${encoded}/${encoded}/export.csv`))
    assert.ok(api.backtestRawUrl(weirdId, weirdId).includes(`/backtests/${encoded}/${encoded}/export.raw`))
    const ws = createBatchSocket(weirdId)
    assert.ok(ws.url.includes(`/batches/${encoded}/stream`))

    // Every single fetched URL with weirdId must have it encoded, never raw
    const urlsWithWeird = calls.filter((c) => c.url.includes('run/a?b#c'))
    assert.equal(urlsWithWeird.length, 0, `Unencoded dynamic segment found in: ${urlsWithWeird.map((c) => c.url).join(', ')}`)

    // Signal must be forwarded for the 6 required endpoints
    const findCall = (substr) => calls.find((c) => c.url.includes(substr))
    for (const substr of ['/parameter-matrix?', '/dashboard', '/sections/cash_orders', `/batches/${encoded}`, '/selected-replay', '/command-center']) {
      const call = findCall(substr)
      assert.ok(call, `Expected fetch call matching ${substr}`)
      assert.equal(call.options.signal, controller.signal, `Expected AbortSignal forwarded for ${substr}`)
    }
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('Run Center surfaces native config guidance for rejected batches in both languages', async () => {
  const { api, AppApiError } = compileTsModule('../src/api.ts', {
    './metricsSeriesDelivery': compileTsModule('../src/metricsSeriesDelivery.ts'),
  })
  const { unsupportedConfigMessage } = compileTsModule('../src/pages/runCenterCopy.ts', {
    '../i18n': compileTsModule('../src/i18n.ts'),
  })
  const originalFetch = globalThis.fetch
  try {
    for (const [module, code, message, translated] of [
      ['autorunner', 'unsupported_extension', 'Use Pure Rust Formula indicators.', 'workspace/indicators/custom/*.json'],
      ['wfa', 'unsupported_wfa', 'Use rolling or anchored grid WFA.', '網格搜尋'],
      ['autorunner', 'unsupported_workflow', 'Choose a supported workflow.', '回測或前向分析'],
    ]) {
      globalThis.fetch = async () => ({
        ok: false, status: 422, json: async () => ({ error: { code, message } }),
      })
      await assert.rejects(api.createBatch({ module, config_paths: ['example.json'] }), error => {
        assert.ok(error instanceof AppApiError)
        assert.equal(unsupportedConfigMessage(error, 'en'), message)
        assert.ok(unsupportedConfigMessage(error, 'zh-Hant').includes(translated))
        return true
      })
    }
    const other = new AppApiError('/batches', 500, 'internal', 'Internal error')
    assert.equal(unsupportedConfigMessage(other, 'en'), undefined)
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('[Low] privateTradeRows redacts Asset, asset, Symbol, and symbol in mosaic mode', async () => {
  const { privateTradeRows } = compileTsModule('../src/components/LazyPlot.tsx', {
    react: { lazy: () => () => null, Suspense: () => null },
    '../memberEmbed': { useMobileMemberEmbed: () => false },
  })
  const input = [
    { Asset: 'BTCUSDT', asset: 'BTCUSDT', Symbol: 'BTCUSDT', symbol: 'BTCUSDT', pnl: 12 },
    { asset: 'ETHUSDT', symbol: 'ETHUSDT', pnl: -3 },
  ]
  const out = privateTradeRows(input, true)
  assert.equal(out[0].Asset, 'Asset 1')
  assert.equal(out[0].asset, 'Asset 1')
  assert.equal(out[0].Symbol, 'Asset 1')
  assert.equal(out[0].symbol, 'Asset 1')
  assert.equal(out[0].pnl, 12)
  assert.equal(out[1].Asset, 'Asset 2')
  assert.equal(out[1].asset, 'Asset 2')
  assert.equal(out[1].symbol, 'Asset 2')
  assert.equal('Symbol' in out[1], false)
})

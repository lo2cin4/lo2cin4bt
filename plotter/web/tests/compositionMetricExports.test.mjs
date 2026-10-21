import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'

function load(file, dependencies, globals = {}) {
  const source = fs.readFileSync(new URL(file, import.meta.url), 'utf8')
  const code = ts.transpileModule(source, { compilerOptions: {
    module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020, jsx: ts.JsxEmit.ReactJSX,
  } }).outputText
  const exports = {}
  vm.runInNewContext(code, { exports, require: name => {
    assert.ok(name in dependencies, `unexpected dependency: ${name}`)
    return dependencies[name]
  }, AbortController, Blob, ...globals })
  return exports
}

test('API uses encoded read-only routes and preserves typed failures', async () => {
  const requests = []
  let ok = true
  const { api, AppApiError } = load('../src/api.ts', { './metricsSeriesDelivery': {} }, {
    fetch: async (url, options) => {
      requests.push({ url, options })
      return { ok, status: 422, json: async () => ok ? { metric_values: {} }
        : { error: { code: 'composition_export_unsupported', message: 'Unsupported saved version' } } }
    },
  })
  for (const surface of ['export', 'ai-readable']) await api.compositionMetricExport('a/b', surface)
  assert.equal(requests[0].url, '/api/app/compositions/a%2Fb/export')
  assert.equal(requests[1].url, '/api/app/compositions/a%2Fb/ai-readable')
  assert.ok(requests.every(({ options }) => !options.method && !options.body))
  ok = false
  await assert.rejects(api.compositionMetricExport('a', 'export'), error =>
    error instanceof AppApiError && error.code === 'composition_export_unsupported')
})

test('controls download local JSON, release browser resources and surface errors', async () => {
  const updates = [], downloads = [], resources = [], calls = []
  let failure = false
  class AppApiError extends Error { detail = 'Saved data rejected' }
  const jsx = (type, props) => ({ type, props })
  const { CompositionMetricExportControls } = load('../src/pages/CompositionMetricExportControls.tsx', {
    'react': { useEffect: () => {}, useRef: value => ({ current: value }),
      useState: value => [value, next => updates.push(next)] },
    'react/jsx-runtime': { jsx, jsxs: jsx },
    '../api': { AppApiError, api: { compositionMetricExport: async (run, surface) => {
      calls.push([run, surface])
      if (failure) throw new AppApiError()
      return { metric_values: { 'metrics.total_return': { value: null, unavailable_reason: 'missing' } } }
    } } },
    '../components/SectionCard': { SectionCard: 'section' },
    './CompositionControls': { useCompositionCopy: () => (_zh, en) => en },
  }, {
    URL: { createObjectURL: blob => { resources.push(blob); return 'blob:owned' },
      revokeObjectURL: url => resources.push(url) },
    document: { body: { appendChild: () => {} }, createElement: () => {
      const link = { click: () => downloads.push(link.download), remove: () => resources.push('removed') }
      return link
    } },
  })
  const tree = CompositionMetricExportControls({ runId: 'saved' })
  const buttons = tree.props.children.filter(child => child?.type === 'button')
  for (const button of buttons) {
    button.props.onClick()
    await new Promise(resolve => setImmediate(resolve))
  }
  assert.deepEqual(downloads, ['composition-metrics.json', 'composition-ai-data.json'])
  assert.deepEqual(calls, [['saved', 'export'], ['saved', 'ai-readable']])
  assert.equal(resources.filter(value => value === 'blob:owned').length, 2)
  assert.equal(resources.filter(value => value === 'removed').length, 2)
  assert.match(await resources[0].text(), /unavailable_reason/)
  failure = true
  buttons[0].props.onClick()
  await new Promise(resolve => setImmediate(resolve))
  assert.ok(updates.includes('Saved data rejected'))
  assert.equal(downloads.length, 2)
})

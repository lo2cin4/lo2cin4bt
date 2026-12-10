import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import ts from 'typescript'

const read = (path) => readFileSync(new URL(`../src/${path}`, import.meta.url), 'utf8')
const load = (path, dependencies, fetch = globalThis.fetch) => {
  const code = ts.transpileModule(read(path), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText
  const exports = {}
  new Function('exports', 'require', 'fetch', code)(exports, (id) => {
    assert.ok(id in dependencies, id)
    return dependencies[id]
  }, fetch)
  return exports
}

test('automatic model detection requires a key for cloud providers and runs for key-optional endpoints', () => {
  const { canDetectCopilotModels } = load('components/useCopilotModels.ts', { react: {}, '../api': {} })
  assert.equal(canDetectCopilotModels(true, true, ''), true)
  assert.equal(canDetectCopilotModels(false, false, ''), true)
  assert.equal(canDetectCopilotModels(true, false, '  abcdefgh '), true)
  assert.equal(canDetectCopilotModels(true, false, '  '), false)
  assert.match(read('components/useCopilotModels.ts'), /setTimeout\(\(\) => detect\(\), 600\)/)
  const drawer = read('components/CopilotDrawer.tsx')
  assert.equal([...drawer.matchAll(/onBlur=\{\(\) => detect\(\)\}/g)].length, 2)
  assert.match(drawer, /<select id="copilot-model"/)
  assert.match(drawer, /Custom model ID/)
  assert.match(drawer, /No model selected/)
  assert.match(drawer, /Enter API key to auto-detect models/)
  assert.match(drawer, /No Ollama models detected/)
  assert.doesNotMatch(drawer, /default_model|suggested_models/)
})

test('live detection selects the top model, keeps listed selections, and preserves manual input', () => {
  const { selectCopilotModel } = load('components/useCopilotModels.ts', { react: {}, '../api': {} })
  const models = ['newest-chat', 'older-chat', 'text-embedding'].map((id) => ({ id, label: id }))
  assert.equal(selectCopilotModel('', models, false), 'newest-chat')
  assert.equal(selectCopilotModel('previous-provider-model', models, false), 'newest-chat')
  assert.equal(selectCopilotModel('older-chat', models, false), 'older-chat')
  assert.equal(selectCopilotModel('manual-model', models, true), 'manual-model')
  assert.equal(selectCopilotModel('manual-model', [], false), 'manual-model')
  assert.equal(selectCopilotModel('', [], false), '')
  assert.match(read('components/CopilotDrawer.tsx'), /setModel\(\(current\) => selectCopilotModel\(current, catalog.models, manualModel\)\)/)
})

test('the models API posts the selected provider and supports cancellation', async () => {
  const signal = new AbortController().signal
  const payload = { provider_id: 'ollama', base_url: 'http://localhost:11434/v1' }
  const result = { ok: true, provider_id: 'ollama', source: 'live', count: 1,
    models: [{ id: 'local', label: 'local' }] }
  const { api } = load('api.ts', { './metricsSeriesDelivery': {} }, async (url, options) => {
    assert.equal(url, '/api/app/copilot/models')
    assert.equal(options.method, 'POST')
    assert.equal(options.signal, signal)
    assert.deepEqual(JSON.parse(options.body), payload)
    return Response.json(result)
  })
  assert.deepEqual(await api.copilotModels(payload, signal), result)
})

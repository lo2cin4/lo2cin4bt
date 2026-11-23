import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { readdir, readFile } from 'node:fs/promises'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const WEB_ROOT = path.resolve(__dirname, '..')
const SRC_ROOT = path.join(WEB_ROOT, 'src')
const require = createRequire(import.meta.url)

// Exhaustive set of Plotly trace types so any newly introduced trace in src/
// is caught by this test if it is not registered in plotlyBundle.ts.
const KNOWN_PLOTLY_TRACE_TYPES = new Set([
  'bar',
  'barpolar',
  'box',
  'candlestick',
  'carpet',
  'choropleth',
  'choroplethmap',
  'choroplethmapbox',
  'cone',
  'contour',
  'contourcarpet',
  'densitymap',
  'densitymapbox',
  'funnel',
  'funnelarea',
  'heatmap',
  'histogram',
  'histogram2d',
  'histogram2dcontour',
  'icicle',
  'indicator',
  'isosurface',
  'mesh3d',
  'ohlc',
  'parcats',
  'parcoords',
  'pie',
  'sankey',
  'scatter',
  'scatter3d',
  'scattercarpet',
  'scattergeo',
  'scattergl',
  'scattermap',
  'scattermapbox',
  'scatterpolar',
  'scatterpolargl',
  'scattersmith',
  'scatterternary',
  'splom',
  'streamtube',
  'sunburst',
  'surface',
  'table',
  'treemap',
  'violin',
  'volume',
  'waterfall',
])

async function walkSourceFiles(directory) {
  const entries = await readdir(directory, { withFileTypes: true })
  const nested = await Promise.all(
    entries.map(async (entry) => {
      const target = path.join(directory, entry.name)
      if (entry.isDirectory()) return walkSourceFiles(target)
      return /\.(?:ts|tsx)$/.test(entry.name) ? [target] : []
    }),
  )
  return nested.flat()
}

async function discoverUsedPlotlyTraceTypes() {
  const files = await walkSourceFiles(SRC_ROOT)
  const used = new Map()
  for (const file of files) {
    const relative = path.relative(WEB_ROOT, file).replace(/\\/g, '/')
    // Skip the bundle registry itself so it doesn't self-validate.
    if (relative === 'src/components/plotlyBundle.ts') continue
    const content = await readFile(file, 'utf8')
    const lines = content.split(/\r?\n/)
    lines.forEach((line, index) => {
      const typeExprPattern = /\btype\s*:\s*([^,}\n)]+)/g
      let match
      while ((match = typeExprPattern.exec(line)) !== null) {
        const expr = match[1]
        const literalPattern = /['"]([a-zA-Z0-9_-]+)['"]/g
        let literal
        while ((literal = literalPattern.exec(expr)) !== null) {
          const candidate = literal[1]
          if (KNOWN_PLOTLY_TRACE_TYPES.has(candidate)) {
            if (!used.has(candidate)) used.set(candidate, [])
            used.get(candidate).push(`${relative}:${index + 1}`)
          }
        }
      }
    })
  }
  return used
}

test('modular Plotly bundle registers every trace type used across src/', async () => {
  const bundlePath = path.join(SRC_ROOT, 'components', 'plotlyBundle.ts')
  const bundleSource = await readFile(bundlePath, 'utf8')

  // Verify plotly.js/lib/core + react-plotly.js/factory are used (not full plotly.js).
  assert.match(bundleSource, /['"]plotly\.js\/lib\/core['"]/)
  assert.match(bundleSource, /['"]react-plotly\.js\/factory['"]/)
  assert.doesNotMatch(bundleSource, /['"]plotly\.js-dist-min['"]/)

  // Extract registered trace modules imported from plotly.js/lib/<trace>
  const registered = new Set(['scatter']) // scatter is built into plotly.js/lib/core
  for (const match of bundleSource.matchAll(/['"]plotly\.js\/lib\/([a-z0-9_]+)['"]/g)) {
    if (match[1] !== 'core') {
      registered.add(match[1])
    }
  }

  const used = await discoverUsedPlotlyTraceTypes()
  assert.ok(used.size > 0, 'expected at least one Plotly trace type in src/')

  const missing = [...used.keys()].filter((traceType) => !registered.has(traceType)).sort()
  assert.deepEqual(
    missing,
    [],
    `Unregistered Plotly trace types found in src/: ${missing.map((t) => `${t} (${used.get(t).join(', ')})`).join('; ')}`,
  )

  // Verify every registered trace actually resolves in installed plotly.js/lib/<trace>
  for (const traceType of registered) {
    const resolved = require.resolve(`plotly.js/lib/${traceType}`, { paths: [WEB_ROOT] })
    assert.ok(resolved.endsWith(`${traceType}.js`), `expected plotly.js/lib/${traceType}.js to resolve`)
  }
})

test('LazyPlot delegates to the modular plotlyBundle without importing monolithic react-plotly.js directly', async () => {
  const lazyPlotSource = await readFile(path.join(SRC_ROOT, 'components', 'LazyPlot.tsx'), 'utf8')
  assert.match(lazyPlotSource, /import\(['"]\.\/plotlyBundle['"]\)/)
  assert.doesNotMatch(lazyPlotSource, /import\(['"]react-plotly\.js['"]\)/)
})

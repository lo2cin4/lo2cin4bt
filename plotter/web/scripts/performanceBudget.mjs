import { readFile, readdir, stat } from 'node:fs/promises'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const DEFAULT_BUDGET = Object.freeze({
  maxMainJavaScriptBytes: 270_000,
  maxChartJavaScriptBytes: 2_000_000,
  maxTotalJavaScriptBytes: 3_000_000,
  maxTotalCssBytes: 108_500, // Includes the 38px workbench titlebar and dock transitions.
})

const APPROVED_CHART_DEPENDENCIES = new Set([
  'plotly.js',
  'react-plotly.js',
])

const CHART_DEPENDENCY_PATTERNS = [
  /^@?plotly(?:[./-]|$)/i,
  /^@?echarts(?:[./-]|$)/i,
  /^chart\.js$/i,
  /^highcharts(?:[/-]|$)/i,
  /^apexcharts$/i,
  /^react-apexcharts$/i,
  /^recharts$/i,
  /^victory(?:[/-]|$)/i,
  /^vega(?:[/-]|$)/i,
  /^d3(?:[/-]|$)/i,
]

async function listFiles(directory) {
  const entries = await readdir(directory, { withFileTypes: true })
  const nested = await Promise.all(entries.map(async (entry) => {
    const target = path.join(directory, entry.name)
    return entry.isDirectory() ? listFiles(target) : [target]
  }))
  return nested.flat()
}

function isChartDependency(name) {
  return CHART_DEPENDENCY_PATTERNS.some((pattern) => pattern.test(name))
}

function collectRemoteAssets(html) {
  const remote = []
  const attributePattern = /\b(?:src|href)\s*=\s*["'](https?:\/\/[^"']+)["']/gi
  for (const match of html.matchAll(attributePattern)) {
    remote.push(match[1])
  }
  return remote
}

function failIfOver(label, actual, maximum) {
  if (actual > maximum) {
    throw new Error(`${label} budget exceeded: ${actual} bytes > ${maximum} bytes`)
  }
}

export async function verifyFrontendPerformanceBudget(rootDirectory, overrides = {}) {
  const budget = { ...DEFAULT_BUDGET, ...overrides }
  const packageJson = JSON.parse(
    await readFile(path.join(rootDirectory, 'package.json'), 'utf8'),
  )
  const dependencies = {
    ...(packageJson.dependencies ?? {}),
    ...(packageJson.devDependencies ?? {}),
  }
  const secondChartFrameworks = Object.keys(dependencies).filter(
    (name) => isChartDependency(name) && !APPROVED_CHART_DEPENDENCIES.has(name),
  )

  const distDirectory = path.join(rootDirectory, 'dist')
  const html = await readFile(path.join(distDirectory, 'index.html'), 'utf8')
  const remoteAssets = collectRemoteAssets(html)
  const violations = []
  if (remoteAssets.length > 0) {
    violations.push(`external asset references are forbidden: ${remoteAssets.join(', ')}`)
  }
  if (secondChartFrameworks.length > 0) {
    violations.push(`second chart framework is forbidden: ${secondChartFrameworks.join(', ')}`)
  }
  if (violations.length > 0) {
    throw new Error(violations.join('; '))
  }

  const files = await listFiles(path.join(distDirectory, 'assets'))
  const fileSizes = await Promise.all(files.map(async (file) => ({
    file,
    name: path.basename(file),
    bytes: (await stat(file)).size,
  })))
  const javascript = fileSizes.filter(({ name }) => name.endsWith('.js'))
  const css = fileSizes.filter(({ name }) => name.endsWith('.css'))
  const chartJavaScriptBytes = javascript
    .filter(({ name }) => /plotly/i.test(name))
    .reduce((total, file) => total + file.bytes, 0)
  const mainJavaScriptBytes = javascript
    .filter(({ name }) => /^index(?:-[^.]+)?\.js$/i.test(name))
    .reduce((total, file) => total + file.bytes, 0)
  const totalJavaScriptBytes = javascript.reduce((total, file) => total + file.bytes, 0)
  const totalCssBytes = css.reduce((total, file) => total + file.bytes, 0)

  if (chartJavaScriptBytes === 0) {
    throw new Error('approved local Plotly chart bundle is missing')
  }
  if (mainJavaScriptBytes === 0) {
    throw new Error('main JavaScript bundle is missing')
  }
  failIfOver('main JavaScript', mainJavaScriptBytes, budget.maxMainJavaScriptBytes)
  failIfOver('chart JavaScript', chartJavaScriptBytes, budget.maxChartJavaScriptBytes)
  failIfOver('total JavaScript', totalJavaScriptBytes, budget.maxTotalJavaScriptBytes)
  failIfOver('total CSS', totalCssBytes, budget.maxTotalCssBytes)

  return {
    chartFramework: 'plotly',
    remoteAssetCount: remoteAssets.length,
    mainJavaScriptBytes,
    chartJavaScriptBytes,
    totalJavaScriptBytes,
    totalCssBytes,
  }
}

async function main() {
  const root = path.resolve(process.argv[2] ?? process.cwd())
  const result = await verifyFrontendPerformanceBudget(root)
  process.stdout.write(`${JSON.stringify(result)}\n`)
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`)
    process.exitCode = 1
  })
}

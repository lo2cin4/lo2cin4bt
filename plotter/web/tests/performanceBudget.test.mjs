import assert from 'node:assert/strict'
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'

import { verifyFrontendPerformanceBudget } from '../scripts/performanceBudget.mjs'

async function createFixture({
  dependencies = {
    'plotly.js': '^3.5.0',
    'react-plotly.js': '^2.6.0',
  },
  html = '<script type="module" src="/assets/index.js"></script>',
  mainBytes = 200,
  chartBytes = 400,
} = {}) {
  const root = await mkdtemp(path.join(tmpdir(), 'lo2cin4bt-web-budget-'))
  await mkdir(path.join(root, 'dist', 'assets'), { recursive: true })
  await writeFile(path.join(root, 'package.json'), JSON.stringify({ dependencies }))
  await writeFile(path.join(root, 'dist', 'index.html'), html)
  await writeFile(path.join(root, 'dist', 'assets', 'index.js'), 'x'.repeat(mainBytes))
  await writeFile(path.join(root, 'dist', 'assets', 'react-plotly.js'), 'x'.repeat(chartBytes))
  return root
}

test('accepts the local Plotly-only build within the resource budget', async () => {
  const root = await createFixture()
  try {
    const result = await verifyFrontendPerformanceBudget(root, {
      maxMainJavaScriptBytes: 300,
      maxChartJavaScriptBytes: 500,
      maxTotalJavaScriptBytes: 800,
    })
    assert.equal(result.chartFramework, 'plotly')
    assert.equal(result.remoteAssetCount, 0)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

test('rejects an external CDN or a second chart framework', async () => {
  const root = await createFixture({
    dependencies: {
      'plotly.js': '^3.5.0',
      'react-plotly.js': '^2.6.0',
      echarts: '^5.6.0',
    },
    html: '<script src="https://cdn.example/chart.js"></script>',
  })
  try {
    await assert.rejects(
      verifyFrontendPerformanceBudget(root),
      /external asset|second chart framework/i,
    )
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

test('rejects re-introducing the monolithic plotly.js-dist-min dependency', async () => {
  const root = await createFixture({
    dependencies: {
      'plotly.js-dist-min': '^3.5.0',
      'react-plotly.js': '^2.6.0',
    },
  })
  try {
    await assert.rejects(
      verifyFrontendPerformanceBudget(root),
      /second chart framework is forbidden: plotly\.js-dist-min/i,
    )
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

test('rejects a chart bundle that grows beyond its accepted ceiling', async () => {
  const root = await createFixture({ chartBytes: 501 })
  try {
    await assert.rejects(
      verifyFrontendPerformanceBudget(root, {
        maxMainJavaScriptBytes: 300,
        maxChartJavaScriptBytes: 500,
        maxTotalJavaScriptBytes: 800,
      }),
      /chart JavaScript budget/i,
    )
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

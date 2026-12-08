import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

const source = readFileSync(new URL('../src/chartTheme.ts', import.meta.url), 'utf8')
const { outputText } = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2020 },
})
const { makeChartLayout } = await import('data:text/javascript;base64,' + Buffer.from(outputText).toString('base64'))

test('horizontal legends reserve space above the plot and date titles stay below it', () => {
  for (const [xTitle, margin] of [
    ['Date', undefined],
    ['日期', { l: 38, r: 8, t: 10, b: 36 }],
    ['Time (UTC)', { l: 60, r: 20, t: 52, b: 55 }],
  ]) {
    const layout = makeChartLayout({ xTitle, margin, legend: { orientation: 'h' } })
    assert.equal(layout.legend.x, 0)
    assert.equal(layout.legend.xanchor, 'left')
    assert.ok(layout.legend.y > 1)
    assert.equal(layout.legend.yanchor, 'bottom')
    assert.ok(layout.margin.t >= Math.max(44, margin?.t ?? 0))
    assert.notEqual(layout.margin.autoexpand, false)
    assert.equal(layout.xaxis.title.text, xTitle)
    assert.ok(layout.xaxis.title.standoff > 0)
    assert.equal(layout.xaxis.automargin, true)
    if (margin) assert.equal(layout.margin.b, margin.b)
  }
})

test('hidden and vertical legends leave the requested chart margins intact', () => {
  const margin = { l: 70, r: 70, t: 24, b: 58 }
  for (const options of [
    { legend: { orientation: 'v' } },
    { legend: { orientation: 'h' }, showlegend: false },
  ]) {
    assert.deepEqual(makeChartLayout({ ...options, margin }).margin, margin)
  }
})

import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'

test('portfolio overview shows saved Sortino and Calmar from selected summary', () => {
  const source = readFileSync(new URL('../src/pages/MetricsOverviewPage.tsx', import.meta.url), 'utf8')
  const branch = source.slice(source.indexOf('function PortfolioMetricsOverview('))
  assert.match(branch, /selectedRun\?\.summary \|\| selectedRow/)
  const headline = branch.slice(branch.indexOf('const headlineKpis = ['), branch.indexOf('const headlineToneClass'))
  assert.match(headline, /\['Sortino', 'sortino'\]/)
  assert.match(headline, /\['Calmar', 'calmar'\]/)
  assert.match(branch, /portfolioMetricDisplay\(summary, key\)/)
})

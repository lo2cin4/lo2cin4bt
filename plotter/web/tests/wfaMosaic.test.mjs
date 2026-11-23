import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'

const source = readFileSync(new URL('../src/pages/WFAPage.tsx', import.meta.url), 'utf8')
test('WFA uses shared and capture mosaic for identities and parameters', () => {
  assert.match(source, /shareMosaicMode\) \|\| search\.captureMosaic === '1'/)
  assert.match(source, /redactValues mosaic=\{mosaic\}/)
  assert.equal((source.match(/wfa-results-page\$\{mosaic \? ' share-mosaic-mode' : ''\}/g) || []).length, 2)
  assert.match(source, /mosaic \? <p className="muted">\{wf\('策略設定已遮罩'/)
  assert.match(source, /name: mosaic \? `\$\{wf\('參數'/)
  assert.match(source, /yaxis: \{ showticklabels: !mosaic \}/)
  assert.match(source, /mosaic \? '' : `\$\{(?:escapePlotlyText\()?key\)?\}: %\{y\}/)
})
test('WFA asset labels share one stable mapping and chart values stay intact', () => {
  assert.match(source, /const assetLabel = \(asset: string\)/)
  assert.match(source, /name: assetLabel\(asset\)/)
  assert.match(source, /x: portfolioAssetSummary\.map\(\(item\) => assetLabel\(item\.asset\)\)/)
  assert.match(source, /y: portfolioAssetSummary\.map\(\(item\) => item\.return_contribution\)/)
})

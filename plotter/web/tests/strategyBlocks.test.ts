import assert from 'node:assert/strict'
import test from 'node:test'
import { blockTitle, filterBlocks, type StrategyBlock } from '../src/pages/strategyBlocks.ts'

const blocks: StrategyBlock[] = [
  { id: 'FirstBreakout', name: 'First breakout', zh: '首次突破', surface: 'configuration',
    kind: 'contract', path: 'allocation', fragment: { signal_field: 'edge' }, description: 'Use indicator.formula.' },
  { id: 'indicator.formula', name: 'Formula', surface: 'operation', kind: 'indicator',
    path: 'computed_fields[]', usage_sites: ['multi_asset.indicators'] },
  { id: 'cross_asset.ratio', name: 'Cross-asset ratio', surface: 'operation', kind: 'cross_asset',
    path: 'computed_fields[]', fragment: { numerator_symbol: 'XLY', denominator_symbol: 'XLP' } },
  { id: 'cross_asset.spread', name: 'Cross-asset spread', surface: 'operation', kind: 'cross_asset',
    path: 'computed_fields[]', fragment: { left_symbol: 'XLY', right_symbol: 'XLP' } },
  { id: 'data.panel_pit', name: 'Point-in-time panel', surface: 'operation', kind: 'data',
    path: 'data.panel_pit', description: 'Pin panel_pit.v1 by SHA-256.' },
  { id: 'composition_correlation_matrix.v1', name: 'Strategy correlation matrix', surface: 'result',
    kind: 'diagnostic', path: 'result', fields: ['spearman'] },
]

test('catalog resolves exact IDs before mentions and searches bilingual labels, sites and keys', () => {
  const first = (search: string) => filterBlocks(blocks, search, '')[0]?.id
  assert.equal(first('INDICATOR.FORMULA'), 'indicator.formula')
  assert.equal(first('公式'), 'indicator.formula')
  assert.equal(first('跨資產比率'), 'cross_asset.ratio')
  assert.equal(first('跨資產價差'), 'cross_asset.spread')
  assert.equal(first('denominator_symbol'), 'cross_asset.ratio')
  assert.equal(first('multi_asset.indicators'), 'indicator.formula')
  assert.equal(first('signal field'), 'FirstBreakout')
  assert.equal(first('首次突破'), 'FirstBreakout')
  assert.equal(first('panel_pit.v1'), 'data.panel_pit')
  assert.equal(first('歷史成分股'), 'data.panel_pit')
  assert.equal(blockTitle(blocks[0], false), 'First breakout')
  assert.equal(first('unknown'), undefined)
})

test('catalog keeps composition diagnostics out of configuration fragments', () => {
  assert.equal(filterBlocks(blocks, '', '').length, blocks.length)
  assert.equal(filterBlocks(blocks, 'Spearman', 'result')[0].fragment, undefined)
  assert.deepEqual(filterBlocks(blocks, 'Spearman', 'operation'), [])
  assert.deepEqual(filterBlocks(blocks, '', 'configuration'), [blocks[0]])
})

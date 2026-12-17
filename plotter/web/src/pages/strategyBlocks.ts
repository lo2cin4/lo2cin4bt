export type StrategyBlock = {
  id: string
  name: string
  zh?: string
  kind: string
  surface: 'operation' | 'configuration' | 'template' | 'result'
  path: string
  aliases?: string[]
  usage_sites?: string[]
  availability?: string
  earliest_trade?: string
  description?: string
  warnings?: string[]
  params_schema?: Record<string, unknown>
  fields?: string[]
  fragment?: unknown
}

const terms: Record<string, string> = {
  'cross_asset.ratio': '跨資產比率',
  'cross_asset.spread': '跨資產價差',
  'indicator.formula': '公式指標',
  'position.hold_sessions': '持有交易日數',
  'data.panel_pit': '時點基本面資料與歷史成分股',
  'execution.overlapping_tranches': '重疊事件分批持倉',
  'cost_model.liquidity_impact': '流動性價格衝擊',
  'rebalance.partial_adjustment_rate': '每月部分再平衡',
  'selection.reference_subset': '參考組分界',
  'selection.second_rank': '雙排名重疊',
  'allocation.market_cap': '市值加權',
  'allocation.score_proportional': '分數加權',
  'allocation.capped_inverse_volatility': '設上限的波動率倒數加權',
  'allocation.ledoit_wolf_max_sharpe': 'Ledoit–Wolf 最大夏普比率',
  'calendar.quarter_start': '季初',
}

export function blockTitle(block: StrategyBlock, zh: boolean) {
  return zh ? block.zh || terms[block.id] || block.name : block.name
}

function normalize(text: string) {
  return text.toLowerCase().replace(/[_\s–-]+/g, ' ').trim()
}

export function filterBlocks(blocks: StrategyBlock[], search: string, surface: string) {
  const query = normalize(search)
  return blocks.filter(block => {
    if (surface && surface !== block.surface) return false
    if (!query) return true
    const text = [block.id, block.name, blockTitle(block, true), block.path, block.description,
      block.kind, block.aliases, block.usage_sites, block.fields, JSON.stringify(block.fragment)].join(' ')
    return normalize(text).includes(query)
  }).sort((a, b) => Number(normalize(b.id) === query) - Number(normalize(a.id) === query))
}

export type PortfolioSortKey = 'sharpe' | 'rebalance_count' | 'avg_gross_exposure' | 'total_return' | 'max_drawdown'
export type PortfolioSortDirection = 'asc' | 'desc'
export type MetricsLanguage = 'en' | 'zh-Hant'

export function metricHasFiniteValue(rows: readonly Record<string, unknown>[], key: string): boolean {
  return rows.some(row => typeof row[key] === 'number' && Number.isFinite(row[key]))
}

export function loadAllBacktestButtonLabel(language: MetricsLanguage, showingAll: boolean): string {
  if (showingAll) return language === 'zh-Hant' ? '只顯示前 20' : 'Top 20 Only'
  return language === 'zh-Hant' ? '載入全部回測結果' : 'Load All Backtest Results'
}

export type PortfolioTableRow = {
  backtest_id?: string
  label?: string
  sharpe?: number | string | null
  rebalance_count?: number | string | null
  avg_gross_exposure?: number | string | null
  avg_cash_weight?: number | string | null
  total_return?: number | string | null
  max_drawdown?: number | string | null
  [key: string]: unknown
}

const numericValue = (row: PortfolioTableRow, key: PortfolioSortKey): number | null => {
  if (key === 'avg_gross_exposure') {
    if (row.avg_gross_exposure === null || row.avg_gross_exposure === undefined || row.avg_gross_exposure === '') {
      if (row.avg_cash_weight === null || row.avg_cash_weight === undefined || row.avg_cash_weight === '') return null
      const cash = Number(row.avg_cash_weight)
      return Number.isFinite(cash) ? 1 - cash : null
    }
    const explicit = Number(row.avg_gross_exposure)
    if (Number.isFinite(explicit)) return explicit
    const cash = Number(row.avg_cash_weight)
    return Number.isFinite(cash) ? 1 - cash : null
  }
  if (row[key] === null || row[key] === undefined || row[key] === '') return null
  const value = Number(row[key])
  return Number.isFinite(value) ? value : null
}

const stableRowKey = (row: PortfolioTableRow): string =>
  `${String(row.backtest_id || '')}\u0000${String(row.label || '')}`

export function sortPortfolioRows(
  rows: readonly PortfolioTableRow[],
  key: PortfolioSortKey = 'sharpe',
  direction: PortfolioSortDirection = 'desc',
): PortfolioTableRow[] {
  return rows
    .map((row, index) => ({ row, index, value: numericValue(row, key) }))
    .sort((left, right) => {
      const leftMissing = left.value === null
      const rightMissing = right.value === null
      if (leftMissing !== rightMissing) return leftMissing ? 1 : -1
      if (left.value !== null && right.value !== null && left.value !== right.value) {
        const result = left.value < right.value ? -1 : 1
        return direction === 'asc' ? result : -result
      }
      const stableResult = stableRowKey(left.row).localeCompare(stableRowKey(right.row))
      return stableResult || left.index - right.index
    })
    .map(({ row }) => row)
}

const SORT_LABELS: Record<PortfolioSortKey, string> = {
  sharpe: 'Sharpe',
  rebalance_count: 'Checkpoints',
  avg_gross_exposure: 'Exposure',
  total_return: 'Total Return',
  max_drawdown: 'Max Drawdown',
}

export function portfolioSortLabel(key: PortfolioSortKey, direction: PortfolioSortDirection): string {
  return `Sort ${SORT_LABELS[key]} ${direction === 'asc' ? 'ascending' : 'descending'}`
}

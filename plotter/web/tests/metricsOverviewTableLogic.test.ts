import { strict as assert } from 'node:assert'
import {
  sortPortfolioRows,
  portfolioSortLabel,
  loadAllBacktestButtonLabel,
} from '../src/pages/metricsOverviewTableLogic.ts'

const rows = [
  { backtest_id: 'b', sharpe: null, rebalance_count: 5, total_return: 0.2, max_drawdown: -0.3, avg_gross_exposure: 0.4 },
  { backtest_id: 'a', sharpe: 1.2, rebalance_count: 3, total_return: 0.1, max_drawdown: -0.2, avg_gross_exposure: 0.5 },
  { backtest_id: 'c', sharpe: 1.2, rebalance_count: 4, total_return: 0.3, max_drawdown: -0.1, avg_gross_exposure: 0.6 },
]

assert.deepEqual(sortPortfolioRows(rows, 'sharpe', 'desc').map((row) => row.backtest_id), ['a', 'c', 'b'])
assert.deepEqual(sortPortfolioRows(rows, 'sharpe', 'asc').map((row) => row.backtest_id), ['a', 'c', 'b'])
assert.deepEqual(sortPortfolioRows(rows, 'total_return', 'desc').map((row) => row.backtest_id), ['c', 'b', 'a'])
assert.equal(portfolioSortLabel('sharpe', 'desc'), 'Sort Sharpe descending')
assert.equal(portfolioSortLabel('max_drawdown', 'asc'), 'Sort Max Drawdown ascending')
assert.equal(loadAllBacktestButtonLabel('zh-Hant', false), '載入全部回測結果')
assert.equal(loadAllBacktestButtonLabel('en', false), 'Load All Backtest Results')
assert.equal(loadAllBacktestButtonLabel('zh-Hant', true), '只顯示前 20')

import {SelectedCashCycles} from '../components/SelectedCashCycles'
import { useEffect, useMemo, useState } from 'react'
import { useNavigate, useRouterState } from '../routing'
import { useQueries, useQuery } from '@tanstack/react-query'

import { api } from '../api'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Language, useCopy } from '../i18n'
import { BenchmarkToggleButton } from '../components/BenchmarkToggleButton'
import { InfoHint } from '../components/InfoHint'
import { ResultSource } from '../components/ResultSources'
import { Plot, preloadPlotly } from '../components/LazyPlot'
import { MetricsSeriesConfirmDialog } from '../components/MetricsSeriesConfirmDialog'
import { MissingState } from '../components/MissingState'
import { SectionCard } from '../components/SectionCard'
import { SelectedNativeAnalysis,useSelectedCandidateDetail } from '../components/SelectedNativeAnalysis'
import { localizeStrategyRuleValue } from '../components/StrategyRulesPanel'
import { TimeContextPanel } from '../components/TimeContextPanel'
import { TradeMarkerInfoPanel } from '../components/TradeMarkerInfoPanel'
import { TradeMarkersToggleButton } from '../components/TradeMarkersToggleButton'
import { useAppStore } from '../store'
import { savedStrategySummaryValue, removePositionStateDefaultWeight } from '../strategyPresentation'
import {
  PinnedTradeMarker,
  buildTradeMarkerTraces,
  pinnedTradeMarkerFromPlotClick,
} from '../tradeMarkers'
import { benchmarkDisplayLabel, dataHealthLabel } from '../uiVocabulary'
import {
  shouldConfirmMetricsSeriesSelection,
  uniqueMetricsSeriesIds,
} from '../metricsSeriesDelivery'
import {
  PortfolioSortDirection,
  PortfolioSortKey,
  sortPortfolioRows,
  portfolioSortLabel,
  loadAllBacktestButtonLabel,
} from './metricsOverviewTableLogic'

const CORE_KPIS = [
  ['CAGR', 'cagr'],
  ['Total Return', 'total_return'],
  ['Sharpe', 'sharpe'],
  ['Sortino', 'sortino'],
  ['Calmar', 'calmar'],
  ['MDD', 'max_drawdown'],
  ['Win Rate', 'win_rate'],
  ['Profit Factor', 'profit_factor'],
  ['Trade Count', 'trade_count'],
] as const

const ADVANCED_KPIS = [
  ['Alpha', 'alpha'],
  ['Beta', 'beta'],
  ['Annualized Std', 'annualized_std'],
  ['Average Drawdown', 'average_drawdown'],
  ['Recovery Factor', 'recovery_factor'],
  ['Information Ratio', 'information_ratio'],
  ['Exposure Time', 'exposure_time'],
  ['Avg Trade Return', 'avg_trade_return'],
  ['Max Consecutive Losses', 'max_consecutive_losses'],
  ['Max Holding Period Ratio', 'max_holding_period_ratio'],
  ['Excess Return vs BAH', 'excess_return'],
  ['BAH Total Return', 'bah_total_return'],
  ['BAH CAGR', 'bah_cagr'],
  ['BAH Sharpe', 'bah_sharpe'],
  ['BAH Calmar', 'bah_calmar'],
  ['BAH Max Drawdown', 'bah_max_drawdown'],
] as const

const CATEGORY_OBJECTIVES: Record<string, { label: string; key: string }> = {
  top_3_sharpe: { label: 'Sharpe', key: 'sharpe' },
  top_3_return: { label: 'Return', key: 'total_return' },
  top_3_cagr: { label: 'CAGR', key: 'cagr' },
  top_3_calmar: { label: 'Calmar', key: 'calmar' },
  top_3_sortino: { label: 'Sortino', key: 'sortino' },
  top_3_recovery_factor: { label: 'Recovery Factor', key: 'recovery_factor' },
  top_3_information_ratio: { label: 'Information Ratio', key: 'information_ratio' },
  top_3_profit_factor: { label: 'Profit Factor', key: 'profit_factor' },
  top_3_lowest_mdd: { label: 'MDD', key: 'max_drawdown' },
  top_3_excess_return: { label: 'Excess Return', key: 'excess_return' },
}

const sameStringArray = (left: string[], right: string[]) =>
  left.length === right.length && left.every((value, index) => value === right[index])

function PortfolioSortableHeader({
  label,
  sortKey,
  activeKey,
  direction,
  onChange,
}: {
  label: any
  sortKey: PortfolioSortKey
  activeKey: PortfolioSortKey
  direction: PortfolioSortDirection
  onChange: (key: PortfolioSortKey) => void
}) {
  const active = activeKey === sortKey
  return (
    <th aria-sort={active ? (direction === 'asc' ? 'ascending' : 'descending') : 'none'}>
      <button
        type="button"
        className="table-sort-button"
        aria-label={portfolioSortLabel(sortKey, active ? direction : 'desc')}
        aria-pressed={active}
        onClick={() => onChange(sortKey)}
      >
        <span>{label}</span>
        <span className="table-sort-indicator" aria-hidden="true">
          {active ? (direction === 'asc' ? '↑' : '↓') : '↕'}
        </span>
      </button>
    </th>
  )
}

type EquityScale = 'linear' | 'log'

const PERCENT_METRIC_KEYS = new Set([
  'total_return',
  'cagr',
  'max_drawdown',
  'intraday_max_drawdown',
  'mdd',
  'average_drawdown',
  'annualized_std',
  'std',
  'exposure_time',
  'avg_trade_return',
  'win_rate',
  'bah_total_return',
  'bah_cagr',
  'bah_max_drawdown',
  'excess_return',
  'avg_gross_exposure',
  'avg_turnover',
  'trade_cost_drag',
])

const COUNT_METRIC_KEYS = new Set([
  'trade_count',
  'rebalance_count',
  'active_rebalance_count',
  'scheduled_rebalances',
  'trade_events',
])

const zhLabelMap: Record<string, string> = {
  '10 / page': '每頁 10 筆',
  '20 / page': '每頁 20 筆',
  '50 / page': '每頁 50 筆',
  '100 / page': '每頁 100 筆',
  Backtest: '回測',
  Heatmap: '熱圖',
  'Current Selection': '目前選取',
  'Backtest Window': '回測區間',
  'Ranking Basis': '排名依據',
  'Trades / Win Rate': '交易次數 / 勝率',
  'Actual Fills': '模擬成交',
  'Observation End': '觀測結束',
  'Excess vs BAH': '與買入持有的報酬差',
  'Primary KPI': '主要指標',
  'Strategy Rules': '策略規則',
  'Strategy Logic': '策略邏輯',
  'Run Health': '執行健康度',
  'Trade Quality': '交易品質',
  'Risk & Stability': '風險與穩定度',
  'Benchmark Context': '基準比較',
  'Show Advanced Raw Metrics': '顯示進階原始指標',
  Entry: '入場',
  Exit: '出場',
  'Search Domain': '搜尋範圍',
  Universe: '標的範圍',
  Mode: '模式',
  Trigger: '觸發條件',
  Selection: '選取條件',
  Execution: '執行方式',
  Benchmark: '基準',
  'Benchmark Return': '基準報酬',
  'Active Rebalances': '有效再平衡',
  Checkpoints: '檢查點',
  'Avg Holdings': '平均持倉數',
  'Avg Exposure': '平均曝險',
  'Avg Turnover': '平均換手率',
  'Data Health': '資料健康度',
  'Effective Start': '有效開始日期',
  'Loaded Assets': '已載入標的',
  'Trade Events': "交易紀錄數",
  Sharpe: '夏普比率',
  Return: '報酬',
  'Total Return': '總報酬',
  CAGR: '年化報酬',
  Calmar: '卡瑪比率',
  MDD: '最大回撤',
  'Max Drawdown': '最大回撤',
  'Intraday Max Drawdown': '日內最大回撤',
  'Win Rate': '勝率',
  Trades: '交易次數',
  Exposure: '曝險',
  'Profit Factor': '獲利因子',
  Sortino: '索提諾比率',
  'Average Drawdown': '平均回撤',
  'Annualized Std': '年化波動率',
  'Exposure Time': '曝險時間',
  'Avg Trade Return': '平均交易報酬',
  'Recovery Factor': '恢復因子',
  'Excess Return': '與基準的報酬差',
  'Excess Return vs BAH': '與買入持有的報酬差',
  'BAH Total Return': '基準總報酬',
  'BAH CAGR': '基準年化報酬',
  'BAH Sharpe': '基準夏普比率',
  'BAH Calmar': '基準卡瑪比率',
  'BAH Max Drawdown': '基準最大回撤',
  'Information Ratio': '資訊比率',
  'Max Consecutive Losses': '最長連敗',
  'Max Holding Period Ratio': '最長持有期比例',
}

const labelText = (language: Language, label: string) => (language === 'zh-Hant' ? zhLabelMap[label] || label : label === 'Actual Fills' ? 'Simulated fills' : label.replace(/^BAH /,'Benchmark '))
const logicKindLabel = (language: Language, kind: string) => {
  if (language !== 'zh-Hant') return kind
  const actionMatch = kind.match(/^Action(?:\s+(\d+))?$/)
  if (actionMatch) return actionMatch[1] ? `執行步驟 ${actionMatch[1]}` : '執行步驟'
  return ({
    Universe: '標的範圍',
    Indicator: '指標計算',
    Signal: '訊號',
    Selection: '選股規則',
    Allocation: '配置規則',
    Rebalance: '再平衡規則',
    Execution: '成交方式',
    Action: '執行步驟',
    Risk: '風險限制',
    Costs: '交易成本',
    Parameters: '參數範圍',
  } as Record<string, string>)[kind] || kind
}
const logicDetailText = (language: Language, detail: string) => {
  if (language !== 'zh-Hant') return detail
  return detail
    .replace(/current session open \(pre-scheduled initialization or rebalance\)/gi, '預設初始化或再平衡，於當期開市執行')
    .replace(/current session close \(pre-scheduled initialization or rebalance\)/gi, '預先安排再平衡，於當期收市執行')
    .replace(/current session open \(calendar event known before session\)/gi, '日曆事件在開市前已知，於當期開市執行')
    .replace(/current session close \(calendar event known before session\)/gi, '日曆事件在開市前已知，於當期收市執行')
    .replace(/1 bar after signal at open/gi, '訊號後一個交易時段，於下一期開市執行')
    .replace(/1 bar after signal at close/gi, '訊號後一個交易時段，於下一期收市執行')
    .replace(/([a-z0-9_]+) bars after signal at open/gi, '訊號後 $1 個交易時段，於開市執行')
    .replace(/([a-z0-9_]+) bars after signal at close/gi, '訊號後 $1 個交易時段，於收市執行')
    .replace(/execution timing:/gi, '執行時點：')
    .replace(/indicator\.momentum/gi, '動能指標')
    .replace(/indicator\.sma/gi, '簡單移動平均線')
    .replace(/calendar\.nth weekday of month/gi, '每月第 N 個指定星期日')
    .replace(/calendar\.first session/gi, '回測首個交易日')
    .replace(/calendar\.every session/gi, '每個交易時段')
    .replace(/calendar\.year start/gi, '每年首個交易時段')
    .replace(/session\.same session close/gi, '同一交易時段收市')
    .replace(/fixed weights/gi, '固定權重')
    .replace(/equal weight/gi, '等權配置')
    .replace(/position state/gi, '按持倉狀態配置')
    .replace(/keep unallocated cash/gi, '未配置部分保留現金')
    .replace(/set target weights/gi, '設定目標權重')
    .replace(/signal close for next bar/gi, '收市確認訊號，下一時段執行')
    .replace(/price: close to close/gi, '計價方式：收市價至收市價')
    .replace(/timing:/gi, '執行時點：')
    .replace(/signal: rebalance/gi, '觸發基準：再平衡')
    .replace(/signal: entry/gi, '觸發／計時基準：入場訊號')
    .replace(/signal: exit/gi, '觸發／計時基準：出場訊號')
    .replace(/position policy:/gi, '持倉訊號規則：')
    .replace(/on entry signal while holding:/gi, '持倉期間再出現入場訊號：')
    .replace(/reset timer/gi, '重設持有期計時')
    .replace(/ignore new signal/gi, '忽略新訊號')
    .replace(/offset bars:/gi, '延後交易時段：')
    .replace(/price: open/gi, '價格：開市價')
    .replace(/price: close/gi, '價格：收市價')
    .replace(/action: enter/gi, '動作：建立持倉')
    .replace(/action: exit/gi, '動作：退出持倉')
    .replace(/action: flatten/gi, '動作：平掉全部持倉')
    .replace(/action:/gi, '動作：')
    .replace(/weights:/gi, '目標權重：')
    .replace(/target weight:/gi, '持倉目標權重：')
    .replace(/ordinal:/gi, '次序：')
    .replace(/weekday: friday/gi, '星期：星期五')
    .replace(/crosses above/gi, '向上穿越')
    .replace(/crosses below/gi, '向下穿越')
    .replace(/right field:/gi, '比較欄位：')
    .replace(/rank by:\s*adjusted momentum score/gi, '排名依據：調整後動能分數')
    .replace(/rank by:/gi, '排名依據：')
    .replace(/rank order: desc/gi, '排名順序：由高至低')
    .replace(/rank order: asc/gi, '排名順序：由低至高')
    .replace(/long top n:\s*([0-9]+)/gi, '做多：選取最強 $1 項')
    .replace(/short bottom n:\s*([0-9]+)/gi, '做空：選取最弱 $1 項')
    .replace(/tie breaker:\s*symbol/gi, '同分處理：按資產代號排序')
    .replace(/tie breaker:/gi, '同分處理：')
    .replace(/top n:/gi, '選取最強項數：')
    .replace(/position limit:/gi, '每項最高權重：')
    .replace(/source: close/gi, '資料來源：收市價')
    .replace(/period:/gi, '計算期數：')
    .replace(/field:/gi, '欄位：')
    .replace(/value:/gi, '門檻：')
    .replace(/transaction cost:/gi, '交易費率：')
    .replace(/slippage:/gi, '滑價：')
    .replace(/max positions:/gi, '最多持倉數：')
    .replace(/max gross exposure:/gi, '最高總曝險：')
    .replace(/long short: long only/gi, '持倉方向：只做多')
    .replace(/long short: market neutral/gi, '持倉方向：市場中性')
    .replace(/allow short: no/gi, '允許沽空：否')
    .replace(/allow short: yes/gi, '允許沽空：是')
    .replace(/method:/gi, '方法：')
    .replace(/cash policy:/gi, '現金規則：')
    .replace(/trigger: op:/gi, '觸發條件：')
    .replace(/op:/gi, '條件：')
    .replace(/;\s*/g, '；')
}
const pageSizeText = (language: Language, size: number) => (language === 'zh-Hant' ? `每頁 ${size} 筆` : `${size} / page`)
const pageText = (language: Language, page: number, totalPages: number) =>
  language === 'zh-Hant' ? `第 ${page} / ${totalPages} 頁` : `Page ${page} / ${totalPages}`
const thresholdText = (language: Language, label: string) => `${labelText(language, label)} ≥ `

const metricHelp: Record<string, Record<Language, string>> = {
  'Actual Fills': {
    en: 'Saved simulated fills. One order can have multiple fills; this is not a trade or completed-cycle count.',
    'zh-Hant': '保存的模擬成交筆數；一筆委託可有多筆成交，不等同交易或已平倉交易數。',
  },
  'Observation End': {
    en: 'End time of the saved observations; it does not identify the last fill.',
    'zh-Hant': '保存曲線的觀測結束時間；不代表最後成交時間。',
  },
  'Total Return': {
    en: 'Total percentage gain or loss over the selected backtest period after the configured cost and slippage assumptions.',
    'zh-Hant': '選定回測期間內的總百分比盈虧，已按目前設定的成本與滑價假設計算。',
  },
  Alpha: {
    en: 'Return not explained by the benchmark in the model used by this metrics payload.',
    'zh-Hant': '在此指標資料使用的模型中，未能由基準解釋的報酬。',
  },
  Beta: {
    en: 'Sensitivity of the strategy return to the benchmark return.',
    'zh-Hant': '策略報酬相對基準報酬的敏感度。',
  },
  Return: {
    en: 'Total percentage gain or loss for the selected result.',
    'zh-Hant': '選定結果的總百分比盈虧。',
  },
  CAGR: {
    en: 'Annualized compound growth rate. Use it for scale, not as a promise of future return.',
    'zh-Hant': '年化複合成長率，用於比較報酬，不代表未來表現。',
  },
  Sharpe: {
    en: 'Return relative to volatility. Higher can be better, but only if the data and assumptions are sound.',
    'zh-Hant': '報酬相對波動的比率；數值較高通常較好，但前提是資料與假設可靠。',
  },
  Sortino: {
    en: 'Return relative to downside volatility. It focuses on harmful volatility rather than all volatility.',
    'zh-Hant': '報酬相對下行波動的比率；重點是不利波動，而不是所有波動。',
  },
  Calmar: {
    en: 'CAGR divided by absolute max drawdown. It links growth to drawdown pressure.',
    'zh-Hant': '年化報酬除以最大回撤絕對值，用來連結成長與資金壓力。',
  },
  MDD: {
    en: 'Maximum drawdown: the worst peak-to-trough equity decline in the selected period.',
    'zh-Hant': '最大回撤：選定期間內資金曲線由高位跌至低位的最大跌幅。',
  },
  'Max Drawdown': {
    en: 'Maximum drawdown: the worst peak-to-trough equity decline in the selected period.',
    'zh-Hant': '最大回撤：選定期間內資金曲線由高位跌至低位的最大跌幅。',
  },
  'Intraday Max Drawdown': {
    en: 'Worst peak-to-trough decline across the full execution-bar equity path. Headline annualized metrics still use session-close returns.',
    'zh-Hant': '按完整 execution-bar 資金路徑計算的最差高位至低位跌幅；主年化指標仍以每個 session 的日結回報計算。',
  },
  'Win Rate': {
    en: 'Share of closed trades that ended profitable when closed-trade records are available.',
    'zh-Hant': '有已平倉交易紀錄時，錄得盈利的交易比例。',
  },
  Benchmark: {
    en: 'Reference buy-and-hold or comparison series used for context, not a guarantee of strategy quality.',
    'zh-Hant': '用作比較背景的買入持有或參考序列，不是策略品質保證。',
  },
  Checkpoints: {
    en: 'Number of portfolio checkpoints or rebalance snapshots recorded by the run.',
    'zh-Hant': '此執行結果記錄到的投資組合檢查點或再平衡快照數。',
  },
  'Benchmark Return': {
    en: 'Return from the benchmark series over the comparable period.',
    'zh-Hant': '基準序列在可比較期間內的報酬。',
  },
  'BAH Total Return': {
    en: 'Buy-and-hold benchmark total return over the comparable period.',
    'zh-Hant': '買入持有基準在可比較期間內的總報酬。',
  },
  'BAH CAGR': {
    en: 'Buy-and-hold benchmark annualized growth rate.',
    'zh-Hant': '買入持有基準的年化成長率。',
  },
  'BAH Sharpe': {
    en: 'Buy-and-hold benchmark Sharpe ratio.',
    'zh-Hant': '買入持有基準的夏普比率。',
  },
  'BAH Calmar': {
    en: 'Buy-and-hold benchmark Calmar ratio.',
    'zh-Hant': '買入持有基準的卡瑪比率。',
  },
  'BAH Max Drawdown': {
    en: 'Buy-and-hold benchmark maximum drawdown.',
    'zh-Hant': '買入持有基準的最大回撤。',
  },
  Trades: {
    en: 'Closed trade count when the run generated a trade log. Missing means not generated, not zero.',
    'zh-Hant': '已平倉交易數；若沒有產生交易紀錄，缺值代表未生成，不代表零。',
  },
  'Trade Count': {
    en: 'Closed trade count when the run generated a trade log. Missing means not generated, not zero.',
    'zh-Hant': '已平倉交易數；若沒有產生交易紀錄，缺值代表未生成，不代表零。',
  },
  Exposure: {
    en: 'Share of time or gross allocation carrying non-cash market exposure.',
    'zh-Hant': '持有非現金市場曝險的時間比例或總配置曝險。',
  },
  'Exposure Time': {
    en: 'Share of trading time where the strategy carried market exposure.',
    'zh-Hant': '策略持有市場曝險的交易時間比例。',
  },
  'Avg Trade Return': {
    en: 'Average return per closed trade when closed-trade records are available.',
    'zh-Hant': '有已平倉交易紀錄時，每筆交易的平均報酬。',
  },
  'Average Drawdown': {
    en: 'Average drawdown during the selected period. It complements the single worst max drawdown point.',
    'zh-Hant': '選定期間內的平均回撤，用來補充單一最大回撤點。',
  },
  'Annualized Std': {
    en: 'Annualized volatility estimate from the return series.',
    'zh-Hant': '由報酬序列估算出的年化波動率。',
  },
  'Avg Exposure': {
    en: 'Average portfolio gross exposure across checkpoints.',
    'zh-Hant': '投資組合在檢查點上的平均總曝險。',
  },
  'Active Rebalances': {
    en: "Saved rebalances that changed portfolio positions.",
    'zh-Hant': "保存結果中實際改變投資組合持倉的調倉次數。",
  },
  'Avg Holdings': {
    en: 'Average number of assets held across portfolio checkpoints.',
    'zh-Hant': '投資組合在各檢查點平均持有的資產數。',
  },
  'Avg Turnover': {
    en: 'Average portfolio turnover across checkpoints. Higher turnover usually means costs matter more.',
    'zh-Hant': '投資組合在各檢查點的平均換手率；換手越高，成本通常越重要。',
  },
  'Excess Return vs BAH': {
    en: 'Strategy return minus buy-and-hold benchmark return over the comparable period, expressed in percentage points.',
    'zh-Hant': '策略報酬減去同期間買入持有基準報酬，以百分點表示；不是相對變動百分比。',
  },
  'Excess Return': {
    en: 'Strategy return minus the benchmark return over the comparable period, expressed in percentage points.',
    'zh-Hant': '策略報酬減去同期間基準報酬，以百分點表示；不是相對變動百分比。',
  },
  'Recovery Factor': {
    en: 'Total return divided by absolute max drawdown. It describes return earned per unit of worst drawdown.',
    'zh-Hant': '總報酬除以最大回撤絕對值，描述每承受一單位最差回撤換來的報酬。',
  },
  'Information Ratio': {
    en: 'Excess return relative to tracking-error volatility against the benchmark.',
    'zh-Hant': '相對基準的超額報酬除以追蹤誤差波動。',
  },
  'Max Consecutive Losses': {
    en: 'Longest run of losing closed trades when trade records are available.',
    'zh-Hant': '有交易紀錄時，連續虧損已平倉交易的最長段數。',
  },
  'Max Holding Period Ratio': {
    en: 'Largest holding period as a share of the tested date range.',
    'zh-Hant': '最長持有期佔整個測試期間的比例。',
  },
  'Profit Factor': {
    en: 'Gross profit divided by gross loss across closed trades. Missing means not generated, not zero.',
    'zh-Hant': '已平倉交易總盈利除以總虧損；缺值代表未生成，不代表零。',
  },
}

function metricLabel(language: Language, label: string, side: 'left' | 'right' = 'right') {
  const visibleLabel = labelText(language, label)
  const help = metricHelp[label]?.[language]
  if (!help) return visibleLabel
  return (
    <span className="metric-label-with-help">
      <span>{visibleLabel}</span>
      <InfoHint label={visibleLabel} body={help} side={side} />
    </span>
  )
}

function chartValue(value: unknown, scale: EquityScale): number | null {
  const numeric = Number(value)
  if (!Number.isFinite(numeric)) return null
  if (scale === 'log' && numeric <= 0) return null
  return numeric
}

const SERIES_LINE_PALETTE = ['#e1b12c', '#7e9bcc', '#62d5a8', '#ff9f80', '#b987ff', '#58c7f3', '#f3d66b', '#f08fb6']

function seriesLineColor(index: number): string {
  if (index < SERIES_LINE_PALETTE.length) return SERIES_LINE_PALETTE[index]
  return `hsl(${Math.round((index * 137.508) % 360)} 72% 66%)`
}

function formatOverviewUtc(value: unknown, language: Language): string {
  const unavailable = language === 'zh-Hant' ? '未提供有效日期' : 'Valid date unavailable'
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.test(value)) return unavailable
  const calendar = new Date(value.slice(0, 10) + 'T00:00:00Z')
  const parsed = new Date(value)
  if (!Number.isFinite(calendar.getTime()) || calendar.toISOString().slice(0, 10) !== value.slice(0, 10) || !Number.isFinite(parsed.getTime())) return unavailable
  return parsed.toISOString().slice(0, 16).replace('T', ' ') + ' UTC'
}

export function hasUnavailableNativeBenchmark(payload: any): boolean {
  return payload?.result_type === 'usdt_perpetual' && payload?.benchmark_status?.status === 'unavailable'
}

function publishedOverviewCategories(payload: any): any[] {
  const ids = new Set((payload?.rows || []).map((row: any) => row.backtest_id))
  return (payload?.available_categories || []).filter((category: any) =>
    (payload?.categories?.[category.id] || []).some((id: string) => ids.has(id)))
}

function overviewCandidateLabel(row: any, summary: any, candidates: any[] = []): string {
  const label = String(row?.label || '')
  if (label && label !== row?.backtest_id && !candidates.some(other => other.backtest_id !== row?.backtest_id && other.label === label)) return label
  const savedParams = (candidate: any) => {
    const combo = candidate?.semantic_combo
    const params = combo && typeof combo === 'object' && Object.keys(combo).length ? combo : candidate?.params
    return params && typeof params === 'object' ? Object.keys(params).sort().map(key => `${key}=${typeof params[key] === 'object' ? JSON.stringify(params[key]) : String(params[key])}`).join(' | ') : ''
  }
  const suffix = savedParams(row)
  const base = String(summary?.display_label || label || row?.backtest_id || '—')
  const name = suffix ? `${base} · ${suffix}` : base
  const duplicate = candidates.some(other => other.backtest_id !== row?.backtest_id && savedParams(other) === suffix)
  return candidates.length > 1 && duplicate ? `${name} · ${row?.backtest_id || '—'}` : name
}

function formatFixedCell(value: any, fallback: string = '-') {
  if (typeof value === 'number') {
    if (Number.isNaN(value)) return fallback
    if (!Number.isFinite(value)) return value > 0 ? 'inf' : fallback
    return value.toFixed(2)
  }
  if (value === null || value === undefined || value === '') return fallback
  return String(value)
}

function formatPercentCell(value: any, fallback: string = '-', digits = 2) {
  if (value === null || value === undefined || value === '' || typeof value === 'boolean') return fallback
  const numeric = Number(value)
  return Number.isFinite(numeric) ? `${(numeric * 100).toFixed(digits)}%` : fallback
}

function formatCountCell(value: any, fallback: string = '-') {
  if (value === null || value === undefined || value === '' || typeof value === 'boolean') return fallback
  const numeric = Number(value)
  return Number.isFinite(numeric) ? numeric.toLocaleString(undefined, { maximumFractionDigits: 0 }) : fallback
}

function benchmarkDifferencePresentation(value: unknown, language: string) {
  const valid = typeof value === 'number' && Number.isFinite(value)
  const label = language === 'zh-Hant'
    ? '與基準的報酬差（百分點）'
    : 'Return gap (percentage points)'
  return {label,value:valid ? `${value > 0 ? '+' : ''}${(value*100).toFixed(2)}` : '—'}
}

function formatMetricValueForLanguage(key: string, value: any, fallback: string, language: Language) {
  if (key === 'excess_return') {
    const percent = formatPercentCell(value, fallback)
    return percent.endsWith('%') ? `${percent.slice(0, -1)} ${language === 'zh-Hant' ? '個百分點' : 'percentage points'}` : percent
  }
  if (PERCENT_METRIC_KEYS.has(key)) return formatPercentCell(value, fallback)
  if (COUNT_METRIC_KEYS.has(key)) return formatCountCell(value, fallback)
  return formatFixedCell(value, fallback)
}

export function MetricsOverviewPage() {
  const navigate = useNavigate()
  const search = useRouterState({ select: (state) => state.location.search }) as Record<string, string | undefined>
  const selectedMetricsRunId = useAppStore((state) => state.selectedMetricsRunId)
  const setSelectedMetricsRunId = useAppStore((state) => state.setSelectedMetricsRunId)
  const selectedCategory = useAppStore((state) => state.selectedCategory)
  const setSelectedCategory = useAppStore((state) => state.setSelectedCategory)
  const selectedBacktestId = useAppStore((state) => state.selectedBacktestId)
  const setSelectedBacktestId = useAppStore((state) => state.setSelectedBacktestId)
  const benchmarkVisible = useAppStore((state) => state.benchmarkVisible)
  const setBenchmarkVisible = useAppStore((state) => state.setBenchmarkVisible)
  const language = useAppStore((state) => state.language)
  const formatMetricValue = (key: string, value: any, fallback = '-') => formatMetricValueForLanguage(key, value, fallback, language)
  const t = useCopy(language)
  const [selectedIds, setSelectedIds] = useState<string[]>([])
  const [minSharpe, setMinSharpe] = useState('')
  const [minReturn, setMinReturn] = useState('')
  const [minCalmar, setMinCalmar] = useState('')
  const [maxMdd, setMaxMdd] = useState('')
  const [minWinRate, setMinWinRate] = useState('')
  const [minCycleWinPercent, setMinCycleWinPercent] = useState('')
  const [minTradeCount, setMinTradeCount] = useState('')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(10)
  const [loadAll, setLoadAll] = useState(false)
  const [pendingSelectAllIds, setPendingSelectAllIds] = useState<string[] | null>(null)

  useEffect(() => {
    preloadPlotly()
  }, [])

  const runsQuery = useQuery({
    queryKey: ['metrics-runs'],
    queryFn: api.metricsRuns,
    staleTime: 60000,
  })
  const availableRunIds = useMemo(
    () => (runsQuery.data || []).map((run: any) => run.run_id),
    [runsQuery.data],
  )
  const requestedRunId = search.runId || selectedMetricsRunId || ''
  const runId = requestedRunId || runsQuery.data?.[0]?.run_id || ''
  const hasResolvedRun = Boolean(runId && availableRunIds.includes(String(runId)))
  const overviewQuery = useQuery({
    queryKey: ['metrics-overview', runId],
    queryFn: ({ signal }) => api.metricsOverview(runId, signal),
    enabled: hasResolvedRun,
    staleTime: 60000,
    gcTime: 0,
  })

  const nativeOverview = overviewQuery.data?.result_type as string | undefined === 'usdt_perpetual'
  const cashOverview = (overviewQuery.data?.result_type as string | undefined) === 'cash_spot'
  const referenceStatus = (overviewQuery.data as typeof overviewQuery.data & {benchmark_status?: {status?: string}})?.benchmark_status?.status
  const referenceAvailable = referenceStatus === 'available'
  const cashPriceReference = cashOverview && referenceAvailable
  const priceReferenceHelp = language === 'zh-Hant'
    ? '市場價格按期初資金縮放；未計費用、滑價或股息再投入，並非可交易買入持有帳戶績效。'
    : 'Market prices scaled to opening capital; excludes fees, slippage and dividend reinvestment. Not tradable buy-and-hold account performance.'
  const referenceMetricLabel = (label: string) => cashPriceReference
    ? language === 'zh-Hant' ? labelText(language,label).replace(/基準/g,'市場價格') : labelText(language,label).replace(/Benchmark/g,'Market price')
    : labelText(language,label)
  const publishedCategories = useMemo(() => publishedOverviewCategories(overviewQuery.data), [overviewQuery.data])
  const effectiveCategory = publishedCategories.some(category => category.id === selectedCategory)
    ? selectedCategory : publishedCategories[0]?.id || ''
  useEffect(() => {
    if (overviewQuery.data && effectiveCategory !== selectedCategory) setSelectedCategory(effectiveCategory)
  }, [overviewQuery.data, effectiveCategory, selectedCategory])

  const seriesQuery = useQuery({
    queryKey: ['metrics-series', runId, selectedIds.join('|')],
    queryFn: ({ signal }) => api.metricsSeries(runId, selectedIds, signal),
    enabled: Boolean(hasResolvedRun && selectedIds.length),
    staleTime: 60000,
    gcTime: 0,
  })

  useEffect(() => {
    if (!runsQuery.data?.length || requestedRunId) return
    const initialRunId = runsQuery.data[0].run_id
    setSelectedMetricsRunId(initialRunId)
    setSelectedBacktestId('')
    navigate({ to: '/metrics', search: { runId: initialRunId }, replace: true })
  }, [navigate, requestedRunId, runsQuery.data, setSelectedBacktestId, setSelectedMetricsRunId])

  useEffect(() => {
    if (runId && runId !== selectedMetricsRunId) {
      setSelectedMetricsRunId(runId)
    }
  }, [runId, selectedMetricsRunId, setSelectedMetricsRunId])

  useEffect(() => {
    if (overviewQuery.data) {
      setPage((current) => (current === 1 ? current : 1))
      const categoryIds = overviewQuery.data.categories?.[effectiveCategory] || []
      const nextIds = categoryIds.slice(0, 1)
      setSelectedIds((current) => (sameStringArray(current, nextIds) ? current : nextIds))
    }
  }, [overviewQuery.data, effectiveCategory])

  useEffect(() => {
    setLoadAll((current) => (current ? false : current))
    setPage((current) => (current === 1 ? current : 1))
  }, [effectiveCategory, runId])

  const rows = overviewQuery.data?.rows || []
  const filteredRows = useMemo(() => {
    const categoryIds = new Set(overviewQuery.data?.categories?.[effectiveCategory] || [])
    const objective = CATEGORY_OBJECTIVES[effectiveCategory] || CATEGORY_OBJECTIVES.top_3_sharpe
    return rows
      .filter((row: any) => loadAll || categoryIds.has(row.backtest_id))
      .filter((row: any) => (minSharpe ? (row.sharpe ?? Number.NEGATIVE_INFINITY) >= Number(minSharpe) : true))
      .filter((row: any) => (minReturn ? (row.total_return ?? Number.NEGATIVE_INFINITY) >= Number(minReturn) : true))
      .filter((row: any) => (minCalmar ? (row.calmar ?? Number.NEGATIVE_INFINITY) >= Number(minCalmar) : true))
      .filter((row: any) => (maxMdd ? (row.max_drawdown ?? Number.POSITIVE_INFINITY) >= Number(maxMdd) : true))
      .filter((row: any) => (!nativeOverview || !minCycleWinPercent || (row.closed_cycle_win_rate ?? Number.NEGATIVE_INFINITY) >= Number(minCycleWinPercent) / 100))
      .filter((row: any) => (cashOverview || nativeOverview || (minWinRate ? (row.win_rate ?? Number.NEGATIVE_INFINITY) >= Number(minWinRate) : true)))
      .filter((row: any) => (cashOverview || (minTradeCount ? ((nativeOverview ? row.fill_count : row.trade_count) ?? Number.NEGATIVE_INFINITY) >= Number(minTradeCount) : true)))
      .sort((left: any, right: any) => {
        const lv = typeof left[objective.key] === 'number' ? left[objective.key] : Number.NEGATIVE_INFINITY
        const rv = typeof right[objective.key] === 'number' ? right[objective.key] : Number.NEGATIVE_INFINITY
        if (rv !== lv) return rv - lv
        return String(left.label).localeCompare(String(right.label))
      })
  }, [overviewQuery.data, rows, effectiveCategory, minSharpe, minReturn, minCalmar, maxMdd, minWinRate, minCycleWinPercent, minTradeCount, loadAll, nativeOverview, cashOverview])

  useEffect(() => {
    if (!filteredRows.length) return
    if (!selectedBacktestId || !filteredRows.some((row: any) => row.backtest_id === selectedBacktestId)) {
      setSelectedBacktestId(filteredRows[0].backtest_id)
    }
  }, [filteredRows, selectedBacktestId, setSelectedBacktestId])

  const selectedRow = filteredRows.find((row: any) => row.backtest_id === selectedBacktestId) || filteredRows[0]
  const selectedDetail=useSelectedCandidateDetail(runId,selectedRow?.backtest_id||'',Boolean(hasResolvedRun && selectedRow && overviewQuery.data?.result_type!=='portfolio'))
  const nativeSelected=selectedDetail.data?.result_type==='usdt_perpetual'
  const objective = CATEGORY_OBJECTIVES[effectiveCategory] || CATEGORY_OBJECTIVES.top_3_sharpe
  const objectiveDisplay = cashPriceReference && objective.key === 'excess_return' ? <>{referenceMetricLabel(objective.label)} <InfoHint label={referenceMetricLabel(objective.label)} body={priceReferenceHelp} /></> : metricLabel(language, objective.label)
  const totalPages = Math.max(1, Math.ceil(filteredRows.length / pageSize))
  const pageRows = filteredRows.slice((page - 1) * pageSize, page * pageSize)

  const selectAllSeries = () => {
    const candidateIds = uniqueMetricsSeriesIds(filteredRows.map((row: any) => row.backtest_id))
    if (shouldConfirmMetricsSeriesSelection(candidateIds)) {
      setPendingSelectAllIds(candidateIds)
      return
    }
    setSelectedIds(candidateIds)
  }

  useEffect(() => {
    if (page > totalPages) setPage((current) => (current === totalPages ? current : totalPages))
  }, [page, totalPages])

  const plotData = useMemo(() => {
    const series: any[] = (seriesQuery.data?.series || [])
      .map((item: any, index: number) => ({
        x: item.x,
        y: item.y,
        type: 'scatter',
        mode: 'lines',
        name: overviewCandidateLabel(rows.find((row: any) => row.backtest_id === item.backtest_id) || item, overviewQuery.data?.strategy_summary, rows),
        customdata: item.backtest_id,
        line: { color: seriesLineColor(index) },
      }))
    if (referenceAvailable && benchmarkVisible && seriesQuery.data?.benchmark_series) {
      series.push({
        x: seriesQuery.data.benchmark_series.x,
        y: seriesQuery.data.benchmark_series.y,
        type: 'scatter',
        mode: 'lines',
        name: cashPriceReference ? (language === 'zh-Hant' ? '市場價格比較' : 'Market price comparison') : seriesQuery.data.benchmark_series.label,
        line: { dash: 'dash', color: '#7e9bcc' },
      })
    }
    return series
  }, [benchmarkVisible, seriesQuery.data, rows, overviewQuery.data?.strategy_summary, referenceAvailable, cashPriceReference, language])

  const plottedSeries = seriesQuery.data?.series || []
  const curveCurrencies = plottedSeries.map((item: any) => {
    if (cashOverview) return (overviewQuery.data as any)?.candidate_metadata?.[item.backtest_id]?.currency
    return selectedDetail.data?.run_id === runId && selectedDetail.data?.backtest_id === item.backtest_id
      ? selectedDetail.data?.execution_spec?.account?.identity?.base_currency : undefined
  })
  const curveCurrency = curveCurrencies.length && curveCurrencies.every((value: unknown) => typeof value === 'string' && value && value === curveCurrencies[0])
    ? curveCurrencies[0] : undefined
  const showingPriceReference = referenceAvailable && cashPriceReference && benchmarkVisible && Boolean(seriesQuery.data?.benchmark_series)
  const equityAxisLabel = showingPriceReference
    ? language === 'zh-Hant' ? '策略淨值／市場價格比較' : 'Strategy equity / Market price comparison'
    : (language === 'zh-Hant' ? '帳戶淨值' : 'Account equity') + (curveCurrency ? ` (${curveCurrency})` : '')

  const formatCell = formatFixedCell

  if (runsQuery.isLoading || overviewQuery.isLoading) return <div className="page-loading">{t('common.loading.metricsOverview')}</div>
  if (runId && runsQuery.data?.length && !hasResolvedRun) {
    return <MissingState message={language === 'zh-Hant' ? '指定的回測批次不存在；系統不會改用其他結果。' : 'The requested run does not exist; the system will not substitute another result.'} />
  }
  if (!runId) return <MissingState message={language === 'zh-Hant' ? '目前尚未有可用的指標回測結果。' : 'No metrics backtest results are available yet.'} />
  if (overviewQuery.error || !overviewQuery.data) return <div className="page-error">{language === 'zh-Hant' ? '無法載入本次回測的指標總覽。' : 'Unable to load the metrics overview for this run.'}</div>
  if (overviewQuery.data.result_type === 'portfolio') {
    return <PortfolioMetricsOverview payload={overviewQuery.data} formatCell={formatCell} formatMetricValue={formatMetricValue} />
  }

  return (
    <div className="page-stack metrics-overview-page">
      <TimeContextPanel summary={overviewQuery.data.strategy_summary} />
      <SectionCard
        captureId="equity_curve"
        title={t('metricsOverview.title')}
      >
        <div className="control-row control-row-wrap">
          <select className="text-input" aria-label={language==='zh-Hant'?'策略分組':'Strategy category'} value={effectiveCategory} onChange={(event) => setSelectedCategory(event.target.value)}>
            {publishedCategories.map((category: any) => (
              <option key={category.id} value={category.id}>{language === 'zh-Hant' && CATEGORY_OBJECTIVES[category.id]
                ? category.id === 'top_3_lowest_mdd' ? '回撤較小的前 3 名' : `${referenceMetricLabel(CATEGORY_OBJECTIVES[category.id].label)}前 3 名`
                : cashPriceReference && CATEGORY_OBJECTIVES[category.id] ? `Top 3 ${referenceMetricLabel(CATEGORY_OBJECTIVES[category.id].label)}` : category.label || category.id}</option>
            ))}
            {!publishedCategories.length ? <option value="">{language === 'zh-Hant' ? '未提供排名分組' : 'Ranking unavailable'}</option> : null}
          </select>
          {hasUnavailableNativeBenchmark(overviewQuery.data) || cashOverview && referenceStatus !== 'available' ? <span className="muted" data-testid="native-benchmark-unavailable">
            {referenceStatus === 'not_configured' ? (language === 'zh-Hant' ? '未設定比較標的' : 'Comparison instrument not configured') : (language === 'zh-Hant' ? '未保存基準曲線' : 'Benchmark curve not saved')}{' '}
            <InfoHint label={language === 'zh-Hant' ? '基準比較' : 'Benchmark comparison'} body={language === 'zh-Hant'
              ? '這份結果沒有獨立模擬的可交易基準。市場價格比較線只能比較價格走勢，不能用來比較交易報酬。'
              : 'This result has no independently simulated tradable benchmark. A market-price reference shows price movements and is not a trading-return comparison.'} />
          </span> : cashPriceReference ? <><button type="button" className={`text-input text-input-compact benchmark-toggle-button${benchmarkVisible ? ' active' : ''}`} aria-pressed={benchmarkVisible} onClick={() => setBenchmarkVisible(!benchmarkVisible)}>{language === 'zh-Hant' ? (benchmarkVisible ? '隱藏市場價格比較' : '顯示市場價格比較') : (benchmarkVisible ? 'Hide market price comparison' : 'Show market price comparison')}</button><InfoHint label={language === 'zh-Hant' ? '市場價格比較' : 'Market price comparison'} body={priceReferenceHelp} /></> : <BenchmarkToggleButton
            visible={benchmarkVisible}
            language={language}
            onChange={setBenchmarkVisible}
          />}
        </div>
        <Plot
          data={plotData}
          layout={makeChartLayout({
            xTitle: language==='zh-Hant' ? '時間' : 'Time',
            yTitle: cashOverview || nativeOverview ? equityAxisLabel : language==='zh-Hant' ? '曲線數值' : 'Curve value',
            legend: { orientation: 'h' },
          })}
          config={plotConfig}
          className="plot-card"
          useResizeHandler
          style={{ width: '100%', height: '420px' }}
          onClick={(event: any) => {
            const backtestId = event?.points?.[0]?.data?.customdata
            if (backtestId) setSelectedBacktestId(String(backtestId))
          }}
        />
      </SectionCard>

      <SectionCard
        captureId="strategy_list"
        title={t('metricsOverview.strategyTable')}
        actions={
          <div className="inline-actions">
            <select className="text-input text-input-compact" value={String(pageSize)} onChange={(event) => { setPageSize(Number(event.target.value)); setPage(1) }}>
              {[10, 20, 50, 100].map((size) => <option key={size} value={size}>{pageSizeText(language, size)}</option>)}
            </select>
            <button className="ghost-button backtest-load-all-button" onClick={() => { setLoadAll((current) => !current); setPage(1) }}>
              {loadAll ? (language === 'zh-Hant' ? '返回所選排名' : 'Return to selected ranking') : loadAllBacktestButtonLabel(language, false)}
            </button>
            <button className="ghost-button" onClick={selectAllSeries}>{t('common.selectAll')}</button>
            <button className="ghost-button" onClick={() => setSelectedIds([])}>{t('common.clearAll')}</button>
          </div>
        }
      >
        <div className="filter-grid">
          <input className="text-input" placeholder={thresholdText(language, 'Sharpe')} value={minSharpe} onChange={(event) => { setMinSharpe(event.target.value); setPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Return')} value={minReturn} onChange={(event) => { setMinReturn(event.target.value); setPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Calmar')} value={minCalmar} onChange={(event) => { setMinCalmar(event.target.value); setPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'MDD')} value={maxMdd} onChange={(event) => { setMaxMdd(event.target.value); setPage(1) }} />
          {nativeOverview && <label>
            <input className="text-input" type="number" min="0" max="100" placeholder={language === 'zh-Hant' ? '最低已平倉交易勝率（%）' : 'Minimum completed-trade win rate (%)'} aria-label={language === 'zh-Hant' ? '最低已平倉交易勝率（%）' : 'Minimum completed-trade win rate (%)'} value={minCycleWinPercent} onChange={(event) => { setMinCycleWinPercent(event.target.value); setPage(1) }} />
            <InfoHint label={language === 'zh-Hant' ? '已平倉交易勝率' : 'Completed-trade win rate'} body={language === 'zh-Hant' ? "已平倉交易中盈利筆數所占比例，包含損益為零的交易，不含未平倉交易。輸入 50 代表 50%。" : "Winning trades as a share of all completed trades, including flat trades and excluding open trades. Enter 50 for 50%."} />
          </label>}
          {!cashOverview && !nativeOverview && <input className="text-input" placeholder={thresholdText(language, 'Win Rate')} value={minWinRate} onChange={(event) => { setMinWinRate(event.target.value); setPage(1) }} />}
          {!cashOverview && <input className="text-input" placeholder={thresholdText(language, nativeOverview ? 'Actual Fills' : 'Trades')} value={minTradeCount} onChange={(event) => { setMinTradeCount(event.target.value); setPage(1) }} />}
        </div>
        {cashOverview && <InfoHint label={language==='zh-Hant'?'交易品質':'Trade quality'} body={language==='zh-Hant'?'交易品質只顯示目前選取的回測，不能用來篩選整張表。':'Trade quality is shown only for the selected backtest and cannot be used to filter the whole table.'} />}
        <div className="data-table-wrap">
          <table className="data-table overview-strategy-table">
            <thead>
              <tr>
                <th>{t('common.show')}</th>
                <th>{t('common.select')}</th>
                <th>{t('common.number')}</th>
                <th>{t('common.label')}</th>
                <th>{objectiveDisplay}</th>
                <th>{metricLabel(language, cashOverview ? 'Max Drawdown' : nativeOverview ? 'Actual Fills' : 'Trades')}</th>
                <th>{metricLabel(language, cashOverview ? 'Sortino' : nativeOverview ? 'Max Drawdown' : 'Exposure')}</th>
                {!cashOverview && <th>{metricLabel(language, nativeOverview ? 'Sortino' : 'Profit Factor')}</th>}
                {!cashOverview && <th>{nativeOverview ? metricLabel(language, 'Observation End') : t('metricsTable.lastTrade')}</th>}
                <th className="action-column-header">{t('common.actions')}</th>
              </tr>
            </thead>
            <tbody>
              {pageRows.map((row: any, index: number) => (
                <tr key={row.backtest_id} className={row.backtest_id === selectedBacktestId ? 'row-selected' : ''} tabIndex={0} onKeyDown={event=>{if(event.key==='Enter' && event.target===event.currentTarget)setSelectedBacktestId(row.backtest_id)}} onClick={() => setSelectedBacktestId(row.backtest_id)}>
                  <td onClick={(event) => event.stopPropagation()}>
                    <input
                      type="checkbox"
                      checked={selectedIds.includes(row.backtest_id)}
                      onChange={(event) =>
                        setSelectedIds((current) =>
                          event.target.checked ? [...new Set([...current, row.backtest_id])] : current.filter((value) => value !== row.backtest_id),
                        )
                      }
                    />
                  </td>
                  <td onClick={(event) => event.stopPropagation()}>
                    <input
                      type="radio"
                      name="selected-strategy"
                      checked={row.backtest_id === selectedBacktestId}
                      onChange={() => setSelectedBacktestId(row.backtest_id)}
                    />
                  </td>
                  <td>{(page - 1) * pageSize + index + 1}</td>
                  <td><span className="mosaic-private-text overview-candidate-label" data-private-strategy title={overviewCandidateLabel(row, overviewQuery.data.strategy_summary, rows)}>{overviewCandidateLabel(row, overviewQuery.data.strategy_summary, rows)}</span></td>
                  <td>{nativeOverview && row.fill_count === 0 && ['sharpe','sortino'].includes(objective.key) && row[objective.key] == null ? language === 'zh-Hant' ? '無定義' : 'Undefined' : formatMetricValue(objective.key, row[objective.key])}</td>
                  <td>{cashOverview ? formatMetricValue('max_drawdown',row.max_drawdown) : formatCountCell(nativeOverview ? row.fill_count : row.trade_count)}</td>
                  <td>{cashOverview ? formatCell(row.sortino) : nativeOverview ? formatMetricValue('max_drawdown', row.max_drawdown) : formatMetricValue('exposure_time', row.exposure_time)}</td>
                  {!cashOverview && <td>{nativeOverview && row.fill_count === 0 && row.sortino == null ? language === 'zh-Hant' ? '無定義' : 'Undefined' : formatCell(nativeOverview ? row.sortino : row.profit_factor)}</td>}
                  {!cashOverview && <td>{nativeOverview ? <time className="overview-utc-date" title={typeof row.date_range_end === 'string' ? row.date_range_end : undefined}>{formatOverviewUtc(row.date_range_end, language)}</time> : row.last_trade_time ? String(row.last_trade_time) : '-'}</td>}
                  <td className="action-column-cell" onClick={(event) => event.stopPropagation()}>
                  <div className="row-actions row-actions-compact">
                    <button className="inline-action-button inline-action-button-compact" onClick={() => navigate({ to: '/metrics/backtests', search: { runId, backtestId: row.backtest_id } })}>{labelText(language, 'Backtest')}</button>
                    <button className="inline-action-button inline-action-button-compact" onClick={() => navigate({ to: '/metrics/parameter-matrix', search: { runId, backtestId: row.backtest_id } })}>{labelText(language, 'Heatmap')}</button>
                    <button className="inline-action-button inline-action-button-compact" onClick={() => window.open(api.backtestCsvUrl(runId, row.backtest_id), '_blank', 'noopener,noreferrer')}>CSV</button>
                  </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="pagination-row">
          <button className="ghost-button" disabled={page <= 1} onClick={() => setPage((current) => Math.max(1, current - 1))}>{t('common.previous')}</button>
          <span className="muted">{pageText(language, page, totalPages)}</span>
          <button className="ghost-button" disabled={page >= totalPages} onClick={() => setPage((current) => Math.min(totalPages, current + 1))}>{t('common.next')}</button>
        </div>
      </SectionCard>

      {selectedRow ? (() => {
        const strategySummary = overviewQuery.data?.strategy_summary || {}
        const summaryPrimary = [
          ['Total Return', 'total_return'],
          ['CAGR', 'cagr'],
          ['Sharpe', 'sharpe'],
          ['Max Drawdown', 'max_drawdown'],
          ...(selectedRow.intraday_max_drawdown !== null
            && selectedRow.intraday_max_drawdown !== undefined
            ? [['Intraday Max Drawdown', 'intraday_max_drawdown'] as const]
            : []),
        ] as const
        const tradeQuality = [
          ['Win Rate', 'win_rate'],
          ['Profit Factor', 'profit_factor'],
          ['Trade Count', 'trade_count'],
          ['Avg Trade Return', 'avg_trade_return'],
          ['Recovery Factor', 'recovery_factor'],
        ] as const
        const riskAndStability = [
          ['Sortino', 'sortino'],
          ['Calmar', 'calmar'],
          ['Average Drawdown', 'average_drawdown'],
          ['Annualized Std', 'annualized_std'],
          ['Exposure Time', 'exposure_time'],
        ] as const
        const benchmarkContext = [
          ['Excess Return vs BAH', 'excess_return'],
          ['BAH Total Return', 'bah_total_return'],
          ['BAH CAGR', 'bah_cagr'],
          ['BAH Sharpe', 'bah_sharpe'],
          ['BAH Calmar', 'bah_calmar'],
          ['BAH Max Drawdown', 'bah_max_drawdown'],
        ] as const
        const hasValue = (value: unknown) => value !== null && value !== undefined && value !== ''
        const availableBenchmark = benchmarkContext.filter(([,key]) => hasValue(selectedRow[key]))
        const benchmarkStatus = (overviewQuery.data as typeof overviewQuery.data & {benchmark_status?: {reason_code?: string;label?:string;symbol?:string}})?.benchmark_status
        const benchmarkDifference = {...benchmarkDifferencePresentation(selectedRow.excess_return,language), ...(cashPriceReference ? {label: language === 'zh-Hant' ? '與市場價格的報酬差（百分點）' : 'Return difference vs market price (percentage points)'} : {})}
        const benchmarkDifferenceHelp = cashPriceReference ? priceReferenceHelp + (language === 'zh-Hant' ? ' 策略報酬減去市場價格報酬，以百分點表示。' : ' Strategy return minus market-price return, in percentage points.') : language==='zh-Hant'
          ? `策略總報酬 ${formatMetricValue('total_return',selectedRow.total_return)} 減去基準 ${benchmarkStatus?.symbol || benchmarkStatus?.label || '（保存來源未標示）'} 的總報酬 ${formatMetricValue('bah_total_return',selectedRow.bah_total_return)}，以百分點表示；不是相對變動百分比。`
          : `Strategy total return ${formatMetricValue('total_return',selectedRow.total_return)} minus total return ${formatMetricValue('bah_total_return',selectedRow.bah_total_return)} for benchmark ${benchmarkStatus?.symbol || benchmarkStatus?.label || '(not identified in saved source)'}, in percentage points, not relative percentage change.`
        const benchmarkMessage = benchmarkStatus?.reason_code === 'benchmark_series_not_materialized'
          ? language === 'zh-Hant' ? '已設定基準，但本結果未保存可交易買入持有績效' : 'A benchmark is configured, but this result has no saved tradable buy-and-hold performance.'
          : benchmarkStatus?.reason_code === 'benchmark_not_configured' || benchmarkStatus?.reason_code === 'tradable_benchmark_not_requested'
            ? language === 'zh-Hant' ? '本次未設定或未請求基準比較' : 'Benchmark comparison was not configured or requested for this run.'
            : language === 'zh-Hant' ? '本結果未提供可核驗的基準績效資料' : 'This result has no verified benchmark performance data.'

        return (
          <SectionCard
            title={t('metricsOverview.selectedStrategySummary')}
          >
            <div className="snapshot-hero-shell">
              <div className="snapshot-identity-card">
                <div className="snapshot-eyebrow">{labelText(language, 'Current Selection')}</div>
                <div className="snapshot-strategy-title" title={selectedRow.backtest_id}>{overviewCandidateLabel(selectedRow, strategySummary, rows)}</div>
                <div className="snapshot-meta-grid">
                  {nativeOverview && <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{language === 'zh-Hant' ? '已平倉交易勝率／筆數' : 'Completed-trade win rate / count'}</span>
                    <span className="snapshot-meta-value">{selectedRow.closed_cycle_count === 0 && selectedRow.closed_cycle_win_rate_reason === 'no_completed_cycles'
                      ? language === 'zh-Hant' ? '已平倉 0／尚無樣本' : 'Closed 0 / no samples yet'
                      : <>{selectedRow.closed_cycle_win_rate == null ? '—' : `${(Number(selectedRow.closed_cycle_win_rate) * 100).toFixed(2)}%`} / {formatCountCell(selectedRow.closed_cycle_count)}{selectedRow.closed_cycle_win_rate == null && <span>{language === 'zh-Hant' ? '（保存來源未提供）' : ' (unavailable in saved source)'}</span>}</>}</span>
                  </div>}

                  <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{labelText(language, 'Backtest Window')}</span>
                    <span className="snapshot-meta-value"><span className="overview-date-range"><time title={String(selectedRow.date_range_start ?? '')}>{formatOverviewUtc(selectedRow.date_range_start, language)}</time><time title={String(selectedRow.date_range_end ?? '')}>{formatOverviewUtc(selectedRow.date_range_end, language)}</time></span></span>
                  </div>
                  <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{labelText(language, 'Ranking Basis')}</span>
                    <span className="snapshot-meta-value">{objectiveDisplay}</span>
                  </div>
                  {!cashOverview && <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{nativeOverview ? metricLabel(language, 'Actual Fills') : labelText(language, 'Trades / Win Rate')}</span>
                    <span className="snapshot-meta-value">{nativeOverview ? formatCountCell(selectedRow.fill_count) : `${formatMetricValue('trade_count', selectedRow.trade_count)} / ${formatMetricValue('win_rate', selectedRow.win_rate)}`}</span>
                  </div>}
                  {!cashOverview && <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{nativeOverview ? metricLabel(language, 'Observation End') : benchmarkDifference.label}{!nativeOverview && <InfoHint label={benchmarkDifference.label} body={benchmarkDifferenceHelp} />}</span>
                    <span className="snapshot-meta-value">{nativeOverview ? <time className="overview-utc-date" title={typeof selectedRow.date_range_end === 'string' ? selectedRow.date_range_end : undefined}>{formatOverviewUtc(selectedRow.date_range_end, language)}</time> : benchmarkDifference.value}</span>
                  </div>}
                </div>
              </div>

              <div className="snapshot-primary-grid">
                {summaryPrimary.filter(([,key]) => !(nativeOverview && selectedRow.fill_count === 0 && ['sharpe','sortino'].includes(key) && selectedRow[key] == null)).map(([label, key]) => (
                  <div key={label} className="snapshot-primary-card">
                    <div className="snapshot-primary-label">{metricLabel(language, label)}</div>
                    <div className="snapshot-primary-value">{formatMetricValue(key, selectedRow[key])}</div>
                    {!nativeOverview && !cashOverview && (
                    <div className="snapshot-primary-meta">
                      {label === 'Total Return' && !nativeSelected && `${labelText(language, 'Profit Factor')} ${formatCell(selectedRow.profit_factor)}`}
                      {label === 'CAGR' && `${labelText(language, 'BAH CAGR')} ${formatMetricValue('bah_cagr', selectedRow.bah_cagr)}`}
                      {label === 'Sharpe' && `${labelText(language, 'Sortino')} ${formatCell(selectedRow.sortino)}`}
                      {label === 'Max Drawdown' && !nativeSelected && `${labelText(language, 'Average Drawdown')} ${formatMetricValue('average_drawdown', selectedRow.average_drawdown)}`}
                    </div>
                    )}
                    {!nativeOverview && !cashOverview && (
                    <div className="snapshot-primary-delta">
                      {label === 'Total Return' && `${labelText(language, 'Trades')} ${formatMetricValue('trade_count', selectedRow.trade_count)}`}
                      {label === 'CAGR' && `${labelText(language, 'Exposure')} ${formatMetricValue('exposure_time', selectedRow.exposure_time)}`}
                      {label === 'Sharpe' && `${labelText(language, 'Win Rate')} ${formatMetricValue('win_rate', selectedRow.win_rate)}`}
                      {label === 'Max Drawdown' && `${labelText(language, 'Calmar')} ${formatCell(selectedRow.calmar)}`}
                    </div>
                    )}
                  </div>
                ))}
              </div>
            </div>

            <div className="snapshot-context-grid">
              {cashOverview && <SelectedCashCycles key={`${runId}:${selectedRow.backtest_id}`} detailQuery={selectedDetail} overview={overviewQuery.data} runId={runId} candidateId={selectedRow.backtest_id} language={language} />}
              {nativeSelected ? <SelectedNativeAnalysis key={`${runId}:${selectedRow.backtest_id}`} detail={selectedDetail.data} runId={runId} candidateId={selectedRow.backtest_id} language={language} /> : null}
              {!cashOverview && <div className="kpi-panel strategy-rules-panel">
                <div className="kpi-panel-title">{labelText(language, 'Strategy Rules')}</div>
                <div className="kpi-compact-list">
                  <div className="kpi-compact-row">
                    <span className="kpi-compact-label">{labelText(language, 'Entry')} {nativeOverview ? <InfoHint label={language==='zh-Hant'?'保存的訊號規則':'Saved signal rules'} body={language==='zh-Hant'?'僅按保存步驟的左右欄位與運算呈現；缺少完整訊號資料時不提供規則。參數名稱保留原值，原始規則可在頁首策略來源查看。':'Rules use only saved step operands and operators. Incomplete signal evidence is unavailable; exact parameter names and raw rules remain in the strategy source disclosure.'} /> : null}</span>
                    <span className="kpi-compact-value" title={nativeOverview ? String(strategySummary.entry_rule || '') : undefined}>{nativeOverview ? localizeStrategyRuleValue('entry_rule', savedStrategySummaryValue(strategySummary,'entry_rule',language) ?? String(strategySummary.entry_rule || '-'), language) : strategySummary.entry_rule || '-'}</span>
                  </div>
                  <div className="kpi-compact-row">
                    <span className="kpi-compact-label">{labelText(language, 'Exit')}</span>
                    <span className="kpi-compact-value" title={nativeOverview ? String(strategySummary.exit_rule || '') : undefined}>{nativeOverview ? localizeStrategyRuleValue('exit_rule', savedStrategySummaryValue(strategySummary,'exit_rule',language) ?? String(strategySummary.exit_rule || '-'), language) : strategySummary.exit_rule || '-'}</span>
                  </div>
                  <div className="kpi-compact-row">
                    <span className="kpi-compact-label">{labelText(language, 'Search Domain')}</span>
                    <span className="kpi-compact-value">{strategySummary.parameter_domain_label || '-'}</span>
                  </div>
                </div>
              </div>}
              {!nativeOverview && !cashOverview && (
              <div className="kpi-panel">
                <div className="kpi-panel-title">{labelText(language, 'Trade Quality')}</div>
                <div className="kpi-compact-list">
                  {tradeQuality.filter(([,key])=>!nativeSelected || !['profit_factor','recovery_factor'].includes(key)).map(([label, key]) => (
                    <div key={label} className="kpi-compact-row">
                      <span className="kpi-compact-label">{metricLabel(language, label)}</span>
                      <span className="kpi-compact-value">{formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
              </div>
              )}

              <div className="kpi-panel">
                <div className="kpi-panel-title">{labelText(language, 'Risk & Stability')}</div>
                <div className="kpi-compact-list">
                  {riskAndStability.filter(([,key])=>(!nativeOverview && !cashOverview) || hasValue(selectedRow[key])).map(([label, key]) => (
                    <div key={label} className="kpi-compact-row">
                      <span className="kpi-compact-label">{metricLabel(language, label)}</span>
                      <span className="kpi-compact-value">{formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
              </div>

              {!nativeOverview && (
              <div className="kpi-panel">
                <div className="kpi-panel-title">{cashPriceReference ? (language === 'zh-Hant' ? '市場價格比較' : 'Market price comparison') : labelText(language, 'Benchmark Context')}</div>
                <div className="kpi-compact-list">
                  {availableBenchmark.map(([label, key]) => (
                    <div key={label} className="kpi-compact-row" style={key==='excess_return'?{flexDirection:'column',alignItems:'flex-start',gap:8}:undefined}>
                      <span className="kpi-compact-label">{key==='excess_return'?<>{benchmarkDifference.label} <InfoHint label={benchmarkDifference.label} body={benchmarkDifferenceHelp} /></>:<>{referenceMetricLabel(label)} <InfoHint label={referenceMetricLabel(label)} body={cashPriceReference ? priceReferenceHelp : `${language==='zh-Hant'?'保存基準':'Saved benchmark'}: ${benchmarkStatus?.symbol || benchmarkStatus?.label || (language==='zh-Hant'?'來源未標示':'not identified in source')}。 ${metricHelp[label]?.[language] || ''}`} /></>}</span>
                      <span className="kpi-compact-value" style={key==='excess_return'?{textAlign:'left',lineHeight:1.35,wordBreak:'keep-all',overflowWrap:'normal'}:undefined}>{key==='excess_return'?benchmarkDifference.value:formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
                {availableBenchmark.length < benchmarkContext.length && <p className="muted" data-testid="overview-benchmark-status">{availableBenchmark.length
                  ? cashPriceReference ? (language === 'zh-Hant' ? '部分市場價格指標未提供；已顯示保存的可用值。' : 'Some market-price metrics are unavailable; saved values are shown.') : language === 'zh-Hant' ? '部分基準指標未提供；已顯示保存的可用值。' : 'Some benchmark metrics are unavailable; saved values are shown.'
                  : benchmarkMessage}{!availableBenchmark.length && benchmarkStatus?.reason_code === 'benchmark_series_not_materialized' && <> <InfoHint label={language === 'zh-Hant' ? '基準績效' : 'Benchmark performance'} body={language === 'zh-Hant' ? '價格參考不等於投入現金、費用和持倉後的帳戶績效；未保存正式基準績效，不代表原始價格資料不存在。' : 'A price reference is not account performance after invested cash, costs and holdings. Missing formal benchmark performance does not establish that raw price data is absent.'} /></>}</p>}
              </div>
              )}
            </div>

            <details className="advanced-metrics">
              <summary>
                <span className="advanced-metrics-chevron" aria-hidden="true">▾</span>
                <span>{labelText(language, 'Show Advanced Raw Metrics')}</span>
              </summary>
              <div className="metric-grid">
                {ADVANCED_KPIS.filter(([,key])=>(!cashOverview && !nativeOverview || hasValue(selectedRow[key])) && (!nativeOverview || !['average_drawdown','recovery_factor'].includes(key))).map(([label, key]) => (
                  <div key={label} className="metric-card compact">
                    <div className="metric-label">{cashPriceReference && key.startsWith('bah_') ? referenceMetricLabel(label) : metricLabel(language, label)}</div>
                    <div className="metric-value">{formatMetricValue(key, selectedRow[key])}</div>
                  </div>
                ))}
              </div>

            </details>
            <ResultSource label={language==='zh-Hant'?'所選指標原值':'Selected metric exact values'} data={{metrics:selectedRow,benchmark_status:benchmarkStatus}} />
          </SectionCard>
        )
      })() : null}
      {pendingSelectAllIds ? (
        <MetricsSeriesConfirmDialog
          count={pendingSelectAllIds.length}
          language={language}
          onCancel={() => setPendingSelectAllIds(null)}
          onConfirm={() => {
            setSelectedIds(pendingSelectAllIds)
            setPendingSelectAllIds(null)
          }}
        />
      ) : null}
    </div>
  )
}

function PortfolioMetricsOverview({
  payload,
  formatCell,
  formatMetricValue,
}: {
  payload: any
  formatCell: (value: any, fallback?: string) => string
  formatMetricValue: (key: string, value: any, fallback?: string) => string
}) {
  const navigate = useNavigate()
  const benchmarkVisible = useAppStore((state) => state.benchmarkVisible)
  const setBenchmarkVisible = useAppStore((state) => state.setBenchmarkVisible)
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const rows = payload?.rows || []
  const runId = payload?.run_id || ''
  const [selectedPortfolioId, setSelectedPortfolioId] = useState<string>(rows[0]?.backtest_id || '')
  const [shownPortfolioIds, setShownPortfolioIds] = useState<string[]>(rows.slice(0, 1).map((row: any) => row.backtest_id))
  const [equityScale, setEquityScale] = useState<EquityScale>('linear')
  const [portfolioLoadAll, setPortfolioLoadAll] = useState(false)
  const [portfolioPage, setPortfolioPage] = useState(1)
  const [portfolioPageSize, setPortfolioPageSize] = useState(10)
  const [portfolioSortKey, setPortfolioSortKey] = useState<PortfolioSortKey>('sharpe')
  const [portfolioSortDirection, setPortfolioSortDirection] = useState<PortfolioSortDirection>('desc')
  const [minPortfolioSharpe, setMinPortfolioSharpe] = useState('')
  const [minPortfolioReturn, setMinPortfolioReturn] = useState('')
  const [minPortfolioCagr, setMinPortfolioCagr] = useState('')
  const [minPortfolioMdd, setMinPortfolioMdd] = useState('')
  const [minPortfolioRebalances, setMinPortfolioRebalances] = useState('')
  const [minPortfolioHoldings, setMinPortfolioHoldings] = useState('')
  const [showTradeMarkers, setShowTradeMarkers] = useState(false)
  const [pinnedTradeMarker, setPinnedTradeMarker] = useState<PinnedTradeMarker | null>(null)
  const [pendingSelectAllIds, setPendingSelectAllIds] = useState<string[] | null>(null)
  const shownSeriesQuery = useQuery({
    queryKey: ['portfolio-metrics-series', runId, shownPortfolioIds.join('|')],
    queryFn: ({ signal }) => api.metricsSeries(runId, shownPortfolioIds, signal),
    enabled: Boolean(runId && shownPortfolioIds.length),
    staleTime: 60000,
    gcTime: 0,
  })
  const detailIds = useMemo(
    () => [
      ...new Set([
        selectedPortfolioId,
        ...(showTradeMarkers ? shownPortfolioIds : []),
      ].filter(Boolean)),
    ],
    [selectedPortfolioId, showTradeMarkers, shownPortfolioIds],
  )
  const portfolioRunQueries = useQueries({
    queries: detailIds.map((candidateId) => ({
      queryKey: ['portfolio-metrics-run', runId, candidateId],
      queryFn: ({ signal }: { signal: AbortSignal }) =>
        api.metricsPortfolioRun(runId, candidateId, signal),
      enabled: Boolean(runId && candidateId),
      staleTime: 60000,
      gcTime: 0,
    })),
  })
  const portfolioRunById = new Map<string, any>()
  portfolioRunQueries.forEach((query, index) => {
    const detail = query.data?.portfolio_run
    if (detail) portfolioRunById.set(detailIds[index], detail)
  })
  const selectedRun = portfolioRunById.get(selectedPortfolioId)
  const selectedRow = rows.find((row: any) => row.backtest_id === selectedPortfolioId)
  const summary = selectedRun?.summary || selectedRow || payload?.portfolio?.summary || rows[0] || {}
  const strategySummary = payload?.strategy_summary || {}
  const selectedSeries = (shownSeriesQuery.data?.series || []).find((item: any) => item.backtest_id === summary.backtest_id) || shownSeriesQuery.data?.series?.[0] || { x: [], y: [], label: 'Portfolio' }
  const shownSeries = shownSeriesQuery.data?.series || []
  const plotSeries = shownSeries.length ? shownSeries : [selectedSeries].filter(Boolean)
  const benchmarkContract = shownSeriesQuery.data?.benchmark_series || {}
  const benchmarkStatus = payload?.benchmark_status || {}
  const benchmarkSeries = Array.isArray(benchmarkContract.x) && Array.isArray(benchmarkContract.y)
    ? benchmarkContract.x.map((time: unknown, index: number) => ({
      time,
      value: benchmarkContract.y[index],
    }))
    : []
  const benchmarkLabel = benchmarkDisplayLabel(selectedRun?.benchmark_label || summary.benchmark_label || strategySummary.benchmark_label)
  const dataQuality = selectedRun?.data_quality || payload?.portfolio?.data_quality || {}
  const dataHealthStatus = dataQuality.status || (dataQuality.legacy_missing_validation ? 'legacy_missing_validation' : '-')
  const dataHealthStatusText = dataHealthLabel(dataHealthStatus, language)
  const hasLegacyValidationWarning = Boolean(dataQuality.legacy_missing_validation || dataQuality.validation_available === false)
  const turnoverSummary = selectedRun?.turnover_summary || {}
  const portfolioExposure = (row: any) => {
    const explicit = Number(row?.avg_gross_exposure)
    if (Number.isFinite(explicit)) return explicit
    const cash = Number(row?.avg_cash_weight)
    return Number.isFinite(cash) ? 1 - cash : null
  }
  const formatPortfolioPercent = (value: any) => {
    const numeric = Number(value)
    return Number.isFinite(numeric) ? `${(numeric * 100).toFixed(2)}%` : '-'
  }
  const portfolioMetricDisplay = (row: any, key: string) => {
    if (key === 'avg_gross_exposure') return formatPortfolioPercent(portfolioExposure(row))
    if (key === 'avg_turnover') return formatPortfolioPercent(row.avg_turnover)
    return formatMetricValue(key, row[key])
  }
  const passesPortfolioMin = (value: any, threshold: string) => {
    if (!threshold.trim()) return true
    const numericValue = Number(value)
    const numericThreshold = Number(threshold)
    if (!Number.isFinite(numericValue) || !Number.isFinite(numericThreshold)) return false
    return numericValue >= numericThreshold
  }
  const filteredPortfolioRows = useMemo(() => rows.filter((row: any) =>
    passesPortfolioMin(row.sharpe, minPortfolioSharpe) &&
    passesPortfolioMin(row.total_return, minPortfolioReturn) &&
    passesPortfolioMin(row.cagr, minPortfolioCagr) &&
    passesPortfolioMin(row.max_drawdown, minPortfolioMdd) &&
    passesPortfolioMin(row.rebalance_count, minPortfolioRebalances) &&
    passesPortfolioMin(row.avg_holdings, minPortfolioHoldings),
  ), [rows, minPortfolioSharpe, minPortfolioReturn, minPortfolioCagr, minPortfolioMdd, minPortfolioRebalances, minPortfolioHoldings])
  const sortedPortfolioRows = useMemo(
    () => sortPortfolioRows(filteredPortfolioRows, portfolioSortKey, portfolioSortDirection),
    [filteredPortfolioRows, portfolioSortKey, portfolioSortDirection],
  )
  const visiblePortfolioRows = portfolioLoadAll ? sortedPortfolioRows : sortedPortfolioRows.slice(0, 20)
  const portfolioTotalPages = Math.max(1, Math.ceil(visiblePortfolioRows.length / portfolioPageSize))
  const portfolioPageRows = visiblePortfolioRows.slice((portfolioPage - 1) * portfolioPageSize, portfolioPage * portfolioPageSize)
  const tradeMarkerTraces = showTradeMarkers
    ? plotSeries.flatMap((seriesItem: any, seriesIndex: number) => {
      const run = portfolioRunById.get(String(seriesItem?.backtest_id || ''))
      const equitySeries = (seriesItem.x || []).map((time: unknown, index: number) => ({
        time,
        value: (seriesItem.y || [])[index],
      }))
      return buildTradeMarkerTraces({
        equitySeries,
        tradeRows: Array.isArray(run?.allocation_change_rows) ? run.allocation_change_rows : [],
        equityScale,
        chartValue,
        language,
        includePrice: false,
      }).map((trace: any, traceIndex: number) => ({
        ...trace,
        name: `${trace.name} ${seriesIndex + 1}`,
        showlegend: false,
        legendgroup: `portfolio-${String(seriesItem?.backtest_id || seriesIndex)}`,
      }))
    })
    : []
  const portfolioPlotData: any[] = [
    ...plotSeries.map((item: any, index: number) => ({
      x: item.x || [],
      y: (item.y || []).map((value: unknown) => chartValue(value, equityScale)),
      type: 'scatter',
      mode: 'lines',
      name: overviewCandidateLabel(rows.find((row: any) => row.backtest_id === item.backtest_id) || item, strategySummary, rows),
      line: { color: seriesLineColor(index) },
      legendgroup: `portfolio-${String(item?.backtest_id || index)}`,
    })),
    ...(benchmarkVisible && benchmarkSeries.length ? [{
      x: benchmarkSeries.map((item: any) => item.time),
      y: benchmarkSeries.map((item: any) => chartValue(item.value, equityScale)),
      type: 'scatter',
      mode: 'lines',
      name: benchmarkLabel,
      line: { color: '#dfe6f5', dash: 'dash' },
    }] : []),
    ...tradeMarkerTraces,
  ]
  const headlineKpis = [
    ['Total Return', 'total_return'],
    ['CAGR', 'cagr'],
    ['Sharpe', 'sharpe'],
    ['Max Drawdown', 'max_drawdown'],
    ...(summary.intraday_max_drawdown !== null && summary.intraday_max_drawdown !== undefined
      ? [['Intraday Max Drawdown', 'intraday_max_drawdown'] as const]
      : []),
    ['Calmar', 'calmar'],
    ['Excess Return', 'excess_return'],
  ] as const
  const headlineToneClass = (key: string, value: any) => {
    if (key === 'max_drawdown' || key === 'intraday_max_drawdown') return 'tone-negative'
    const numeric = Number(value)
    if (!Number.isFinite(numeric)) return 'tone-neutral'
    if (numeric > 0) return 'tone-positive'
    if (numeric < 0) return 'tone-negative'
    return 'tone-neutral'
  }
  const diagnosticChips = [
    ['Benchmark', benchmarkLabel || '-'],
    ['Benchmark Return', portfolioMetricDisplay(summary, 'bah_total_return')],
    ['Active Rebalances', portfolioMetricDisplay(summary, 'active_rebalance_count')],
    ['Checkpoints', portfolioMetricDisplay(summary, 'rebalance_count')],
    ['Avg Holdings', portfolioMetricDisplay(summary, 'avg_holdings')],
    ['Avg Exposure', portfolioMetricDisplay(summary, 'avg_gross_exposure')],
    ['Avg Turnover', portfolioMetricDisplay(summary, 'avg_turnover')],
  ] as const
  const strategyValue = (key: string, fallback = '-') =>
    localizeStrategyRuleValue(key, String(strategySummary?.[key] || fallback), language)
  const configuredLogicSteps = Array.isArray(strategySummary.logic_steps)
    ? strategySummary.logic_steps.filter((step: any) => step && step.detail)
    : []
  const strategyFlow: ReadonlyArray<readonly [string, string]> = configuredLogicSteps.length
    ? configuredLogicSteps.map((step: any) => {
        const kind = String(step.kind || step.label)
        const actionNumber = kind === 'Action' ? String(step.label || '').match(/\d+/)?.[0] : undefined
        return [
          actionNumber ? `${kind} ${actionNumber}` : kind,
          logicDetailText(language, removePositionStateDefaultWeight(String(step.detail))),
        ] as const
      })
    : [
        ['Universe', strategyValue('asset_label')],
        ['Mode', strategyValue('mode_label')],
        ['Trigger', strategyValue('entry_rule')],
        ['Selection', strategyValue('parameter_domain_label')],
        ['Execution', strategySummary.execution_label ? strategyValue('execution_label') : strategyValue('workflow_label')],
      ] as const
  const healthRows = [
    ['Data Health', dataHealthStatusText],
    ['Effective Start', dataQuality.effective_start_date || '-'],
    [
      'Loaded Assets',
      Array.isArray(dataQuality.loaded_symbols) && dataQuality.loaded_symbols.length
        ? dataQuality.loaded_symbols.join(', ')
        : hasLegacyValidationWarning ? (language === 'zh-Hant' ? '未記錄' : 'not recorded') : '-',
    ],
    ['Trade Events', formatMetricValue('trade_events', turnoverSummary.trade_events)],
  ] as const
  const strategyNarrative = [
    strategyValue('asset_label', language === 'zh-Hant' ? '投資組合標的範圍' : 'Portfolio universe'),
    strategyValue('mode_label', language === 'zh-Hant' ? '已設定策略' : 'Configured strategy'),
    strategyValue('parameter_domain_label', language === 'zh-Hant' ? '固定策略' : 'Fixed strategy'),
    strategySummary.execution_label
      ? strategyValue('execution_label', language === 'zh-Hant' ? '已設定執行方式' : 'Configured execution')
      : strategyValue('workflow_label', language === 'zh-Hant' ? '已設定執行方式' : 'Configured execution'),
  ].filter(Boolean).join(' -> ')

  const selectAllPortfolioSeries = () => {
    const candidateIds = uniqueMetricsSeriesIds(visiblePortfolioRows.map((row: any) => row.backtest_id))
    if (shouldConfirmMetricsSeriesSelection(candidateIds)) {
      setPendingSelectAllIds(candidateIds)
      return
    }
    setShownPortfolioIds(candidateIds)
  }

  useEffect(() => {
    if (!sortedPortfolioRows.length) return
    const firstId = String(sortedPortfolioRows[0].backtest_id || '')
    setSelectedPortfolioId(firstId)
    setShownPortfolioIds(firstId ? [firstId] : [])
  }, [payload?.run_id])

  useEffect(() => {
    if (!sortedPortfolioRows.length) return
    setSelectedPortfolioId((current) =>
      sortedPortfolioRows.some((row: any) => row.backtest_id === current)
        ? current
        : String(sortedPortfolioRows[0].backtest_id || ''),
    )
  }, [sortedPortfolioRows])

  const handlePortfolioSort = (key: PortfolioSortKey) => {
    if (portfolioSortKey === key) {
      setPortfolioSortDirection((current) => current === 'desc' ? 'asc' : 'desc')
    } else {
      setPortfolioSortKey(key)
      setPortfolioSortDirection('desc')
    }
    setPortfolioPage(1)
  }

  useEffect(() => {
    setPortfolioPage((current) => Math.min(current, portfolioTotalPages))
  }, [portfolioTotalPages])

  return (
    <div className="page-stack metrics-overview-page">
      <TimeContextPanel summary={strategySummary} />
      <SectionCard
        captureId="equity_curve"
        title={t('metricsOverview.portfolioEquity')}
        subtitle={t('metricsOverview.portfolioEquitySubtitle')}
        actions={
          <div className="inline-actions">
            <BenchmarkToggleButton
              visible={benchmarkVisible}
              language={language}
              onChange={setBenchmarkVisible}
            />
            <TradeMarkersToggleButton
              visible={showTradeMarkers}
              language={language}
              onChange={setShowTradeMarkers}
            />
            <select
              className="text-input text-input-compact"
              value={equityScale}
              onChange={(event) => setEquityScale(event.target.value as EquityScale)}
              aria-label={language === 'zh-Hant' ? "資金曲線刻度" : 'Equity scale'}
            >
              <option value="linear">{language === 'zh-Hant' ? "線性刻度" : 'Linear Scale'}</option>
              <option value="log">{language === 'zh-Hant' ? "對數刻度" : 'Log Scale'}</option>
            </select>
          </div>
        }
      >
        {hasLegacyValidationWarning ? (
          <div className="page-warning portfolio-warning">
            {language === 'zh-Hant'
              ? '舊版投資組合回測：配置與貢獻資料仍可查看，但此結果未包含新版執行驗證報告。'
              : 'Legacy portfolio backtest: allocation and contribution data remain available, but this result does not include the newer execution validation report.'}
          </div>
        ) : null}
        <Plot
          data={portfolioPlotData}
          onClick={(event: any) => {
            const marker = pinnedTradeMarkerFromPlotClick(event)
            if (marker) setPinnedTradeMarker(marker)
          }}
          onHover={(event: any) => {
            const marker = pinnedTradeMarkerFromPlotClick(event)
            if (marker) setPinnedTradeMarker(marker)
          }}
          layout={makeChartLayout({
            xTitle: language === 'zh-Hant' ? '日期' : 'Date',
            yTitle: equityScale === 'log'
              ? language === 'zh-Hant' ? '資金曲線（對數）' : 'Equity Curve (Log)'
              : language === 'zh-Hant' ? '資金曲線' : 'Equity Curve',
            legend: { orientation: 'h' },
            yaxis: { type: equityScale },
            uirevision: `portfolio-equity-${runId || 'default'}-${equityScale}-${benchmarkVisible ? 'benchmark' : 'no-benchmark'}-${showTradeMarkers ? 'markers' : 'no-markers'}`,
          })}
          config={plotConfig}
          className="plot-card"
          useResizeHandler
          style={{ width: '100%', height: '420px' }}
        />
        {benchmarkStatus.status === 'unavailable' ? (
          <div className="page-warning portfolio-warning" role="status">
            {language === 'zh-Hant'
              ? `已設定基準，但今次結果未提供獨立基準曲線（${String(benchmarkStatus.reason_code || '資料未產生')}）。`
              : `A benchmark is configured, but this result has no independent benchmark curve (${String(benchmarkStatus.reason_code || 'series unavailable')}).`}
          </div>
        ) : null}
        {showTradeMarkers ? <TradeMarkerInfoPanel marker={pinnedTradeMarker} language={language} /> : null}
      </SectionCard>

      <SectionCard
        captureId="strategy_list"
        title={t('metricsOverview.strategyTable')}
        actions={
          <div className="inline-actions">
            <select className="text-input text-input-compact" value={String(portfolioPageSize)} onChange={(event) => { setPortfolioPageSize(Number(event.target.value)); setPortfolioPage(1) }}>
              {[10, 20, 50, 100].map((size) => <option key={size} value={size}>{pageSizeText(language, size)}</option>)}
            </select>
            <button className="ghost-button backtest-load-all-button" onClick={() => { setPortfolioLoadAll((current) => !current); setPortfolioPage(1) }}>
              {loadAllBacktestButtonLabel(language, portfolioLoadAll)}
            </button>
            <button className="ghost-button" onClick={selectAllPortfolioSeries}>{t('common.selectAll')}</button>
            <button className="ghost-button" onClick={() => setShownPortfolioIds([])}>{t('common.clearAll')}</button>
          </div>
        }
      >
        <div className="filter-grid">
          <input className="text-input" placeholder={thresholdText(language, 'Sharpe')} value={minPortfolioSharpe} onChange={(event) => { setMinPortfolioSharpe(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Return')} value={minPortfolioReturn} onChange={(event) => { setMinPortfolioReturn(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'CAGR')} value={minPortfolioCagr} onChange={(event) => { setMinPortfolioCagr(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'MDD')} value={minPortfolioMdd} onChange={(event) => { setMinPortfolioMdd(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Checkpoints')} value={minPortfolioRebalances} onChange={(event) => { setMinPortfolioRebalances(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Avg Holdings')} value={minPortfolioHoldings} onChange={(event) => { setMinPortfolioHoldings(event.target.value); setPortfolioPage(1) }} />
        </div>
        <div className="data-table-wrap paged-table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>{t('common.show')}</th>
                <th>{t('common.select')}</th>
                <th>{t('common.number')}</th>
                <th>{t('common.label')}</th>
                <PortfolioSortableHeader
                  label={metricLabel(language, 'Sharpe')}
                  sortKey="sharpe"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  label={metricLabel(language, 'Checkpoints')}
                  sortKey="rebalance_count"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  label={metricLabel(language, 'Exposure')}
                  sortKey="avg_gross_exposure"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  label={metricLabel(language, 'Total Return')}
                  sortKey="total_return"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  label={metricLabel(language, 'Max Drawdown')}
                  sortKey="max_drawdown"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <th className="action-column-header">{t('common.actions')}</th>
              </tr>
            </thead>
            <tbody>
              {portfolioPageRows.map((row: any, index: number) => (
                <tr key={row.backtest_id} className={row.backtest_id === selectedPortfolioId ? 'row-selected' : ''} tabIndex={0} onKeyDown={event=>{if(event.key==='Enter' && event.target===event.currentTarget)setSelectedPortfolioId(row.backtest_id)}} onClick={() => setSelectedPortfolioId(row.backtest_id)}>
                  <td onClick={(event) => event.stopPropagation()}>
                    <input
                      type="checkbox"
                      checked={shownPortfolioIds.includes(row.backtest_id)}
                      onChange={(event) =>
                        setShownPortfolioIds((current) =>
                          event.target.checked
                            ? [...new Set([...current, row.backtest_id])]
                            : current.filter((value) => value !== row.backtest_id),
                        )
                      }
                    />
                  </td>
                  <td onClick={(event) => event.stopPropagation()}>
                    <input
                      type="radio"
                      name="selected-portfolio"
                      checked={row.backtest_id === selectedPortfolioId}
                      onChange={() => setSelectedPortfolioId(row.backtest_id)}
                    />
                  </td>
                  <td>{(portfolioPage - 1) * portfolioPageSize + index + 1}</td>
                  <td><span className="mosaic-private-text" data-private-strategy title={row.backtest_id}>{overviewCandidateLabel(row, strategySummary, rows)}</span></td>
                  <td>{formatCell(row.sharpe)}</td>
                  <td>{formatMetricValue('rebalance_count', row.rebalance_count)}</td>
                  <td>{formatPortfolioPercent(portfolioExposure(row))}</td>
                  <td>{formatMetricValue('total_return', row.total_return)}</td>
                  <td>{formatMetricValue('max_drawdown', row.max_drawdown)}</td>
                  <td className="action-column-cell" onClick={(event) => event.stopPropagation()}>
                    <div className="row-actions row-actions-compact">
                      <button className="inline-action-button inline-action-button-compact" onClick={() => navigate({ to: '/metrics/backtests', search: { runId, backtestId: row.backtest_id } })}>{labelText(language, 'Backtest')}</button>
                      <button className="inline-action-button inline-action-button-compact" onClick={() => navigate({ to: '/metrics/parameter-matrix', search: { runId, backtestId: row.backtest_id } })}>{labelText(language, 'Heatmap')}</button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="pagination-row">
          <button className="ghost-button" disabled={portfolioPage <= 1} onClick={() => setPortfolioPage((current) => Math.max(1, current - 1))}>{t('common.previous')}</button>
          <span className="muted">{pageText(language, portfolioPage, portfolioTotalPages)}</span>
          <button className="ghost-button" disabled={portfolioPage >= portfolioTotalPages} onClick={() => setPortfolioPage((current) => Math.min(portfolioTotalPages, current + 1))}>{t('common.next')}</button>
        </div>
      </SectionCard>

      <SectionCard
        title={t('metricsOverview.selectedStrategySummary')}
        subtitle={<span className="mosaic-private-text" data-private-strategy>{`${t('metricsOverview.currentSelection')}: ${overviewCandidateLabel(summary, strategySummary, rows) || selectedPortfolioId || (language === 'zh-Hant' ? '投資組合' : 'Portfolio')}`}</span>}
      >
        <div className="portfolio-command-summary">
          <div className="portfolio-headline-strip">
            {headlineKpis.map(([label, key]) => (
              <div key={key} className="portfolio-headline-metric">
                <span className="portfolio-headline-label">{metricLabel(language, label)}</span>
                <span className={`portfolio-headline-value ${headlineToneClass(key, summary[key])}`}>
                  {portfolioMetricDisplay(summary, key)}
                </span>
              </div>
            ))}
          </div>

          <div className="portfolio-logic-layout">
            <div className="portfolio-flow-panel">
              <div className="portfolio-flow-title">{labelText(language, 'Strategy Logic')}</div>
              {configuredLogicSteps.length ? null : (
                <div className="portfolio-strategy-sentence" data-private-strategy>{strategyNarrative}</div>
              )}
              <div className="portfolio-flow-rail">
                {strategyFlow.map(([label, value], index) => (
                  <div key={`${label}-${index}`} className="portfolio-flow-node">
                    <span className="portfolio-flow-label">{logicKindLabel(language, label)}</span>
                    <span className="portfolio-flow-value" data-private-strategy>{value}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>

          <div className="portfolio-status-rail">
            <span className="portfolio-status-rail-title">{labelText(language, 'Run Health')}</span>
            {healthRows.map(([label, value]) => (
              <div key={label} className="portfolio-status-item">
                <span>{labelText(language, label)}</span>
                <strong>{value}</strong>
              </div>
            ))}
          </div>

          <div className="portfolio-chip-panel">
            {diagnosticChips.map(([label, value]) => (
              <div key={label} className="portfolio-diagnostic-chip">
                <span className="portfolio-chip-label">{metricLabel(language, label)}</span>
                <span className="portfolio-chip-value">{value}</span>
              </div>
            ))}
          </div>
        </div>
      </SectionCard>
      {pendingSelectAllIds ? (
        <MetricsSeriesConfirmDialog
          count={pendingSelectAllIds.length}
          language={language}
          onCancel={() => setPendingSelectAllIds(null)}
          onConfirm={() => {
            setShownPortfolioIds(pendingSelectAllIds)
            setPendingSelectAllIds(null)
          }}
        />
      ) : null}
    </div>
  )
}

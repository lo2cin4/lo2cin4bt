import { memberEmbed, useMobileMemberEmbed } from '../memberEmbed'
import {metricTone,signedDifference} from '../components/metricPresentation'
import {StrategyPerformanceMetrics,STRATEGY_PERFORMANCE_METRICS} from '../components/StrategyPerformanceMetrics'
import {AccountBenchmarkSummary,useNativeBenchmark,pairedAccountTraces} from '../components/AccountBenchmark'
import {SelectedCashCycles} from '../components/SelectedCashCycles'
import {overviewRankedRows} from '../components/selectedSummaryFields'
import { useEffect, useMemo, useState } from 'react'
import { useNavigate, useRouterState } from '../routing'
import type { UseQueryResult } from '@tanstack/react-query'
import { useQueries, useQuery } from '@tanstack/react-query'

import { api } from '../api'
import { parseNumericFilterInput, passesNumericMinFilter, toFiniteNumber } from '../frontendTruth.js'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Language, useCopy } from '../i18n'
import { BenchmarkToggleButton } from '../components/BenchmarkToggleButton'
import { InfoHint } from '../components/InfoHint'

import { Plot, preloadPlotly, privateTradeRows } from '../components/LazyPlot'
import { MetricsSeriesConfirmDialog } from '../components/MetricsSeriesConfirmDialog'
import { MissingState } from '../components/MissingState'
import { SectionCard } from '../components/SectionCard'
import { SelectedNativeAnalysis,useSelectedCandidateDetail } from '../components/SelectedNativeAnalysis'
import { localizeStrategyRuleValue } from '../components/StrategyRulesPanel'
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
  loadAllBacktestButtonLabel,
  metricHasFiniteValue,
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

function PortfolioSortableHeader({
  label,
  hint,
  disabled,
  language,
  sortKey,
  activeKey,
  direction,
  onChange,
}: {
  label: any
  hint?: any
  disabled?: boolean
  language: Language
  sortKey: string
  activeKey: string
  direction: PortfolioSortDirection
  onChange: (key: any) => void
}) {
  const active = activeKey === sortKey
  const nextAscending=active && direction==='desc'
  const action=language==='zh-Hant'?`${label}：${nextAscending?'由小至大排序':'由大至小排序'}`:`Sort ${label} ${nextAscending?'ascending':'descending'}`
  return (
    <th aria-sort={active ? (direction === 'asc' ? 'ascending' : 'descending') : 'none'}>
      <button
        type="button"
        className="table-sort-button"
        aria-label={action}
        title={action}
        disabled={disabled}
        aria-pressed={active}
        onClick={() => onChange(sortKey)}
      >
        <span className="table-sort-indicator" key={active ? direction : 'inactive'} aria-hidden="true">
          {active ? (direction === 'asc' ? '▲' : '▼') : '▽'}
        </span>
        <span>{label}</span>
      </button>
      {hint}
    </th>
  )
}

function MetricsFilterActions({ open, count, onToggle, onClear, language }: {
  open: boolean
  count: number
  onToggle: () => void
  onClear: () => void
  language: Language
}) {
  return (
    <>
      <button type="button" className="ghost-button" aria-expanded={open} aria-controls="metrics-thresholds" onClick={onToggle}>
        {language === 'zh-Hant' ? '篩選條件' : 'Filters'}
        {count > 0 && <span className="metrics-filter-count"> ({count})</span>}
      </button>
      {count > 0 && <button type="button" className="ghost-button" onClick={onClear}>
        {language === 'zh-Hant' ? '清除篩選' : 'Clear filters'}
      </button>}
    </>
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
  'Show Advanced Raw Metrics': '進階績效指標',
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
  Std: {en:'Variation in returns over the measured period, before annualizing the estimate.','zh-Hant':'回報在量度期間的波動幅度，尚未年化處理。'},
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

const OVERVIEW_QUERY = { staleTime: 60000, gcTime: 0 } as const
// Keep saved series for the same run and candidate while visiting a sibling tab.
const SERIES_QUERY = { ...OVERVIEW_QUERY, gcTime: OVERVIEW_QUERY.staleTime } as const

function chartValue(value: unknown, scale: EquityScale): number | null {
  const numeric = toFiniteNumber(value)
  if (numeric === null) return null
  if (scale === 'log' && numeric <= 0) return null
  return numeric
}

const SERIES_LINE_PALETTE = ['#e1b12c', '#7e9bcc', '#62d5a8', '#ff9f80', '#b987ff', '#58c7f3', '#f3d66b', '#f08fb6']

function seriesLineColor(index: number): string {
  if (index < SERIES_LINE_PALETTE.length) return SERIES_LINE_PALETTE[index]
  return `hsl(${Math.round((index * 137.508) % 360)} 72% 66%)`
}

function overviewUtc(value: unknown): string | null {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.test(value)) return null
  const calendar = new Date(value.slice(0, 10) + 'T00:00:00Z')
  const parsed = new Date(value)
  if (!Number.isFinite(calendar.getTime()) || calendar.toISOString().slice(0, 10) !== value.slice(0, 10) || !Number.isFinite(parsed.getTime())) return null
  return parsed.toISOString().slice(0, 16).replace('T', ' ') + ' UTC'
}

function formatOverviewUtc(value: unknown, language: Language): string {
  return overviewUtc(value) ?? (language === 'zh-Hant' ? '未提供有效日期' : 'Valid date unavailable')
}

export function hasUnavailableNativeBenchmark(payload: any): boolean {
  return payload?.result_type === 'usdt_perpetual' && payload?.benchmark_status?.status === 'unavailable'
}

function publishedOverviewCategories(payload: any): any[] {
  const rows = payload?.rows || []
  const ids = new Set(rows.map((row: any) => row.backtest_id))
  return (payload?.available_categories || []).filter((category: any) => {
    const metric = CATEGORY_OBJECTIVES[category.id]?.key
    return (!metric || metricHasFiniteValue(rows, metric))
      && (payload?.categories?.[category.id] || []).some((id: string) => ids.has(id))
  })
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

function OverviewTableName({ label, mosaic }: { label: string; mosaic: boolean }) {
  const split = label.search(/ (?:·|[–—-]) (?=[\w.]+?=)/)
  return <span className="mosaic-private-text craft-name" data-private-strategy title={mosaic ? undefined : label}>
    <span>{split === -1 ? label : label.slice(0, split)}</span>
    {split !== -1 && <small>{label.slice(split + 3)}</small>}
  </span>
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
  const label = language === 'zh-Hant'
    ? '與基準的報酬差'
    : 'Return gap'
  return {label,value:signedDifference(value,language)}
}

function formatMetricValueForLanguage(key: string, value: any, fallback: string, language: Language) {
  if (key === 'excess_return') return signedDifference(value,language)
  if (PERCENT_METRIC_KEYS.has(key)) return formatPercentCell(value, fallback)
  if (COUNT_METRIC_KEYS.has(key)) return formatCountCell(value, fallback)
  return formatFixedCell(value, fallback)
}

export function MetricsOverviewPage() {
  const search = useRouterState({ select: (state) => state.location.search })
  const runId = search.runId || ''
  const hasResolvedRun = Boolean(runId)
  const language = useAppStore(state => state.language)
  const mosaic = useAppStore(state => state.shareMosaicMode) || search.captureMosaic === '1'
  const formatMetricValue = (key: string, value: unknown, fallback = '—') =>
    formatMetricValueForLanguage(key, value, fallback, language)
  useEffect(() => {
    if (runId) preloadPlotly()
  }, [runId])
  const overviewQuery = useQuery({
    queryKey: ['metrics-overview', runId],
    queryFn: ({ signal }) => api.metricsOverview(runId, signal),
    enabled: hasResolvedRun,
    staleTime: 60000,
    gcTime: 0,
  })

  const t = useCopy(language)
  if (hasResolvedRun && overviewQuery.isPending) return <div className="page-loading" role="status">{t('common.loading.metricsOverview')}</div>
  if (!overviewQuery.error && overviewQuery.data?.result_type === 'portfolio') {
    return <PortfolioMetricsOverview payload={overviewQuery.data} formatCell={formatFixedCell} formatMetricValue={formatMetricValue} mosaic={mosaic} />
  }

  return <RankedMetricsOverview overviewQuery={overviewQuery} />
}

function RankedMetricsOverview({ overviewQuery }: {
  overviewQuery: UseQueryResult<Awaited<ReturnType<typeof api.metricsOverview>>>
}) {
  const mobileEmbed = useMobileMemberEmbed()
  const navigate = useNavigate()
  const search = useRouterState({ select: (state) => state.location.search }) as Record<string, string | undefined>
  const mosaic = useAppStore((state) => state.shareMosaicMode) || search.captureMosaic === '1'
  const selectedMetricsRunId = useAppStore((state) => state.selectedMetricsRunId)
  const setSelectedMetricsRunId = useAppStore((state) => state.setSelectedMetricsRunId)
  const selectedCategory = useAppStore((state) => state.selectedCategory)
  const setSelectedCategory = useAppStore((state) => state.setSelectedCategory)
  const selectedBacktestId = useAppStore((state) => state.selectedBacktestId)
  const setSelectedBacktestId = useAppStore((state) => state.setSelectedBacktestId)
  const benchmarkVisible = useAppStore((state) => state.benchmarkVisible)
  const setBenchmarkVisible = useAppStore((state) => state.setBenchmarkVisible)
  const language = useAppStore((state) => state.language)
  const formatMetricValue = (key: string, value: any, fallback = '—') => formatMetricValueForLanguage(key, value, fallback, language)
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
  const [expandTableOnConfirm, setExpandTableOnConfirm] = useState(false)

  const runId = search.runId || ''
  const hasResolvedRun = Boolean(runId)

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
    ...SERIES_QUERY,
  })

  useEffect(() => {
    if (runId && runId !== selectedMetricsRunId) {
      setSelectedMetricsRunId(runId)
    }
  }, [runId, selectedMetricsRunId, setSelectedMetricsRunId])


  useEffect(() => {
    setLoadAll((current) => (current ? false : current))
    setPage((current) => (current === 1 ? current : 1))
  }, [runId])

  const [sortDirection,setSortDirection] = useState<PortfolioSortDirection>('desc')
  const [tableSortKey,setTableSortKey] = useState('')
  const rows = overviewQuery.data?.rows || []
  const availableAdvancedKpis = useMemo(() => ADVANCED_KPIS.filter(([, key]) => metricHasFiniteValue(rows, key)), [rows])
  const multipleCandidates = rows.length > 1
  const [filtersOpen, setFiltersOpen] = useState(false)
  const activeFilters = [
    minSharpe, minReturn, minCalmar, maxMdd, nativeOverview ? minCycleWinPercent : cashOverview ? '' : minWinRate,
    !cashOverview ? minTradeCount : '',
  ].filter((value) => parseNumericFilterInput(value) !== null).length
  const clearFilters = () => {
    setMinSharpe('')
    setMinReturn('')
    setMinCalmar('')
    setMaxMdd('')
    setMinCycleWinPercent('')
    setMinWinRate('')
    setMinTradeCount('')
    setPage(1)
  }
  const eligibleRows = useMemo(() => rows.length <= 1 ? rows : rows.filter((row: any) =>
    passesNumericMinFilter(row.sharpe, minSharpe)
    && passesNumericMinFilter(row.total_return, minReturn)
    && passesNumericMinFilter(row.calmar, minCalmar)
    && passesNumericMinFilter(row.max_drawdown, maxMdd)
    && (!nativeOverview || passesNumericMinFilter(row.closed_cycle_win_rate, minCycleWinPercent, 100))
    && (cashOverview || nativeOverview || passesNumericMinFilter(row.win_rate, minWinRate))
    && (cashOverview || passesNumericMinFilter(nativeOverview ? row.fill_count : row.trade_count, minTradeCount))
  ), [rows, minSharpe, minReturn, minCalmar, maxMdd, minWinRate, minCycleWinPercent, minTradeCount, nativeOverview, cashOverview])
  const objective = CATEGORY_OBJECTIVES[effectiveCategory] || CATEGORY_OBJECTIVES.top_3_sharpe
  const filteredRows = useMemo(()=>overviewRankedRows(eligibleRows,tableSortKey || objective.key,sortDirection,loadAll),[eligibleRows,tableSortKey,objective.key,sortDirection,loadAll])
  useEffect(() => {
    if (!overviewQuery.data) return
    const [first] = overviewRankedRows(eligibleRows, objective.key, 'desc', false)
    setPage(1)
    setSelectedIds(first ? [first.backtest_id] : [])
    // Category changes reset the plotted selection; column sorts and threshold edits leave it intact.
  }, [overviewQuery.data, effectiveCategory])


  useEffect(() => {
    if (!eligibleRows.length) return
    if (!selectedBacktestId || !eligibleRows.some((row: any) => row.backtest_id === selectedBacktestId)) {
      setSelectedBacktestId((filteredRows[0] || eligibleRows[0]).backtest_id)
    }
  }, [eligibleRows, filteredRows, selectedBacktestId, setSelectedBacktestId])

  const selectedRow = eligibleRows.find((row: any) => row.backtest_id === selectedBacktestId) || filteredRows[0] || eligibleRows[0]
  const selectedDetail=useSelectedCandidateDetail(runId,selectedRow?.backtest_id||'',Boolean(hasResolvedRun && selectedRow && overviewQuery.data?.result_type!=='portfolio'))
  const nativeSelected=selectedDetail.data?.result_type==='usdt_perpetual'
  const accountBenchmark=useNativeBenchmark(selectedDetail.data,runId,selectedRow?.backtest_id||'')
  const accountPair=accountBenchmark.valid && accountBenchmark.report?.available ? accountBenchmark.report : null
  const objectiveDisplay = cashPriceReference && objective.key === 'excess_return' ? <>{referenceMetricLabel(objective.label)} <InfoHint label={referenceMetricLabel(objective.label)} body={priceReferenceHelp} /></> : metricLabel(language, objective.label)
  const totalPages = Math.max(1, Math.ceil(filteredRows.length / pageSize))
  const pageRows = filteredRows.slice((page - 1) * pageSize, page * pageSize)

  const selectAllSeries = () => {
    const candidateIds = uniqueMetricsSeriesIds(filteredRows.map((row: any) => row.backtest_id))
    if (shouldConfirmMetricsSeriesSelection(candidateIds)) {
      setExpandTableOnConfirm(false)
      setPendingSelectAllIds(candidateIds)
      return
    }
    setSelectedIds(candidateIds)
  }

  const rankedCurveRows = overviewRankedRows(eligibleRows, objective.key, 'desc', true)
  const showAllCurveRows = (count: number) => {
    setLoadAll(true)
    setPageSize(current => Math.max(current, [10, 20, 50, 100].find(size => size >= count) ?? 100))
    setPage(1)
  }
  const curveMode = (all: boolean) => {
    const ids = uniqueMetricsSeriesIds((all ? rankedCurveRows : rankedCurveRows.slice(0, 10)).map(row => row.backtest_id))
    if (all && shouldConfirmMetricsSeriesSelection(ids)) {
      setExpandTableOnConfirm(true)
      setPendingSelectAllIds(ids)
      return
    }
    if (all) showAllCurveRows(ids.length)
    else {
      setLoadAll(false)
      setPage(1)
    }
    setSelectedIds(ids)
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
        name: mosaic ? `Strategy ${rows.findIndex((row: any) => row.backtest_id === item.backtest_id) + 1 || index + 1}` : overviewCandidateLabel(rows.find((row: any) => row.backtest_id === item.backtest_id) || item, overviewQuery.data?.strategy_summary, rows),
        customdata: item.backtest_id,
        line: { color: seriesLineColor(index) },
      }))
    if(accountPair && benchmarkVisible) series.push(...pairedAccountTraces(accountPair,accountPair.pair_contract.money_scale,language,true).slice(1))
    if (!accountPair && referenceAvailable && benchmarkVisible && seriesQuery.data?.benchmark_series) {
      series.push({
        x: seriesQuery.data.benchmark_series.x,
        y: seriesQuery.data.benchmark_series.y,
        type: 'scatter',
        mode: 'lines',
        name: cashPriceReference ? (language === 'zh-Hant' ? '市場價格比較' : 'Market price comparison') : mosaic ? 'Benchmark' : seriesQuery.data.benchmark_series.label,
        line: { dash: 'dash', color: '#7e9bcc' },
      })
    }
    return series
  }, [accountPair, benchmarkVisible, seriesQuery.data, rows, overviewQuery.data?.strategy_summary, referenceAvailable, cashPriceReference, language, mosaic])

  const plottedSeries = seriesQuery.data?.series || []
  const strategyCurveCount = plottedSeries.filter(item => item.x?.length && item.y?.length).length
  const rankingLimit = Math.min(10, strategyCurveCount)
  const curveCurrencies = plottedSeries.map((item: any) => {
    if (cashOverview) return (overviewQuery.data as any)?.candidate_metadata?.[item.backtest_id]?.currency
    return selectedDetail.data?.run_id === runId && selectedDetail.data?.backtest_id === item.backtest_id
      ? selectedDetail.data?.execution_spec?.account?.identity?.base_currency : undefined
  })
  const curveCurrency = curveCurrencies.length && curveCurrencies.every((value: unknown) => typeof value === 'string' && value && value === curveCurrencies[0])
    ? curveCurrencies[0] : undefined
  const curveUsesPriceReference = !accountPair && referenceAvailable && cashPriceReference && Boolean(seriesQuery.data?.benchmark_series)
  const showingPriceReference = curveUsesPriceReference && benchmarkVisible
  const equityAxisLabel = seriesQuery.data?.display_basis === 'index_base_100'
    ? language === 'zh-Hant' ? '策略淨值指數（起點 100）' : 'Strategy equity index (starts at 100)'
    : showingPriceReference
    ? language === 'zh-Hant' ? '策略淨值／市場價格比較' : 'Strategy equity / Market price comparison'
    : (language === 'zh-Hant' ? '帳戶淨值' : 'Account equity') + (curveCurrency ? ` (${curveCurrency})` : '')

  const formatCell = formatFixedCell
  const curveAxisTitle = cashOverview || nativeOverview ? equityAxisLabel : language==='zh-Hant' ? '曲線數值' : 'Curve value'

  if (runId && overviewQuery.isLoading) return <div className="page-loading" role="status">{t('common.loading.metricsOverview')}</div>
  if (!runId) return <MissingState message={language === 'zh-Hant' ? '請先選擇回測結果。' : 'Select a backtest result to continue.'} />
  if (overviewQuery.error || !overviewQuery.data) return <div className="page-error">{language === 'zh-Hant' ? '無法載入本次回測的指標總覽。' : 'Unable to load the metrics overview for this run.'}</div>

  const curveConfirmation = pendingSelectAllIds ? (
    <MetricsSeriesConfirmDialog
      count={pendingSelectAllIds.length}
      language={language}
      inline={memberEmbed}
      onCancel={() => setPendingSelectAllIds(null)}
      onConfirm={() => {
        setSelectedIds(pendingSelectAllIds)
        if (expandTableOnConfirm) showAllCurveRows(pendingSelectAllIds.length)
        setPendingSelectAllIds(null)
      }}
    />
  ) : null
  const overviewChartAndTable = (
    <>
      <SectionCard
        captureId="equity_curve"
        title={t('metricsOverview.title')}
      >
        <div className="control-row control-row-wrap overview-chart-controls">
          {strategyCurveCount <= 1 ? <span className="muted" data-testid="overview-curve-label">
            {language === 'zh-Hant' ? '代表策略曲線' : 'Representative strategy curve'}
          </span> : <select className="text-input" aria-label={language==='zh-Hant'?'策略分組':'Strategy category'} value={effectiveCategory} onChange={(event) => {setSelectedCategory(event.target.value);setTableSortKey('');setSortDirection('desc');setPage(1)}}>
            {publishedCategories.map((category: any) => (
              <option key={category.id} value={category.id}>{language === 'zh-Hant' && CATEGORY_OBJECTIVES[category.id]
                ? category.id === 'top_3_lowest_mdd' ? `回撤較小的前 ${rankingLimit} 名` : `${referenceMetricLabel(CATEGORY_OBJECTIVES[category.id].label)}前 ${rankingLimit} 名`
                : cashPriceReference && CATEGORY_OBJECTIVES[category.id] ? `Top ${rankingLimit} ${referenceMetricLabel(CATEGORY_OBJECTIVES[category.id].label)}` : (category.label || category.id).replace(/\btop\s+\d+\b/gi, `Top ${rankingLimit}`)}</option>
            ))}
            {!publishedCategories.length ? <option value="">{language === 'zh-Hant' ? '未提供排名分組' : 'Ranking unavailable'}</option> : null}
          </select>}
          {rankedCurveRows.length > 1 && <div className="inline-actions">
            <button type="button" className="ghost-button" data-testid="overview-all-curves" onClick={() => curveMode(true)}>
              {language === 'zh-Hant' ? '顯示全部曲線' : 'Show all curves'}
            </button>
            <button type="button" className="ghost-button" onClick={() => curveMode(false)}>
              {language === 'zh-Hant' ? `顯示前 ${Math.min(10, rankedCurveRows.length)} 名` : `Show top ${Math.min(10, rankedCurveRows.length)}`}
            </button>
            {loadAll && !seriesQuery.isFetching && <span className="muted" data-testid="overview-all-curves-count">
              {language === 'zh-Hant' ? `已顯示 ${strategyCurveCount}／${rankedCurveRows.length} 條` : `Showing ${strategyCurveCount} of ${rankedCurveRows.length} curves`}
            </span>}
          </div>}
          {accountPair ? <BenchmarkToggleButton visible={benchmarkVisible} language={language} onChange={setBenchmarkVisible} /> : hasUnavailableNativeBenchmark(overviewQuery.data) || cashOverview && referenceStatus !== 'available' ? <span className="muted" data-testid="native-benchmark-unavailable">
            {referenceStatus === 'not_configured' ? (language === 'zh-Hant' ? '未設定比較標的' : 'Comparison instrument not configured') : (language === 'zh-Hant' ? '未保存基準曲線' : 'Benchmark curve not saved')}{' '}
            <InfoHint label={language === 'zh-Hant' ? '基準比較' : 'Benchmark comparison'} body={language === 'zh-Hant'
              ? '未保存獨立基準帳戶；市場價格線不能視為帳戶報酬。'
              : 'No saved benchmark account; market prices are not account returns.'} />
          </span> : <BenchmarkToggleButton
            visible={benchmarkVisible} marketReference={curveUsesPriceReference}
            language={language} onChange={setBenchmarkVisible}
          />}
        </div>
        {memberEmbed && curveConfirmation}
        {mobileEmbed && plottedSeries.length > 0 && !seriesQuery.error && <p className="overview-mobile-chart-unit">{curveAxisTitle}</p>}
        {seriesQuery.error ? <div className="page-error">{language === 'zh-Hant' ? '無法載入曲線資料。' : 'Unable to load curve data.'}</div> : !selectedIds.length ? <p className="muted">{language === 'zh-Hant' ? '請選取策略以顯示曲線。' : 'Select a strategy to show its curve.'}</p> : !plottedSeries.length ? <p className={seriesQuery.isFetching ? "muted inline-loading" : "muted"} role="status">{seriesQuery.isFetching ? (language === 'zh-Hant' ? '正在載入曲線…' : 'Loading curves…') : (language === 'zh-Hant' ? '目前沒有可顯示的曲線。' : 'No curves are available.')}</p> : <Plot
          data={plotData}
          layout={makeChartLayout({
            xTitle: mobileEmbed ? undefined : language==='zh-Hant' ? '時間' : 'Time',
            yTitle: mobileEmbed ? undefined : curveAxisTitle,
            ...(mobileEmbed ? {margin:{l:38,r:8,t:10,b:36},xaxis:{nticks:4,tickangle:0},yaxis:{nticks:5,tickformat:'~s'}} : {}),
            legend: { orientation: 'h' },
          })}
          config={plotConfig}
          className="plot-card"
          useResizeHandler
          style={{ width: '100%', height: '310px' }}
          onClick={(event: any) => {
            const backtestId = event?.points?.[0]?.data?.customdata
            if (backtestId) setSelectedBacktestId(String(backtestId))
          }}
        />}
      </SectionCard>

      <SectionCard
        captureId="strategy_list"
        title={t('metricsOverview.strategyTable')}
        actions={
          <div className="inline-actions">
            {multipleCandidates && <>
              <MetricsFilterActions open={filtersOpen} count={activeFilters} language={language} onToggle={() => setFiltersOpen((open) => !open)} onClear={clearFilters} />
            <select className="text-input text-input-compact" value={String(pageSize)} onChange={(event) => { setPageSize(Number(event.target.value)); setPage(1) }}>
              {[10, 20, 50, 100].map((size) => <option key={size} value={size}>{pageSizeText(language, size)}</option>)}
            </select>
            <button className="ghost-button" onClick={selectAllSeries}>{t('common.selectAll')}</button>
            <button className="ghost-button" onClick={() => setSelectedIds([])}>{t('common.clearAll')}</button>
            </>}
            {multipleCandidates && <button className="ghost-button backtest-load-all-button" onClick={() => { setLoadAll((current) => !current); setPage(1) }}>
              {loadAll ? (language === 'zh-Hant' ? '返回所選排名' : 'Return to selected ranking') : loadAllBacktestButtonLabel(language, false)}
            </button>}
          </div>
        }
      >
        {multipleCandidates && <div id="metrics-thresholds" className="filter-grid metrics-thresholds" hidden={!filtersOpen} {...(!filtersOpen && { inert: '' })}>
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
        </div>}
        {cashOverview && <InfoHint label={language==='zh-Hant'?'交易品質':'Trade quality'} body={language==='zh-Hant'?'交易品質只顯示目前選取的回測，不能用來篩選整張表。':'Trade quality is shown only for the selected backtest and cannot be used to filter the whole table.'} />}
        <p className="mobile-table-hint">{t('common.scrollTable')}</p>
        <div className="data-table-wrap" role="region" aria-label={t('metricsOverview.strategyTable')} tabIndex={0}>
          <table className="data-table strategy-results overview-strategy-table">
            <thead>
              <tr>
                <th>{t('common.show')}</th>
                <th>{t('common.select')}</th>
                <th>{t('common.number')}</th>
                <th>{t('common.label')}</th>
                {(['top_3_sharpe','top_3_sortino','top_3_lowest_mdd'] as const).map(category=>{
                  const item=CATEGORY_OBJECTIVES[category]
                  return <PortfolioSortableHeader key={category} language={language} label={labelText(language,category==='top_3_lowest_mdd'?'Max Drawdown':item.label)}
                    hint={metricHelp[category==='top_3_lowest_mdd'?'Max Drawdown':item.label]?.[language] ? <InfoHint label={labelText(language,item.label)} body={metricHelp[category==='top_3_lowest_mdd'?'Max Drawdown':item.label][language]} /> : null}
                    sortKey={item.key} activeKey={tableSortKey || objective.key} direction={sortDirection}
                    disabled={!metricHasFiniteValue(rows, item.key)}
                    onChange={()=>{setSortDirection((tableSortKey || objective.key)===item.key && sortDirection==='desc'?'asc':'desc');setTableSortKey(item.key);setPage(1)}} />
                })}
                {!['sharpe','sortino','max_drawdown'].includes(objective.key) && <th>{objectiveDisplay}</th>}
                {!cashOverview && <th>{metricLabel(language,nativeOverview?'Actual Fills':'Trades')}</th>}
                {!cashOverview && !nativeOverview && <th>{metricLabel(language,'Exposure')}</th>}
                {!cashOverview && !nativeOverview && <th>{metricLabel(language,'Profit Factor')}</th>}
                {!cashOverview && <th>{nativeOverview ? metricLabel(language, 'Observation End') : t('metricsTable.lastTrade')}</th>}
                <th className="action-column-header" style={{position:'sticky',right:0,zIndex:2,background:'var(--bg-night)'}}>{t('common.actions')}</th>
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
                  <td><OverviewTableName mosaic={mosaic} label={overviewCandidateLabel(row, overviewQuery.data.strategy_summary, rows)} /></td>
                  {['sharpe','sortino','max_drawdown'].map(key=><td key={key} className={key === 'sortino' ? undefined : `craft-key ${metricTone(key,row[key])}`}>{nativeOverview && row.fill_count===0 && key!=='max_drawdown' && row[key]==null ? language==='zh-Hant'?'無定義':'Undefined' : formatMetricValue(key,row[key])}</td>)}
                  {!['sharpe','sortino','max_drawdown'].includes(objective.key) && <td className={`craft-key ${metricTone(objective.key,row[objective.key])}`}>{formatMetricValue(objective.key,row[objective.key])}</td>}
                  {!cashOverview && <td>{formatCountCell(nativeOverview?row.fill_count:row.trade_count)}</td>}
                  {!cashOverview && !nativeOverview && <td className="craft-dim">{formatMetricValue('exposure_time',row.exposure_time)}</td>}
                  {!cashOverview && !nativeOverview && <td>{formatCell(row.profit_factor)}</td>}
                  {!cashOverview && <td>{nativeOverview ? <time className="overview-utc-date" title={typeof row.date_range_end === 'string' ? row.date_range_end : undefined}>{formatOverviewUtc(row.date_range_end, language)}</time> : row.last_trade_time ? String(row.last_trade_time) : '-'}</td>}
                  <td className="action-column-cell" style={{position:'sticky',right:0,zIndex:1,background:'var(--bg-night)'}} onClick={(event) => event.stopPropagation()}>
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
        {multipleCandidates && <div className="pagination-row">
          <button className="ghost-button" disabled={page <= 1} onClick={() => setPage((current) => Math.max(1, current - 1))}>{t('common.previous')}</button>
          <span className="muted">{pageText(language, page, totalPages)}</span>
          <button className="ghost-button" disabled={page >= totalPages} onClick={() => setPage((current) => Math.min(totalPages, current + 1))}>{t('common.next')}</button>
        </div>}
      </SectionCard>

    </>
  )

  return (
    <div className="page-stack metrics-overview-page" style={{ gap: 12 }}>
      {selectedRow ? (() => {
        const strategySummary = overviewQuery.data?.strategy_summary || {}
        const summaryPrimary = [
          ['Total Return', 'total_return'],
          ['CAGR', 'cagr'],
          ['Max Drawdown', 'max_drawdown'],
          ['Sharpe', 'sharpe'],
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
        const remainingRisk = riskAndStability.filter(([,key])=>(!nativeOverview && !cashOverview) || !['sortino','calmar','annualized_std','std','average_drawdown'].includes(key) && hasValue(selectedRow[key]))
        const availableBenchmark = benchmarkContext.filter(([,key]) => hasValue(selectedRow[key]))
        const displayedOverviewKeys = new Set<string>([
          ...remainingRisk.map(([,key])=>key),
          ...(!nativeOverview && !cashOverview ? tradeQuality.filter(([,key])=>!nativeSelected || !['profit_factor','recovery_factor'].includes(key)).map(([,key])=>key) : []),
          ...(!nativeOverview ? availableBenchmark.map(([,key])=>key) : []),
        ])
        const benchmarkStatus = (overviewQuery.data as typeof overviewQuery.data & {benchmark_status?: {reason_code?: string;label?:string;symbol?:string}})?.benchmark_status
        const benchmarkDifference = {...benchmarkDifferencePresentation(selectedRow.excess_return,language), ...(cashPriceReference ? {label: language === 'zh-Hant' ? '與市場價格的報酬差' : 'Return difference vs market price'} : {})}
        const benchmarkDifferenceHelp = (cashPriceReference ? priceReferenceHelp+' ' : '') + (language==='zh-Hant'
          ? '策略總報酬減比較來源報酬，以百分點表示。'
          : 'Strategy minus reference return, in percentage points.')
        const benchmarkMessage = language==='zh-Hant' ? '未保存此比較來源的指標。' : 'No saved metrics for this reference.'


        return (
          <>
          {overviewChartAndTable}
          <SectionCard
            title={language==='zh-Hant'?'策略績效':'Strategy performance'}
          >
            <div className="snapshot-hero-shell" style={{ gap: 10 }}>
              <div className="snapshot-identity-card" style={{ paddingBottom: 8 }}>
                <div className="snapshot-eyebrow" style={{ marginBottom: 5 }}>{labelText(language, 'Current Selection')}</div>
                <div className="snapshot-strategy-title" data-private-strategy style={{ fontSize: 20, marginBottom: 6 }}>{overviewCandidateLabel(selectedRow, strategySummary, rows)}</div>
                {memberEmbed ? <div className="snapshot-meta-grid member-snapshot-metadata">
                  {nativeOverview && (formatCountCell(selectedRow.closed_cycle_count, '') || formatPercentCell(selectedRow.closed_cycle_win_rate, '')) &&
                    <span className="snapshot-meta-pill">{[
                      formatPercentCell(selectedRow.closed_cycle_win_rate, '') && `${language==='zh-Hant'?'勝率':'Win rate'} ${formatPercentCell(selectedRow.closed_cycle_win_rate, '')}`,
                      formatCountCell(selectedRow.closed_cycle_count, '') && `${language==='zh-Hant'?'已平倉':'Closed trades'} ${formatCountCell(selectedRow.closed_cycle_count, '')}`,
                    ].filter(Boolean).join(' · ')}</span>}
                  {overviewUtc(selectedRow.date_range_start) && overviewUtc(selectedRow.date_range_end) &&
                    <span className="snapshot-meta-pill">{labelText(language,'Backtest Window')} {overviewUtc(selectedRow.date_range_start)} → {overviewUtc(selectedRow.date_range_end)}</span>}
                  {!cashOverview && formatCountCell(nativeOverview ? selectedRow.fill_count : selectedRow.trade_count, '') &&
                    <span className="snapshot-meta-pill">{nativeOverview ? metricLabel(language,'Actual Fills') : labelText(language,'Trades / Win Rate')} {formatCountCell(nativeOverview ? selectedRow.fill_count : selectedRow.trade_count)}</span>}
                  {nativeOverview && overviewUtc(selectedRow.date_range_end) && !overviewUtc(selectedRow.date_range_start) &&
                    <span className="snapshot-meta-pill">{metricLabel(language,'Observation End')} {overviewUtc(selectedRow.date_range_end)}</span>}
                  {!nativeOverview && !cashOverview && formatFixedCell(selectedRow.excess_return, '') &&
                    <span className="snapshot-meta-pill">{benchmarkDifference.label} {benchmarkDifference.value}</span>}
                </div> : <div className="snapshot-meta-grid" style={{ marginTop: 6, gap: "6px 18px" }}>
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
                  {!cashOverview && <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{nativeOverview ? metricLabel(language, 'Actual Fills') : labelText(language, 'Trades / Win Rate')}</span>
                    <span className="snapshot-meta-value">{nativeOverview ? formatCountCell(selectedRow.fill_count) : `${formatMetricValue('trade_count', selectedRow.trade_count)} / ${formatMetricValue('win_rate', selectedRow.win_rate)}`}</span>
                  </div>}
                  {!cashOverview && <div className="snapshot-meta-pill">
                    <span className="snapshot-meta-label">{nativeOverview ? metricLabel(language, 'Observation End') : benchmarkDifference.label}{!nativeOverview && <InfoHint label={benchmarkDifference.label} body={benchmarkDifferenceHelp} />}</span>
                    <span className="snapshot-meta-value">{nativeOverview ? <time className="overview-utc-date" title={typeof selectedRow.date_range_end === 'string' ? selectedRow.date_range_end : undefined}>{formatOverviewUtc(selectedRow.date_range_end, language)}</time> : benchmarkDifference.value}</span>
                  </div>}
                </div>}
              </div>

              {nativeOverview || cashOverview ? <StrategyPerformanceMetrics metrics={[
                ...STRATEGY_PERFORMANCE_METRICS.map(({key,zh,en,overviewLabel})=>({
                  key,label:<>{language==='zh-Hant'?(memberEmbed && key==='sortino'?'索提諾比率':zh):en} <InfoHint label={language==='zh-Hant'?zh:en} body={metricHelp[overviewLabel]?.[language]||''} /></>,
                  available:key==='average_drawdown' && nativeSelected ? Boolean(formatMetricValue(key,selectedRow[key],'')) : undefined,
                  value:key==='average_drawdown' && nativeSelected?<SelectedNativeAnalysis valueOnly detail={selectedDetail.data} runId={runId} candidateId={selectedRow.backtest_id} language={language} />:formatMetricValue(key,selectedRow[key]),title:String(selectedRow[key]),testId:'overview-strategy-'+key,tone:metricTone(key,selectedRow[key]),
                })),
                ...(selectedRow.intraday_max_drawdown!=null?[{key:'intraday_max_drawdown',label:metricLabel(language,'Intraday Max Drawdown'),value:formatMetricValue('intraday_max_drawdown',selectedRow.intraday_max_drawdown),title:String(selectedRow.intraday_max_drawdown),tone:metricTone('intraday_max_drawdown',selectedRow.intraday_max_drawdown)}]:[]),
              ]} /> : <>
              <div className="snapshot-primary-grid">
                {summaryPrimary.map(([label, key]) => (
                  <div key={label} className={`snapshot-primary-card${key==='intraday_max_drawdown'?' snapshot-primary-secondary':''}`}>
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
              </div></>}

            </div>

          </SectionCard>
          <SectionCard>
            {selectedDetail.data && <AccountBenchmarkSummary detail={selectedDetail.data} strategy={selectedRow} runId={runId} candidateId={selectedRow.backtest_id} language={language} />}
            <div className="snapshot-context-grid">
              {cashOverview && <SelectedCashCycles key={`${runId}:${selectedRow.backtest_id}`} detailQuery={selectedDetail} overview={overviewQuery.data} runId={runId} candidateId={selectedRow.backtest_id} language={language} />}
              {nativeSelected ? <SelectedNativeAnalysis key={`${runId}:${selectedRow.backtest_id}`} detail={selectedDetail.data} runId={runId} candidateId={selectedRow.backtest_id} language={language} /> : null}

              {!nativeOverview && !cashOverview && (
              <div className="kpi-panel">
                <div className="kpi-panel-title">{labelText(language, 'Trade Quality')}</div>
                <div className="kpi-compact-list">
                  {tradeQuality.filter(([,key])=>!nativeSelected || !['profit_factor','recovery_factor'].includes(key)).map(([label, key]) => (
                    <div key={label} className="kpi-compact-row">
                      <span className="kpi-compact-label">{metricLabel(language, label)}</span>
                      <span className={`kpi-compact-value ${metricTone(key,selectedRow[key])}`}>{formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
              </div>
              )}



              {!nativeOverview && (
              <div className="kpi-panel">
                <div className="kpi-panel-title">{cashPriceReference ? (language === 'zh-Hant' ? '市場價格比較' : 'Market price comparison') : labelText(language, 'Benchmark Context')}</div>
                <div className="kpi-compact-list">
                  {availableBenchmark.map(([label, key]) => (
                    <div key={label} className="kpi-compact-row">
                      <span className="kpi-compact-label">{key==='excess_return'?<>{benchmarkDifference.label} <InfoHint label={benchmarkDifference.label} body={benchmarkDifferenceHelp} /></>:<>{referenceMetricLabel(label)} <InfoHint label={referenceMetricLabel(label)} body={cashPriceReference ? priceReferenceHelp : `${language==='zh-Hant'?'保存基準':'Saved benchmark'}: ${benchmarkStatus?.symbol || benchmarkStatus?.label || (language==='zh-Hant'?'來源未標示':'not identified in source')}。 ${metricHelp[label]?.[language] || ''}`} /></>}</span>
                      <span className={`kpi-compact-value ${metricTone(key,selectedRow[key])}`}>{key==='excess_return'?benchmarkDifference.value:formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
                {availableBenchmark.length < benchmarkContext.length && <p className="muted" data-testid="overview-benchmark-status">{availableBenchmark.length
                  ? cashPriceReference ? (language === 'zh-Hant' ? '部分市場價格指標未提供；已顯示保存的可用值。' : 'Some market-price metrics are unavailable; saved values are shown.') : language === 'zh-Hant' ? '部分基準指標未提供；已顯示保存的可用值。' : 'Some benchmark metrics are unavailable; saved values are shown.'
                  : benchmarkMessage}{!availableBenchmark.length && benchmarkStatus?.reason_code === 'benchmark_series_not_materialized' && <> <InfoHint label={language === 'zh-Hant' ? '基準績效' : 'Benchmark performance'} body={language === 'zh-Hant' ? '價格參考不是可交易帳戶報酬。' : 'Market prices are not account returns.'} /></>}</p>}
              </div>
              )}
            </div>

              {remainingRisk.length>0 && <div className="supplemental-metrics">
                <div className="kpi-panel-title">{language==='zh-Hant'?'補充績效指標':'Additional performance metrics'}</div>
                <div className="kpi-compact-list">
                  {remainingRisk.map(([label, key]) => (
                    <div key={label} className="kpi-compact-row">
                      <span className="kpi-compact-label">{metricLabel(language, label)}</span>
                      <span className={`kpi-compact-value ${metricTone(key,selectedRow[key])}`}>{formatMetricValue(key, selectedRow[key])}</span>
                    </div>
                  ))}
                </div>
              </div>}

            <div className="advanced-metrics snapshot-context-grid" data-testid="overview-advanced-kpis">
              {(() => {
                const items=availableAdvancedKpis.filter(([,key])=>!displayedOverviewKeys.has(key) && (!cashOverview && !nativeOverview || !STRATEGY_PERFORMANCE_METRICS.some(metric=>metric.key===key)) && (!nativeOverview || !['average_drawdown','recovery_factor'].includes(key)))
                return items.length ? <div className="kpi-panel"><div className="kpi-panel-title">{language==='zh-Hant'?'其他績效指標':'Other performance metrics'}</div><div className="kpi-compact-list">{items.map(([label,key])=><div key={key} className="kpi-compact-row"><span className="kpi-compact-label">{cashPriceReference && key.startsWith('bah_') ? referenceMetricLabel(label) : metricLabel(language,label)}</span><span className={`kpi-compact-value ${metricTone(key,selectedRow[key])}`}>{formatMetricValue(key,selectedRow[key])}</span></div>)}</div></div> : null
              })()}
            </div>

          </SectionCard>
          </>
        )
      })() : overviewChartAndTable}
      {!memberEmbed && curveConfirmation}
    </div>
  )
}

const EMPTY_PORTFOLIO_SERIES = [{ x: [], y: [], label: 'Portfolio' }]

function PortfolioMetricsOverview({
  payload,
  formatCell,
  formatMetricValue,
  mosaic,
}: {
  payload: any
  mosaic: boolean
  formatCell: (value: any, fallback?: string) => string
  formatMetricValue: (key: string, value: any, fallback?: string) => string
}) {
  const navigate = useNavigate()
  const benchmarkVisible = useAppStore((state) => state.benchmarkVisible)
  const setBenchmarkVisible = useAppStore((state) => state.setBenchmarkVisible)
  const setSelectedBacktestId = useAppStore((state) => state.setSelectedBacktestId)
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const rows = payload?.rows || []
  const runId = payload?.run_id || ''
  const initialRanking = useMemo(() => sortPortfolioRows(rows, 'sharpe', 'desc'), [rows])
  const [initialCandidateId] = useState(() => String(initialRanking[0]?.backtest_id || ''))
  const [selectedPortfolioId, setSelectedPortfolioId] = useState(initialCandidateId)
  useEffect(() => {
    if (selectedPortfolioId) setSelectedBacktestId(selectedPortfolioId)
  }, [selectedPortfolioId, setSelectedBacktestId])
  const [shownPortfolioIds, setShownPortfolioIds] = useState<string[]>(initialCandidateId ? [initialCandidateId] : [])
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
  const [markerMosaic, setMarkerMosaic] = useState(mosaic)
  const [pendingSelectAllIds, setPendingSelectAllIds] = useState<string[] | null>(null)
  const shownSeriesQuery = useQuery({
    queryKey: ['portfolio-metrics-series', runId, shownPortfolioIds.join('|')],
    queryFn: ({ signal }) => api.metricsSeries(runId, shownPortfolioIds, signal),
    enabled: Boolean(runId && shownPortfolioIds.length),
    ...SERIES_QUERY,
  })
  const [paintedSeries, setPaintedSeries] = useState<unknown>(null)
  const canReadDetails = !shownPortfolioIds.length || shownSeriesQuery.isError || paintedSeries === shownSeriesQuery.data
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
      enabled: Boolean(runId && candidateId && canReadDetails),
      ...SERIES_QUERY,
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
  const shownSeries = shownSeriesQuery.data?.series
  const plotSeries = shownSeries?.length ? shownSeries : EMPTY_PORTFOLIO_SERIES
  const benchmarkContract = shownSeriesQuery.data?.benchmark_series
  const benchmarkStatus = payload?.benchmark_status || {}
  const benchmarkLabel = benchmarkDisplayLabel(selectedRun?.benchmark_label || summary.benchmark_label || strategySummary.benchmark_label)
  const dataQuality = selectedRun?.data_quality || payload?.portfolio?.data_quality || {}
  const dataHealthStatus = dataQuality.status || (dataQuality.legacy_missing_validation ? 'legacy_missing_validation' : '-')
  const dataHealthStatusText = dataHealthLabel(dataHealthStatus, language)
  const hasLegacyValidationWarning = Boolean(dataQuality.legacy_missing_validation || dataQuality.validation_available === false)
  const turnoverSummary = selectedRun?.turnover_summary || {}
  const portfolioExposure = (row: any) => {
    const explicit = toFiniteNumber(row?.avg_gross_exposure)
    if (explicit !== null) return explicit
    const cash = toFiniteNumber(row?.avg_cash_weight)
    return cash !== null ? 1 - cash : null
  }
  const formatPortfolioPercent = (value: any, fallback = '-') => {
    const numeric = toFiniteNumber(value)
    return numeric !== null ? `${(numeric * 100).toFixed(2)}%` : fallback
  }
  const portfolioMetricDisplay = (row: any, key: string) => {
    if (key === 'avg_gross_exposure') return formatPortfolioPercent(portfolioExposure(row))
    if (key === 'avg_turnover') return formatPortfolioPercent(row.avg_turnover)
    return formatMetricValue(key, row[key])
  }
  const multipleCandidates = rows.length > 1
  const [filtersOpen, setFiltersOpen] = useState(false)
  const activeFilters = [
    minPortfolioSharpe, minPortfolioReturn, minPortfolioCagr, minPortfolioMdd,
    minPortfolioRebalances, minPortfolioHoldings,
  ].filter((value) => parseNumericFilterInput(value) !== null).length
  const clearFilters = () => {
    setMinPortfolioSharpe('')
    setMinPortfolioReturn('')
    setMinPortfolioCagr('')
    setMinPortfolioMdd('')
    setMinPortfolioRebalances('')
    setMinPortfolioHoldings('')
    setPortfolioPage(1)
  }
  const filteredPortfolioRows = useMemo(() => rows.length <= 1 ? rows : rows.filter((row: any) =>
    passesNumericMinFilter(row.sharpe, minPortfolioSharpe) &&
    passesNumericMinFilter(row.total_return, minPortfolioReturn) &&
    passesNumericMinFilter(row.cagr, minPortfolioCagr) &&
    passesNumericMinFilter(row.max_drawdown, minPortfolioMdd) &&
    passesNumericMinFilter(row.rebalance_count, minPortfolioRebalances) &&
    passesNumericMinFilter(row.avg_holdings, minPortfolioHoldings),
  ), [rows, minPortfolioSharpe, minPortfolioReturn, minPortfolioCagr, minPortfolioMdd, minPortfolioRebalances, minPortfolioHoldings])
  const sortedPortfolioRows = useMemo(
    () => activeFilters === 0 && portfolioSortKey === 'sharpe' && portfolioSortDirection === 'desc'
      ? initialRanking : sortPortfolioRows(filteredPortfolioRows, portfolioSortKey, portfolioSortDirection),
    [activeFilters, initialRanking, filteredPortfolioRows, portfolioSortKey, portfolioSortDirection],
  )
  const visiblePortfolioRows = portfolioLoadAll ? sortedPortfolioRows : sortedPortfolioRows.slice(0, 10)
  const portfolioTotalPages = Math.max(1, Math.ceil(visiblePortfolioRows.length / portfolioPageSize))
  const portfolioPageRows = visiblePortfolioRows.slice((portfolioPage - 1) * portfolioPageSize, portfolioPage * portfolioPageSize)
  const tradeMarkerUnavailable = !shownPortfolioIds.length
    ? (language === 'zh-Hant' ? '請先勾選要顯示的策略曲線。' : 'Select a strategy curve first.')
    : shownPortfolioIds.every((id) => portfolioRunById.has(id)
      && !portfolioRunById.get(id)?.allocation_change_rows?.length)
      ? (language === 'zh-Hant' ? '所選策略沒有保存交易標記資料。' : 'No trade marker data was saved for the selected strategies.')
      : ''
  const tradeMarkerTraces = showTradeMarkers
    ? plotSeries.flatMap((seriesItem: any, seriesIndex: number) => {
      const run = portfolioRunById.get(String(seriesItem?.backtest_id || ''))
      const equitySeries = (seriesItem.x || []).map((time: unknown, index: number) => ({
        time,
        value: (seriesItem.y || [])[index],
      }))
      return buildTradeMarkerTraces({
        equitySeries,
        tradeRows: privateTradeRows(Array.isArray(run?.allocation_change_rows) ? run.allocation_change_rows : [], mosaic),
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
  const portfolioEquityTraces = useMemo(() => {
    const benchmarkTimes = benchmarkContract?.x
    const benchmarkValues = benchmarkContract?.y
    const hasBenchmark = Array.isArray(benchmarkTimes) && Array.isArray(benchmarkValues) && benchmarkTimes.length > 0
    return [
      ...plotSeries.map((item: any, index: number) => ({
        x: item.x || [],
        y: (item.y || []).map((value: unknown) => chartValue(value, equityScale)),
        type: 'scatter',
        mode: 'lines',
        name: mosaic ? `Strategy ${rows.findIndex((row: any) => row.backtest_id === item.backtest_id) + 1 || index + 1}` : overviewCandidateLabel(rows.find((row: any) => row.backtest_id === item.backtest_id) || item, strategySummary, rows),
        line: { color: seriesLineColor(index) },
        legendgroup: `portfolio-${String(item?.backtest_id || index)}`,
      })),
      ...(benchmarkVisible && hasBenchmark ? [{
        x: benchmarkTimes.slice(),
        y: benchmarkTimes.map((_, index) => chartValue(benchmarkValues[index], equityScale)),
        type: 'scatter',
        mode: 'lines',
        name: mosaic ? 'Benchmark' : benchmarkLabel,
        line: { color: '#dfe6f5', dash: 'dash' },
      }] : []),
    ]
  }, [benchmarkContract, benchmarkLabel, benchmarkVisible, equityScale, mosaic, plotSeries, rows, strategySummary])
  const portfolioPlotData = tradeMarkerTraces.length ? [...portfolioEquityTraces, ...tradeMarkerTraces] : portfolioEquityTraces
  const portfolioPlotLayout = useMemo(() => makeChartLayout({
    xTitle: language === 'zh-Hant' ? '日期' : 'Date',
    yTitle: equityScale === 'log'
      ? language === 'zh-Hant' ? '資金曲線（對數）' : 'Equity Curve (Log)'
      : language === 'zh-Hant' ? '資金曲線' : 'Equity Curve',
    legend: { orientation: 'h' },
    yaxis: { type: equityScale },
    uirevision: `portfolio-equity-${runId || 'default'}-${equityScale}-${benchmarkVisible ? 'benchmark' : 'no-benchmark'}-${showTradeMarkers ? 'markers' : 'no-markers'}`,
  }), [language, equityScale, runId, benchmarkVisible, showTradeMarkers])
  const headlineKpis = [
    ['Total Return', 'total_return'],
    ['CAGR', 'cagr'],
    ['Sharpe', 'sharpe'],
    ['Sortino', 'sortino'],
    ['Max Drawdown', 'max_drawdown'],
    ...(summary.intraday_max_drawdown !== null && summary.intraday_max_drawdown !== undefined
      ? [['Intraday Max Drawdown', 'intraday_max_drawdown'] as const]
      : []),
    ['Calmar', 'calmar'],
    ['Excess Return', 'excess_return'],
  ] as const
  const headlineToneClass = metricTone
  const benchmarkSensitivity = ([
    ['Alpha', 'alpha'], ['Beta', 'beta'],
  ] as const).filter(([, key]) => metricHasFiniteValue(rows.length ? rows : [summary], key))
  const diagnosticChips = [
    ['Benchmark', benchmarkLabel || '-'],
    ['Benchmark Return', portfolioMetricDisplay(summary, 'bah_total_return')],
    ...benchmarkSensitivity.map(([label, key]) => [label, portfolioMetricDisplay({...selectedRow, ...summary}, key)] as const),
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
    setShownPortfolioIds((current) => {
      if (firstId ? current.length === 1 && current[0] === firstId : current.length === 0) return current
      return firstId ? [firstId] : []
    })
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
      <SectionCard
        captureId="equity_curve"
        title={t('metricsOverview.portfolioEquity')}
        subtitle={t('metricsOverview.portfolioEquitySubtitle')}
        actions={
          <div className="inline-actions overview-chart-controls">
            <BenchmarkToggleButton
              visible={benchmarkVisible}
              language={language}
              onChange={setBenchmarkVisible}
            />
            {tradeMarkerUnavailable && !showTradeMarkers ? (
              <button type="button" className="text-input text-input-compact trade-markers-toggle-button"
                aria-disabled="true" aria-pressed={false} title={tradeMarkerUnavailable}>
                {language === 'zh-Hant' ? '交易標記：關' : 'Trade Markers: Off'}
              </button>
            ) : <TradeMarkersToggleButton
              visible={showTradeMarkers}
              language={language}
              onChange={setShowTradeMarkers}
            />}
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
        {shownPortfolioIds.length > 0 && shownSeriesQuery.isPending ? (
          <div className="plot-card" style={{ height: '420px' }} aria-busy="true">
            <p className="muted inline-loading" role="status">{language === 'zh-Hant' ? '正在載入曲線…' : 'Loading curves…'}</p>
          </div>
        ) : (
          <Plot
            data={portfolioPlotData}
            onInitialized={() => setPaintedSeries(shownSeriesQuery.data)}
            onUpdate={() => setPaintedSeries(shownSeriesQuery.data)}
            onError={() => setPaintedSeries(shownSeriesQuery.data)}
            onClick={(event: any) => {
              const marker = pinnedTradeMarkerFromPlotClick(event)
              if (marker) { setMarkerMosaic(mosaic); setPinnedTradeMarker(marker) }
            }}
            onHover={(event: any) => {
              const marker = pinnedTradeMarkerFromPlotClick(event)
              if (marker) { setMarkerMosaic(mosaic); setPinnedTradeMarker(marker) }
            }}
            layout={portfolioPlotLayout}
            config={plotConfig}
            className="plot-card"
            useResizeHandler
            style={{ width: '100%', height: '420px' }}
          />
        )}
        {benchmarkStatus.status === 'unavailable' ? (
          <div className="page-warning portfolio-warning" role="status">
            {language === 'zh-Hant'
              ? `已設定基準，但今次結果未提供獨立基準曲線（${String(benchmarkStatus.reason_code || '資料未產生')}）。`
              : `A benchmark is configured, but this result has no independent benchmark curve (${String(benchmarkStatus.reason_code || 'series unavailable')}).`}
          </div>
        ) : null}
        {showTradeMarkers ? <TradeMarkerInfoPanel marker={markerMosaic === mosaic ? pinnedTradeMarker : null} language={language} /> : null}
      </SectionCard>

      <SectionCard
        captureId="strategy_list"
        title={t('metricsOverview.strategyTable')}
        actions={
          <div className="inline-actions">
            {multipleCandidates && <>
              <MetricsFilterActions open={filtersOpen} count={activeFilters} language={language} onToggle={() => setFiltersOpen((open) => !open)} onClear={clearFilters} />
              <select className="text-input text-input-compact" value={String(portfolioPageSize)} onChange={(event) => { setPortfolioPageSize(Number(event.target.value)); setPortfolioPage(1) }}>
                {[10, 20, 50, 100].map((size) => <option key={size} value={size}>{pageSizeText(language, size)}</option>)}
              </select>
              <button className="ghost-button" onClick={selectAllPortfolioSeries}>{t('common.selectAll')}</button>
              <button className="ghost-button" onClick={() => setShownPortfolioIds([])}>{t('common.clearAll')}</button>
            </>}
            {rows.length > 10 && <button className="ghost-button backtest-load-all-button" onClick={() => { setPortfolioLoadAll((current) => !current); setPortfolioPage(1) }}>
              {loadAllBacktestButtonLabel(language, portfolioLoadAll)}
            </button>}
          </div>
        }
      >
        {multipleCandidates && <div id="metrics-thresholds" className="filter-grid metrics-thresholds" hidden={!filtersOpen} {...(!filtersOpen && { inert: '' })}>
          <input className="text-input" placeholder={thresholdText(language, 'Sharpe')} value={minPortfolioSharpe} onChange={(event) => { setMinPortfolioSharpe(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Return')} value={minPortfolioReturn} onChange={(event) => { setMinPortfolioReturn(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'CAGR')} value={minPortfolioCagr} onChange={(event) => { setMinPortfolioCagr(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'MDD')} value={minPortfolioMdd} onChange={(event) => { setMinPortfolioMdd(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Checkpoints')} value={minPortfolioRebalances} onChange={(event) => { setMinPortfolioRebalances(event.target.value); setPortfolioPage(1) }} />
          <input className="text-input" placeholder={thresholdText(language, 'Avg Holdings')} value={minPortfolioHoldings} onChange={(event) => { setMinPortfolioHoldings(event.target.value); setPortfolioPage(1) }} />
        </div>}
        <p className="mobile-table-hint">{t('common.scrollTable')}</p>
        <div className="data-table-wrap paged-table-wrap" role="region" aria-label={t('metricsOverview.strategyTable')} tabIndex={0}>
          <table className="data-table strategy-results portfolio-strategy-results">
            <thead>
              <tr>
                <th>{t('common.show')}</th>
                <th>{t('common.select')}</th>
                <th>{t('common.number')}</th>
                <th>{t('common.label')}</th>
                <PortfolioSortableHeader
                  language={language}
                  label={labelText(language, 'Sharpe')}
                  hint={metricHelp['Sharpe']?.[language] ? <InfoHint label={labelText(language, 'Sharpe')} body={metricHelp['Sharpe'][language]} /> : null}
                  sortKey="sharpe"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  language={language}
                  label={labelText(language, 'Checkpoints')}
                  hint={metricHelp['Checkpoints']?.[language] ? <InfoHint label={labelText(language, 'Checkpoints')} body={metricHelp['Checkpoints'][language]} /> : null}
                  sortKey="rebalance_count"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  language={language}
                  label={labelText(language, 'Exposure')}
                  hint={metricHelp['Exposure']?.[language] ? <InfoHint label={labelText(language, 'Exposure')} body={metricHelp['Exposure'][language]} /> : null}
                  sortKey="avg_gross_exposure"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <PortfolioSortableHeader
                  language={language}
                  label={labelText(language, 'Total Return')}
                  hint={metricHelp['Total Return']?.[language] ? <InfoHint label={labelText(language, 'Total Return')} body={metricHelp['Total Return'][language]} /> : null}
                  sortKey="total_return"
                  activeKey={portfolioSortKey}
                  direction={portfolioSortDirection}
                  onChange={handlePortfolioSort}
                />
                <th>{labelText(language, 'CAGR')} {metricHelp['CAGR']?.[language] && <InfoHint label={labelText(language,'CAGR')} body={metricHelp['CAGR'][language]} />}</th>
                <PortfolioSortableHeader
                  language={language}
                  label={labelText(language, 'Max Drawdown')}
                  hint={metricHelp['Max Drawdown']?.[language] ? <InfoHint label={labelText(language, 'Max Drawdown')} body={metricHelp['Max Drawdown'][language]} /> : null}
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
                  <td className="craft-dim">{(portfolioPage - 1) * portfolioPageSize + index + 1}</td>
                  <td><OverviewTableName mosaic={mosaic} label={overviewCandidateLabel(row, strategySummary, rows)} /></td>
                  <td className="craft-key">{formatCell(row.sharpe, '—')}</td>
                  <td className="craft-dim">{formatMetricValue('rebalance_count', row.rebalance_count)}</td>
                  <td className="craft-dim">{formatPortfolioPercent(portfolioExposure(row), '—')}</td>
                  <td className={`craft-key ${metricTone('total_return', row.total_return)}`}>{formatMetricValue('total_return', row.total_return)}</td>
                  <td className={`craft-key ${metricTone('cagr', row.cagr)}`} title={row.cagr == null ? undefined : String(row.cagr)}>{formatMetricValue('cagr', row.cagr)}</td>
                  <td className={`craft-key ${metricTone('max_drawdown', row.max_drawdown)}`}>{formatMetricValue('max_drawdown', row.max_drawdown)}</td>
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
        {multipleCandidates && <div className="pagination-row">
          <button className="ghost-button" disabled={portfolioPage <= 1} onClick={() => setPortfolioPage((current) => Math.max(1, current - 1))}>{t('common.previous')}</button>
          <span className="muted">{pageText(language, portfolioPage, portfolioTotalPages)}</span>
          <button className="ghost-button" disabled={portfolioPage >= portfolioTotalPages} onClick={() => setPortfolioPage((current) => Math.min(portfolioTotalPages, current + 1))}>{t('common.next')}</button>
        </div>}
      </SectionCard>

      <SectionCard
        title={language==='zh-Hant'?'策略績效':'Strategy performance'}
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
                <strong className={label === 'Loaded Assets' ? 'mosaic-private-text' : undefined} data-private-strategy={label === 'Loaded Assets' ? '' : undefined}>{value}</strong>
              </div>
            ))}
          </div>

          <div className="portfolio-chip-panel">
            {diagnosticChips.map(([label, value]) => (
              <div key={label} className="portfolio-diagnostic-chip">
                <span className="portfolio-chip-label">{metricLabel(language, label)}</span>
                <span className={`portfolio-chip-value ${label === 'Benchmark' ? 'mosaic-private-text' : ''}`} data-private-strategy={label === 'Benchmark' ? '' : undefined}>{value}</span>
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

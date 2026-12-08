import { AveragePnlChart } from '../components/AveragePnlChart'
import { DrawdownChart } from '../components/BacktestAnalysisVisuals'
import { BacktestPerformance, BacktestReportLayout } from '../components/BacktestReportLayout'
import { InfoHint } from '../components/InfoHint'
import { SharedReturnHistogram } from '../components/PerpetualPercentageAnalysis'
import { SharedProfitCurve } from '../components/PerpetualTradeAnalysisCharts'
import { SharedTradeOutcome } from '../components/SharedTradeOutcome'
import { useAppStore } from '../store'
import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import type { CompositionSavedProjection } from '../api'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Plot } from '../components/LazyPlot'
import { SectionCard } from '../components/SectionCard'
import { StrategyPerformanceMetrics } from '../components/StrategyPerformanceMetrics'
import { CompositionSummaryCharts, CompositionContributionChart } from './CompositionSummaryCharts'
import { Link } from '../routing'
import { CompositionPagination, useCompositionCopy } from './CompositionControls'
import { CompositionMetricExportControls } from './CompositionMetricExportControls'
import { groupCompositionMetrics, metricText, sourceSearch } from './compositionModel'
import type { Metric, Cell, CompositionBenchmarkSummary, CompositionCharts, CompositionResult, CompositionAnalysisResult, CompositionPublicResult, MetricDefinition, CompositionWindow } from './compositionModel'
import { safeIsoString, safeUtcString } from '../frontendTruth.js'

const errorText = (error: unknown) => error instanceof AppApiError ? error.detail : String(error)
const utc = (time: unknown) => safeUtcString(time)
const shortUtc = (time: unknown) => {
  const iso = safeIsoString(time)
  if (!iso || typeof time !== 'number') return utc(time)
  return iso.endsWith('T00:00:00.000Z') ? iso.slice(0, 10) : iso.slice(0, -8).replace('T', ' ')
}
const rowIso = (row: { time_ms?: unknown }) => safeIsoString(row.time_ms)
const metricLabels: Record<string, [string, string]> = {
  downside_risk_mar_configured: ['下行風險（設定 MAR）', 'Downside risk (configured MAR)'],
  annualized_downside_risk_mar_configured: ['年化下行風險（設定 MAR）', 'Annualized downside (configured MAR)'],
  sortino_mar_configured: ['Sortino（設定 MAR）', 'Sortino (configured MAR)'],
  sharpe_effective_rf: ['夏普比率', 'Sharpe ratio'],
  sortino_mar_zero: ['Sortino 比率', 'Sortino ratio'],
  downside_risk_mar_zero: ['每期下行風險（全部樣本）', 'Period downside (full sample)'],
  annualized_downside_risk_mar_zero: ['年化下行風險（全部樣本）', 'Annualized downside (full sample)'],
  average_underwater_drawdown: ['下跌期間平均回撤', 'Mean underwater drawdown'],
  average_episode_drawdown: ['每次回撤谷底平均', 'Mean drawdown episode trough'],
  return_sample_count: ['有效報酬樣本數', 'Return sample count'],
  profitable_period_ratio: ['盈利期間比例', 'Profitable period ratio'],
  scheduled_rebalances: ['再平衡檢查點數', 'Scheduled rebalance checkpoints'],
  total_turnover: ['累計雙邊換手率', 'Total two-sided turnover'],
  avg_scheduled_turnover: ['全部檢查點平均雙邊換手率', 'Mean scheduled two-sided turnover'],
  source_funding_pnl_total: ['資金費損益', 'Funding P&L'],
  time_weighted_long_exposure: ['觀測點加權多頭曝險', 'Time-weighted long exposure'],
  time_weighted_short_exposure: ['觀測點加權空頭曝險', 'Time-weighted short exposure'],
  time_weighted_cash_weight: ['觀測點加權現金權重', 'Time-weighted cash weight'],
  time_weighted_gross_exposure: ['觀測點加權總曝險', 'Time-weighted gross exposure'],
  time_weighted_net_exposure: ['觀測點加權淨曝險', 'Time-weighted net exposure'],
  time_weighted_gross_holdings: ['觀測點加權持倉資產數', 'Time-weighted gross-held asset count'],
  winning_closed_count: ['配置後盈利交易數', 'Funded winning cycles'],
  losing_closed_count: ['配置後虧損交易數', 'Funded losing cycles'],
  flat_closed_count: ['配置後平手交易數', 'Funded flat cycles'],
  average_net_pnl: ['配置後每筆平均淨盈虧', 'Mean funded net P&L per cycle'],
  payoff_ratio: ['平均獲利／平均虧損比', 'Payoff ratio'],
  source_trade_cost_total: ['已歸屬來源交易費', 'Attributed source trade costs'],
  source_borrow_cost_total: ['已歸屬來源借貸費', 'Attributed source borrow costs'],
  account_dividend_net_income_total: ['帳戶股息收入淨額', 'Net account dividend income'],
  total_return: ['總報酬', 'Total return'], cagr: ['年化報酬', 'CAGR'], sharpe: ['夏普（線性無風險利率）', 'Sharpe (linear risk-free rate)'],
  sortino: ['Sortino（舊版下行計算方式）', 'Sortino (legacy downside basis)'], calmar: ['卡瑪比率', 'Calmar'], max_drawdown: ['最大回撤', 'Maximum drawdown'],
  average_drawdown: ['每次回撤谷底平均（舊欄位）', 'Mean episode trough (legacy field)'], annualized_std: ['年化波動率', 'Annualized volatility'],
  annualized_downside_risk: ['年化下行風險（僅負收益樣本）', 'Annualized downside (negative-only sample)'], recovery_factor: ['恢復因子', 'Recovery factor'],
  periods_per_year: ['年化期數', 'Periods per year'], elapsed_years: ['經過年數', 'Elapsed years'],
  var_95: ['5% 回報分位', '5% return quantile'], var_99: ['1% 回報分位', '1% return quantile'], cvar_95: ['最差 5% 平均回報', 'Worst 5% mean return'], cvar_99: ['最差 1% 平均回報', 'Worst 1% mean return'],
  skewness: ['偏度', 'Skewness'], kurtosis: ['超額峰度', 'Excess kurtosis'],
  max_drawdown_duration_days: ['最大回撤日數', 'Drawdown days'], max_drawdown_duration_periods: ['最大回撤期數', 'Drawdown periods'],
  best_month: ['最佳月份', 'Best month'], worst_month: ['最差月份', 'Worst month'], positive_month_ratio: ['正報酬月份比例', 'Positive months'],
  average_long_exposure: ['平均多頭曝險', 'Average long exposure'], average_short_exposure: ['平均空頭曝險', 'Average short exposure'],
  average_cash_weight: ['平均現金權重', 'Average cash weight'], avg_holdings: ['平均淨曝險資產數', 'Mean net-exposed asset count'],
  bah_total_return: ['基準總回報', 'Benchmark return'], bah_cagr: ['基準年化回報', 'Benchmark CAGR'], bah_sharpe: ['基準夏普比率', 'Benchmark Sharpe'],
  benchmark_correlation: ['與基準相關性', 'Benchmark correlation'], excess_return: ['超額回報', 'Excess return'], alpha: ['Alpha', 'Alpha'], beta: ['Beta', 'Beta'],
  avg_turnover: ['有調倉事件平均雙邊換手率', 'Mean active two-sided turnover'], rebalance_count: ['實際調倉事件數', 'Active rebalance events'],
  win_rate: ['勝率', 'Win rate'], average_trade_return: ['平均原交易回報', 'Mean source trade return'],
  average_winning_trade_return: ['原交易平均獲利', 'Mean winning source return'], average_losing_trade_return: ['原交易平均虧損', 'Mean losing source return'],
  capital_weighted_profit_factor: ['資金加權獲利因子', 'Capital-weighted profit factor'],
  closed_net_pnl: ['已平倉淨盈虧', 'Closed net P&L'], boundary_closed_net_pnl: ['跨起點平倉盈虧', 'Boundary-closed P&L'],
  open_cycle_net_pnl: ['終點未平倉盈虧', 'Open-cycle P&L'], gross_profit: ['獲利交易合計', 'Winning trade P&L'],
  gross_loss: ['虧損交易合計', 'Losing trade P&L'], average_profit: ['平均獲利金額', 'Mean cash profit'],
  average_loss: ['平均虧損金額', 'Mean cash loss'], profit_factor: ['獲利因子', 'Profit factor'], reconciled_net_pnl: ['核對後淨盈虧', 'Reconciled net P&L'],
}
const percentages = new Set(['downside_risk_mar_zero', 'annualized_downside_risk_mar_zero', 'average_underwater_drawdown', 'average_episode_drawdown', 'profitable_period_ratio', 'total_turnover', 'avg_scheduled_turnover', 'time_weighted_long_exposure', 'time_weighted_short_exposure', 'time_weighted_cash_weight', 'time_weighted_gross_exposure', 'time_weighted_net_exposure', 'total_return', 'cagr', 'max_drawdown', 'average_drawdown', 'annualized_std', 'annualized_downside_risk', 'var_95', 'var_99', 'cvar_95', 'cvar_99', 'best_month', 'worst_month', 'positive_month_ratio', 'average_long_exposure', 'average_short_exposure', 'average_cash_weight', 'bah_total_return', 'bah_cagr', 'excess_return', 'alpha', 'avg_turnover', 'win_rate', 'average_trade_return', 'average_winning_trade_return', 'average_losing_trade_return'])
const reasons: Record<string, [string, string]> = {
  no_active_rebalances: ['沒有實際調倉事件，平均值無定義', 'No active rebalance events'],
  no_scheduled_rebalances: ['期間內沒有再平衡檢查點', 'No scheduled checkpoints'],
  no_underwater_observations: ['沒有下跌期間觀測，平均值無定義', 'No underwater observations'],
  zero_variance_or_nonfinite_excess_returns: ['超額報酬零變異、非有限值或樣本不足', 'Zero variance, nonfinite excess returns or insufficient samples'],
  no_winning_or_losing_trades: ['須同時有盈利與虧損完整交易', 'Both winning and losing closed cycles are required'],
  source_valuation_pnl_ledger_missing: ['缺少來源逐期盈虧帳本，不能視為零交易', 'Missing source valuation P&L ledger; not zero trades'],
  source_actual_holdings_or_exposure_missing: ['缺少實際持倉或曝險證據', 'Actual holdings or exposure evidence is missing'],
  benchmark_not_selected: ['尚未指定組合基準；不假設任何來源是基準', 'No composition benchmark selected; no source is assumed to be the benchmark'],
  no_drawdown: ['沒有回撤，分母為零', 'No drawdown; zero denominator'],
  no_losing_trades: ['沒有虧損交易', 'No losing trades'], no_winning_trades: ['沒有獲利交易', 'No winning trades'],
  no_closed_asset_trades: ['共同期間內沒有完整已平倉交易', 'No complete closed trades in the common period'],
  no_closed_trades: ['共同期間內沒有完整已平倉交易', 'No complete closed trades in the common period'],
  zero_variance: ['報酬沒有變異', 'Returns have zero variance'],
  zero_variance_or_insufficient_observations: ['報酬沒有變異或樣本不足', 'Zero variance or insufficient observations'],
  no_downside_or_insufficient_observations: ['沒有下行波動或樣本不足', 'No downside or insufficient observations'],
  insufficient_observations: ['有效觀測不足', 'Insufficient observations'],
  valuation_grid_cannot_resolve_calendar_months: ['來源週期無法拆分成月份', 'The source grid cannot resolve calendar months'],
  source_look_through_evidence_missing: ['缺少來源穿透曝險證據', 'Source exposure evidence is missing'],
  source_actual_holdings_evidence_missing: ['缺少來源實際持倉證據', 'Actual source holdings evidence is missing'],
}
const unitLabels: Record<string, [string, string]> = {
  ratio: ['比值', 'ratio'], count: ['數量', 'count'], index_units: ['研究指數單位', 'research-index units'],
  days: ['日', 'days'], years: ['年', 'years'], count_per_year: ['每年期數', 'periods / year'],
}
const tableLabels: Record<string, [string, string]> = {
  composition_equity: ['組合資金及曝險', 'Equity and exposure'], composition_sleeves: ['各策略資金及權重', 'Strategy sleeves'],
  composition_assets: ['底層資產權重', 'Underlying asset weights'], composition_transfers: ['策略間再平衡', 'Sleeve transfers'],
  composition_calendar: ['月度及年度回報', 'Monthly and annual returns'], composition_correlations: ['全期策略相關性', 'Full-period correlations'],
  composition_rolling: ['滾動相關性', 'Rolling correlations'], composition_trades: ['來源已平倉交易', 'Source closed trades'],
  composition_trade_attribution: ['逐筆資金盈虧歸屬', 'Trade cash attribution'], composition_benchmark_alignment: ['基準對齊', 'Benchmark alignment'],
}
const columns: Record<string, [string, string]> = {
  rebalance_scheduled: ['排程檢查點', 'Scheduled checkpoint'], gross_weight: ['總曝險權重', 'Gross exposure weight'],
  time_ms: ['時間', 'Time'], equity: ['資金指數', 'Equity index'], period_return: ['期間報酬', 'Period return'], rebalance_fee: ['再平衡成本', 'Rebalance cost'],
  gross_transfer_notional: ['轉移總額', 'Gross transfer'], long_exposure: ['多頭曝險', 'Long exposure'], short_exposure: ['空頭曝險', 'Short exposure'], cash_weight: ['現金權重', 'Cash weight'], receivable_weight: ['股息應收／應付權重','Dividend receivable / payable weight'],
  source_index: ['來源策略', 'Source'], sleeve_value: ['策略資金', 'Sleeve value'], weight: ['權重', 'Weight'], normalized_source_nav: ['來源資金指數', 'Source NAV index'], sleeve_pnl: ['策略盈虧', 'Sleeve P&L'],
  asset: ['資產', 'Asset'], before_value: ['調整前資金', 'Before'], after_value: ['調整後資金', 'After'], cash_transfer: ['資金轉移', 'Transfer'],
  kind: ['週期', 'Period type'], period: ['期間', 'Period'], net_return: ['淨回報', 'Net return'], interval_count: ['區間數', 'Intervals'],
  left: ['策略 A', 'Strategy A'], right: ['策略 B', 'Strategy B'], sample_count: ['樣本數', 'Samples'], pearson: ['Pearson 相關', 'Pearson'], spearman: ['Spearman 相關', 'Spearman'],
  joint_loss_frequency: ['同時虧損比例', 'Joint loss frequency'], joint_drawdown_frequency: ['同時回撤比例', 'Joint drawdown frequency'],
  portfolio_nav: ['組合 NAV', 'Portfolio NAV'], benchmark_value: ['基準值', 'Benchmark value'], benchmark_normalized_nav: ['基準 NAV 指數', 'Benchmark NAV index'], benchmark_available_time_ms: ['基準可用時間', 'Benchmark available time'], benchmark_valid_until_ms: ['基準有效至', 'Benchmark valid until'], paired_interval: ['已配對區間', 'Paired interval'], unavailable_reason: ['未可用原因', 'Unavailable reason'],
  pearson_reason: ['Pearson 缺值原因', 'Pearson availability'], spearman_reason: ['Spearman 缺值原因', 'Spearman availability'], joint_loss_reason: ['同虧缺值原因', 'Joint loss availability'], joint_drawdown_reason: ['同回撤缺值原因', 'Joint drawdown availability'],
  trade_id: ['交易編號', 'Trade ID'], entry_time_ms: ['開倉時間', 'Entry'], exit_time_ms: ['平倉時間', 'Exit'], side: ['方向', 'Side'], scope: ['統計範圍', 'Scope'],
  account_income: ['股息收入', 'Dividend income'], withholding_tax: ['股息預扣稅', 'Dividend withholding tax'], tax_policy: ['股息稅設定', 'Dividend tax policy'],
  gross_pnl: ['扣費前盈虧', 'Gross P&L'], source_trade_cost: ['來源交易費', 'Source trade cost'], source_borrow_cost: ['來源借貸費', 'Source borrow cost'], source_funding_pnl: ['資金費損益', 'Funding P&L'], position_value_weight: ['持倉估值權重', 'Position value weight'], net_pnl: ['淨盈虧', 'Net P&L'], scaled_new_entry_notional: ['期間新增倉位名義額', 'Scaled new-entry notional'],
}

function Metrics({ values, namespace = 'metrics', definitions = {}, compact = false }: { values: Record<string, unknown>; namespace?: string; definitions?: Record<string, MetricDefinition>; compact?: boolean; }) {
  const text = useCompositionCopy()
  const priority = ['total_return', 'cagr', 'sharpe_effective_rf', 'sortino_mar_zero', 'max_drawdown', 'annualized_std', 'win_rate', 'profit_factor']
  const rank = (key: string) => priority.includes(key) ? priority.indexOf(key) : priority.length
  return <div className={compact ? 'benchmark-return-grid metric-ledger' : 'composition-metrics'}>{Object.entries(values).filter(([, v]) => v && typeof v === 'object' && 'value' in v).sort(([a], [b]) => rank(a) - rank(b)).map(([key, v]) => {
    const metric = v as Metric
    const reason = metric.unavailable_reason || ''
    const definition = definitions[`${namespace}.${key}`]
    return <div key={key} className={compact ? 'kpi-compact-row' : undefined} data-metric={key} data-metric-id={`${namespace}.${key}`}><span>{metricLabels[key] ? text(...metricLabels[key]) : key}</span><strong className={compact ? 'kpi-compact-value' : undefined} title={metric.value == null ? reason : String(metric.value)}>{metric.value != null && /(?:^|_)(?:count|rebalances|intervals)$/.test(key) ? metric.value.toLocaleString(undefined, { maximumFractionDigits: 0 }) : metricText(metric, percentages.has(key))}</strong>
      {definition && <span title={`${definition.definition}\n${definition.formula_id}\n${definition.cost_scope}\n${definition.sample_basis}: ${definition.sample_count}`}>ⓘ</span>}
      {metric.value === null && <small style={compact ? { gridColumn: '1 / -1' } : undefined} title={reason}>{reasons[reason] ? text(...reasons[reason]) : `${text('未定義', 'Unavailable')} · ${reason}`}</small>}</div>
  })}</div>
}

const kpiKeys = ['total_return', 'cagr', 'max_drawdown', 'sharpe', 'sortino', 'calmar', 'annualized_std', 'average_drawdown']
const metricKey = (key: string, explicit: boolean, analysis = false) => explicit ? ({ sharpe: 'sharpe_effective_rf', sortino: analysis ? 'sortino_mar_configured' : 'sortino_mar_zero', average_drawdown: 'average_underwater_drawdown' } as Record<string, string>)[key] || key : key
export function PerformanceKpis({ values, explicit, analysis = false }: { values: Record<string, Metric>; explicit: boolean; analysis?: boolean }) {
  const text = useCompositionCopy()
  return <StrategyPerformanceMetrics metrics={kpiKeys.map(key => { const actual = metricKey(key, explicit, analysis); const metric = values[actual]; return {
    key, label: <>{key === 'sharpe' ? text('夏普比率', 'Sharpe ratio') : key === 'sortino' ? text('Sortino 比率', 'Sortino ratio') : metricLabels[actual] ? text(...metricLabels[actual]) : actual}{metric?.value == null && <abbr title={metric?.unavailable_reason || text('未提供', 'Not provided')}> ⓘ</abbr>}</>,
    value: metric?.value == null ? '—' : `${(metric.value * (percentages.has(actual) ? 100 : 1)).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}${percentages.has(actual) ? '%' : ''}`,
    title: key === 'sharpe' ? text('以年化無風險利率計算。', 'Uses the annual risk-free rate.') : key === 'sortino' ? (analysis ? text('下行報酬使用設定的最低可接受報酬。', 'Downside returns use the configured minimum acceptable return.') : text('下行報酬以零為目標。', 'Downside returns use a zero target.')) : metric?.value == null ? undefined : String(metric.value),
    tone: ['total_return', 'cagr', 'max_drawdown', 'average_drawdown'].includes(key) && metric?.value != null && Number.isFinite(metric.value) && metric.value !== 0 ? (metric.value > 0 ? 'tone-positive' : 'tone-negative') : undefined,
  } })} />
}

function MetricGroups({ values, definitions }: { values: Record<string, Metric>; definitions?: Record<string, MetricDefinition> }) {
  const text = useCompositionCopy()
  const labels: Record<string, [string, string]> = { return: ['報酬與樣本', 'Returns and sample'], risk: ['風險與波動', 'Risk and volatility'], exposure: ['曝險與持倉', 'Exposure and holdings'], rebalance: ['再平衡', 'Rebalancing'], relative: ['相對表現', 'Relative performance'], other: ['其他指標', 'Other metrics'] }
  const groups = groupCompositionMetrics(values)
  return <div className="composition-metric-groups benchmark-return-grid">{Object.entries(groups).filter(([, entries]) => Object.keys(entries).length > 0).map(([name, entries]) => <section className="trade-analysis-panel" key={name}><h3>{text(...labels[name])}</h3><Metrics values={entries} definitions={definitions} compact /></section>)}</div>
}

function BenchmarkMetadata({ benchmark, window }: { benchmark?: CompositionBenchmarkSummary; window?: CompositionWindow }) {
  const text = useCompositionCopy()
  if (!benchmark) return null
  const coverage = Number.isSafeInteger(benchmark.coverage_start_ms) && Number.isSafeInteger(benchmark.coverage_end_ms)
  const selection = benchmark.selection
  const identity = selection.kind === 'saved_strategy_nav' ? selection.identity : selection.benchmark_id
  const comparisonReason = benchmark.comparison?.unavailable_reason
  return <SectionCard title={`${text('比較基準', 'Comparison benchmark')} · ${benchmark.label}`}>
    <p>{text('類型', 'Kind')}：{selection.kind}</p>
    <p>{text('計價幣別', 'Valuation currency')}：{benchmark.valuation_currency}</p>
    <p>{text('資料來源', 'Provenance')}：{benchmark.provenance_kind || text('伺服器未提供', 'Not provided by server')}</p>
    {coverage && <p>{text('基準覆蓋 UTC', 'Benchmark coverage UTC')}：{utc(benchmark.coverage_start_ms!)} → {utc(benchmark.coverage_end_ms!)}</p>}
    {window && <p>{text('組合有效 UTC', 'Composition effective UTC')}：{utc(window.start_time_ms)} → {utc(window.end_time_ms)}</p>}
    {benchmark.availability_policy && <p>{text('可用性政策', 'Availability policy')}：{benchmark.availability_policy}</p>}
    {typeof comparisonReason === 'string' && <p role="alert">{comparisonReason}</p>}
    <details><summary>{text('來源身份', 'Source identity')}</summary><pre>{JSON.stringify(identity, null, 2)}</pre></details>
  </SectionCard>
}

function benchmarkTrace(charts: CompositionCharts, label: string) {
  const rows = (charts.benchmark || []).filter(row => typeof row.benchmark_normalized_nav === 'number' && rowIso(row) !== null)
  if (!rows.length) return []
  return [{
    x: rows.map(rowIso), y: rows.map(row => row.benchmark_normalized_nav as number),
    name: label, type: 'scatter', mode: 'lines', line: { color: '#b3a699', width: 2, dash: 'dot' },
  }]
}

function EquityChart({ charts, result }: { charts: CompositionCharts; result: CompositionResult }) {
  const text = useCompositionCopy()
  const series = useMemo(() => {
    const eq = charts.equity || []
    return [
      { x: eq.map(rowIso), y: eq.map(row => row.equity), name: text('組合', 'Composition'), type: 'scatter', mode: 'lines', line: { color: '#e8b97d', width: 3 } },
      ...(result.benchmark ? benchmarkTrace(charts, result.benchmark.label) : []),
      ...result.sources.map((source, i) => { const rows = (charts.sleeves || []).filter(row => row.source_index === i); return {
        x: rows.map(rowIso), y: rows.map(row => row.normalized_source_nav),
        name: text(`來源 ${i + 1}`, `Source ${i + 1}`), type: 'scatter', mode: 'lines', visible: 'legendonly',
      } }),
    ]
  }, [charts, result, text])
  return <>
      <h3>{text('資金曲線', 'Equity curve')}</h3><p className="section-subtitle">{text('組合及來源由 100 起算。', 'Composition and sources start at 100.')}</p>
      <Plot data={series} layout={makeChartLayout({ yTitle: text('資金指數', 'Equity index'), height: 360, showlegend: true })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 360 }} />
      <details><summary>{text('來源對照', 'Source key')}</summary>{result.sources.map((source, i) => <p key={source.identity.candidate_id}>{text(`來源 ${i + 1}`, `Source ${i + 1}`)}：{source.label}</p>)}</details>
      <details><summary>{text('圖表資料說明', 'Chart data')}</summary><small>{text('完整資料點', 'Full observations')} {charts.source_observations} · {text('圖上資料點', 'Chart observations')} {charts.display_observations}</small></details>
  </>
}

function ResultCharts({ charts, result }: { charts: CompositionCharts; result: CompositionResult }) {
  const text = useCompositionCopy()
  const height = Math.max(220, result.sources.length * 38 + 120)
  const [correlationKind, setCorrelationKind] = useState('pearson')
  const matrix = useMemo(() => {
    const rows = result.sources.map(() => result.sources.map(() => null as Cell))
    for (const pair of charts.correlations) {
      const left = Number(pair.left), right = Number(pair.right)
      rows[left][right] = pair[correlationKind]; rows[right][left] = pair[correlationKind]
    }
    return rows
  }, [charts, result, correlationKind])
  return <SectionCard title={text('策略相關性', 'Strategy correlations')} actions={<><InfoHint label={text('相關性說明', 'Correlation')} body={text('相關係數 -1 表示反向、0 表示沒有明顯線性關係、+1 表示同向；同虧比例是兩策略同時虧損的期間比例。', 'Correlation -1 is opposite, 0 has no clear linear relationship, and +1 moves together; joint loss is the share of periods when both lose.')} /><select aria-label={text('相關性種類', 'Correlation measure')} value={correlationKind} onChange={e => setCorrelationKind(e.target.value)}>
      {['pearson', 'spearman', 'joint_loss_frequency', 'joint_drawdown_frequency'].map(key => <option value={key} key={key}>{text(...columns[key])}</option>)}
    </select></>}>
      <Plot data={[{ type: 'heatmap', z: matrix, x: result.sources.map((_, i) => String(i + 1)), y: result.sources.map((_, i) => String(i + 1)),
        zmin: correlationKind.includes('frequency') ? 0 : -1, zmax: 1, colorscale: correlationKind.includes('frequency') ? [[0, '#312a23'], [1, '#477d7d']] : [[0, '#554565'], [0.5, '#2c2824'], [1, '#477d7d']], customdata: result.sources.map(left => result.sources.map(right => `${left.label} / ${right.label}`)), colorbar: correlationKind.includes('frequency') ? { tickformat: '.0%' } : { tickvals: [-1, 0, 1] }, hovertemplate: correlationKind.includes('frequency') ? '%{customdata}: %{z:.2%}<extra></extra>' : '%{customdata}: %{z:.2f}<extra></extra>', hoverongaps: false }]}
        layout={makeChartLayout({ height, xTitle: text('策略編號', 'Source number'), yTitle: text('策略編號', 'Source number'), xaxis: { type: 'category' }, yaxis: { type: 'category' } })} config={plotConfig} useResizeHandler style={{ width: '100%', height }} />
      <p className="section-subtitle">{text('空白代表未定義；零變異及不足樣本不當作零相關。完整值、樣本數及原因見下方全期相關性表。', 'Blank means undefined, not zero correlation. Exact values, sample counts and reasons are in the correlation table.')}</p>
    </SectionCard>
}

function ResultAuditCharts({ charts, result }: { charts: CompositionCharts; result: CompositionResult }) {
  const text = useCompositionCopy()
  const trades = useQuery({ queryKey: ['composition-timeline', result.run_id], queryFn: ({ signal }) => api.compositionTable(result.run_id, 'composition_trades', 1, 50, signal), enabled: Boolean(result.tables.composition_trades), gcTime: 0 })
  return <>
<SectionCard title={text('觀測時點的持倉', 'Positions at observation times')}>
      <p className="section-subtitle">{text('顯示各觀測時點；不代表整日持倉。衍生品曝險為名義本金。', 'Snapshots do not represent positions throughout the day. Derivative exposure is notional.')}</p>
      <Plot data={(['long_exposure', 'short_exposure', 'cash_weight', ...((charts.equity || []).some(row => row.receivable_weight != null) ? ['receivable_weight' as const] : [])] as const).map((key, i) => ({
        x: (charts.equity || []).map(rowIso), y: (charts.equity || []).map(row => row[key]),
        name: text(...columns[key]), type: 'scatter', mode: 'lines', hovertemplate: '%{x} UTC · %{y:.2%}<extra>%{fullData.name}</extra>', line: { color: ['#5ad3a2', '#ee7d81', '#e8b97d', '#b8a4d9'][i] },
      }))} layout={makeChartLayout({ height: 300, yaxis: { tickformat: '.0%' } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 300 }} />
    </SectionCard>
    <SectionCard title={text('已保存交易時段', 'Saved trade intervals')} subtitle={text('已平倉交易的進出時間，不代表完整持倉或持倉比例。', 'Entry and exit times of saved closed trades; not complete holdings or exposure.') }>
      {trades.error && <p role="alert">{errorText(trades.error)}</p>}
      {trades.data && <><p className="section-subtitle">{text(`顯示 ${trades.data.rows.length} / ${trades.data.total_rows} 筆；完整記錄見下方明細。`, `Showing ${trades.data.rows.length} / ${trades.data.total_rows}; see records below for all trades.`)}</p>
        <Plot data={result.sources.map((source, i) => { const rows = (trades.data?.rows || []).filter(row => row.source_index === i && safeIsoString(row.entry_time_ms) !== null && safeIsoString(row.exit_time_ms) !== null); return { type: 'scatter', mode: 'lines', name: source.label, x: rows.flatMap(row => [safeIsoString(row.entry_time_ms), safeIsoString(row.exit_time_ms), null]), y: rows.flatMap(() => [`${i + 1}. ${source.label.slice(0, 22)}`, `${i + 1}. ${source.label.slice(0, 22)}`, null]), customdata: rows.flatMap(row => { const info = `${String(row.asset)} · ${safeIsoString(row.entry_time_ms) ?? '—'} → ${safeIsoString(row.exit_time_ms) ?? '—'}`; return [info, info, null] }), connectgaps: false, line: {width:6}, hovertemplate: '%{customdata}<extra>%{fullData.name}</extra>' } })} layout={makeChartLayout({ height: 260, showlegend: false, xTitle: 'UTC', yaxis: { type: 'category' } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 260 }} /></>}
    </SectionCard>
    {result.config.rolling_pairs.length > 0 && <SectionCard title={text('滾動 Pearson 相關性', 'Rolling Pearson correlation')}>
      {charts.rolling.length ? <Plot data={result.config.rolling_pairs.map(([a, b]) => { const rows = charts.rolling.filter(row => row.left === a && row.right === b); return {
        x: rows.map(rowIso), y: rows.map(row => row.pearson), name: `${a + 1} ↔ ${b + 1}`, type: 'scatter', mode: 'lines',
      } })} layout={makeChartLayout({ height: 300, yaxis: { range: [-1, 1] } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 300 }} />
        : <p>{text('尚無符合窗口的可顯示觀測；請檢查完整滾動資料表。', 'No display observations for this window. Check the complete rolling table.')}</p>}
    </SectionCard>}
  </>
}

function ResultTable({ result }: { result: Pick<CompositionPublicResult, 'run_id' | 'tables' | 'sources'> }) {
  const text = useCompositionCopy()
  const [role, setRole] = useState(() => 'composition_trade_attribution' in result.tables ? 'composition_trade_attribution' : (Object.keys(result.tables)[0] || ''))
  const [page, setPage] = useState(1)
  const [size, setSize] = useState(10)
  const query = useQuery({ queryKey: ['composition-table', result.run_id, role, page, size],
    queryFn: ({ signal }) => api.compositionTable(result.run_id, role, page, size, signal), enabled: Boolean(role), gcTime: 0 })
  function cell(key: string, value: Cell) {
    if (value === null) return '—'
    if (['source_index', 'left', 'right'].includes(key)) {
      const index = Number(value), source = result.sources[index]
      return source ? <Link to="/metrics/backtests" search={sourceSearch(source.identity)}>{index + 1}. {source.label}</Link> : String(value)
    }
    if (key.endsWith('_ms')) return utc(value)
    if (key === 'scope') return value === 'closed' ? text('期間內已平倉', 'Closed in period') : value === 'boundary_closed' ? text('跨起點後平倉', 'Boundary closed') : value === 'open_at_end' ? text('終點未平倉', 'Open at end') : value === 'account_income' ? text('股息收入', 'Dividend income') : text('未提供', 'Not provided')
    if (key === 'tax_policy' && value === 'not_modeled') return text('未計入股息預扣稅', 'Dividend withholding tax not included')
    if (key === 'side') return value === 'long' ? text('多頭', 'Long') : value === 'short' ? text('空頭', 'Short') : String(value)
    if (typeof value === 'boolean') return value ? text('是', 'Yes') : text('否', 'No')
    if (typeof value === 'number') {
      const percent = ['period_return', 'weight', 'gross_weight', 'long_exposure', 'short_exposure', 'cash_weight', 'receivable_weight', 'position_value_weight', 'net_return', 'joint_loss_frequency', 'joint_drawdown_frequency'].includes(key)
      return `${(value * (percent ? 100 : 1)).toLocaleString(undefined, { maximumFractionDigits: 2 })}${percent ? '%' : ''}`
    }
    return String(value)
  }
  return <SectionCard title={text('完整分析資料', 'Complete analysis data')} subtitle={text('所有資料均可逐頁查看；下載保留完整精度，並非只有摘要。', 'Every row is pageable. Downloads retain full precision, not only summaries.')} actions={<>
    <select aria-label={text('分析資料種類', 'Analysis table')} value={role} onChange={e => { setRole(e.target.value); setPage(1) }}>
      {Object.keys(result.tables).map(key => <option key={key} value={key}>{tableLabels[key] ? text(...tableLabels[key]) : key} ({result.tables[key].row_count})</option>)}
    </select>
    <select aria-label={text('每頁筆數', 'Rows per page')} value={size} onChange={e => { setSize(Number(e.target.value)); setPage(1) }}>
      {[10, 20, 50].map(n => <option key={n} value={n}>{n} / {text('頁', 'page')}</option>)}
    </select><a className="subnav-link" href={api.compositionDownload(result.run_id, role)}>{text('下載完整 Parquet', 'Download full Parquet')}</a>
  </>}>
    {query.error && <p role="alert">{errorText(query.error)}</p>}
    {query.isPending && <p role="status" className="inline-loading">{text('正在載入資料…', 'Loading data…')}</p>}
    <div className="composition-table-scroll"><table><thead><tr>{query.data?.columns.map(key => <th key={key}>{columns[key] ? text(...columns[key]) : key}</th>)}</tr></thead>
      <tbody>{query.data?.rows.map((row, i) => <tr key={i}>{query.data.columns.map(key => <td key={key}>{cell(key, row[key])}</td>)}</tr>)}</tbody></table></div>
    {!query.isPending && !query.data?.total_rows && !query.error && <p>{text('此範圍沒有紀錄。', 'No records in this scope.')}</p>}
    {role === 'composition_trade_attribution' && <p className="section-subtitle">{text('金額為研究指數單位；期間新增倉位名義額不是投入本金，也不是回報率分母。', 'Amounts are research-index units. Scaled new-entry notional is not invested capital or a return denominator.')}</p>}
    <CompositionPagination data={query.data} page={page} setPage={setPage} />
  </SectionCard>
}

type TradeValues = Record<string, Metric | number | string | number[]>
function savedNumber(section: TradeValues, key: string) {
  const item = section[key]
  return typeof item === 'number' ? item : item && typeof item === 'object' && 'value' in item ? item.value : null
}

function AuditDetails({ count, children }: { count: number; children: import('react').ReactNode }) {
  const text = useCompositionCopy()
  const [opened, setOpened] = useState(false)
  return <details className="composition-audit" onToggle={event => { if (event.currentTarget.open) setOpened(true) }}>
    <summary>{text('展開完整績效、盈虧歸屬與來源交易明細', 'Full performance, P&L attribution and source trades')}
      <small>{text('保存績效 ' + count + ' 項', count + ' saved performance metrics')}</small>
    </summary>
    {opened && <div className="page-stack">{children}</div>}
  </details>
}

function CompositionHealth({ metrics, cash, charts, sourceCount, correlation }: {
  metrics: Record<string, Metric>; cash: TradeValues; charts?: CompositionCharts; sourceCount: number
  correlation?: CompositionCharts['correlations']
}) {
  const text = useCompositionCopy()
  const savedPair = sourceCount === 2 ? (charts?.correlations ?? correlation)?.find(row =>
    (row.left === 0 && row.right === 1) || (row.left === 1 && row.right === 0)) : undefined
  const pairValue = typeof savedPair?.pearson === 'number' ? savedPair.pearson : null
  const correlationValue = savedNumber(metrics, 'average_pairwise_correlation') ?? pairValue
  function item(label: string, value: number | null, kind: 'number' | 'percent' | 'pnl' = 'number') {
    if (value == null || !Number.isFinite(value)) return null
    const amount = kind === 'percent' ? value * 100 : value
    const tone = kind === 'pnl' && value !== 0 ? (value > 0 ? 'tone-positive' : 'tone-negative') : undefined
    return <div key={label}><dt>{label}</dt><dd className={tone} title={String(value)}>
      {amount.toLocaleString(undefined, { maximumFractionDigits: 2 })}{kind === 'percent' && '%'}
    </dd></div>
  }

  const groups = [
    { title: text('盈虧與成本（指數點）', 'P&L and costs (index points)'), rows: [
      item(text('扣費前盈虧', 'Gross P&L'), savedNumber(cash, 'gross_pnl'), 'pnl'),
      item(text('總成本', 'Total costs'), savedNumber(cash, 'total_cost')),
      item(text('來源交易費', 'Source trading fees'), savedNumber(cash, 'source_trade_cost_total')),
      item(text('再平衡成本', 'Rebalancing fees'), savedNumber(cash, 'outer_rebalance_fees')),
      item(text('淨盈虧', 'Net P&L'), savedNumber(cash, 'reconciled_net_pnl'), 'pnl'),
    ] },
    { title: text('分散度', 'Diversification'), rows: [
      item(text('全期策略相關性', 'Full-period source correlation'), correlationValue),
    ] },
    { title: text('曝險概況', 'Exposure'), rows: [
      item(text('總曝險', 'Gross exposure'), savedNumber(metrics, 'time_weighted_gross_exposure'), 'percent'),
      item(text('淨曝險', 'Net exposure'), savedNumber(metrics, 'time_weighted_net_exposure'), 'percent'),
    ] },
    { title: text('回撤修復', 'Drawdown recovery'), rows: [
      item(text('最長回撤期間（日）', 'Longest drawdown (days)'), savedNumber(metrics, 'max_drawdown_duration_days')),
    ] },
  ].filter(group => group.rows.some(Boolean))

  if (!groups.length) return null
  return <SectionCard title={text('組合健檢', 'Portfolio health')}>
    <div className="composition-health">
      {groups.map(group => <section key={group.title}><h3>{group.title}</h3><dl>{group.rows}</dl></section>)}
    </div>
  </SectionCard>
}

function PnlBridge({ cash }: { cash: TradeValues }) {
  const text = useCompositionCopy()
  const keys = ['gross_profit', 'gross_loss', 'boundary_closed_net_pnl', 'open_cycle_net_pnl', 'account_dividend_net_income_total', 'outer_rebalance_fees', 'reconciled_net_pnl']
  const values = keys.map(key => savedNumber(cash,key))
  if (!values.every((v): v is number => typeof v === 'number' && Number.isFinite(v))) return null
  const labels = [text('盈利','Gains'),text('虧損','Losses'),text('跨期','Boundary'),text('未平倉','Open'),text('股息','Dividends'),text('再平衡費','Rebalance fees'),text('淨盈虧','Net P&L')]
  return <section className="trade-analysis-panel" data-chart="pnl-bridge"><h3>{text('資金盈虧對帳（指數點）','P&L reconciliation (index points)')}</h3>
    <Plot data={[{type:'waterfall', x:labels, y:values.map((v,i)=>i===1 || i===5 ? -v : v),
      measure:['relative','relative','relative','relative','relative','relative','absolute'],
      increasing:{marker:{color:'#63a58f'}}, decreasing:{marker:{color:'#cf8881'}}, totals:{marker:{color:'#dfbd83'}},
      hovertemplate:'%{x} · %{y:,.2f}<extra></extra>'}]}
      layout={makeChartLayout({height:280,yaxis:{rangemode:'tozero'},margin:{l:55,r:16,t:12,b:58}})} config={plotConfig} useResizeHandler style={{width:'100%',height:280}} />
  </section>
}

function TradeBoard({cash,trades,definitions,v2,projection,projectionError}:{cash:TradeValues;trades:TradeValues;definitions?:Record<string,MetricDefinition>;v2:boolean;projection?:CompositionSavedProjection;projectionError?:unknown}) {
  const text = useCompositionCopy()
  const language = useAppStore(state => state.language)
  return <SectionCard title={text('交易表現', 'Trading performance')} subtitle={<span title={text('來源費用已計入；再平衡費另列。', 'Includes source costs. Rebalancing fees are separate.')}>{text('按各期實際配置資金歸屬。 ⓘ', 'Attributed to allocated capital. ⓘ')}</span>}>
      <div className="trade-analysis-grid"><div className="trade-analysis-panel trade-board-main trade-quality-primary">{['win_rate', 'profit_factor', 'closed_net_pnl', 'average_net_pnl'].map(key => { const metric = cash[key] as Metric | undefined; return <div className="trade-primary-stat" key={key}><div className="metric-label">{metricLabels[key] ? text(...metricLabels[key]) : key}{['closed_net_pnl', 'average_net_pnl'].includes(key) && text('（點）', ' (points)')}</div><strong className="metric-value">{metricText(metric, percentages.has(key))}</strong></div> })}</div>
      {typeof cash.closed_count === 'number' && ['winning_closed_count', 'losing_closed_count', 'flat_closed_count'].every(key => typeof (cash[key] as Metric | undefined)?.value === 'number') && <SharedTradeOutcome completed={cash.closed_count} winning={(cash.winning_closed_count as Metric).value!} losing={(cash.losing_closed_count as Metric).value!} flat={(cash.flat_closed_count as Metric).value!} total={cash.closed_count} language={language} onRendered={() => {}} onError={() => {}} />}</div>
      <div className="benchmark-return-grid">
        <AveragePnlChart win={savedNumber(cash,'average_profit')} loss={savedNumber(cash,'average_loss')} language={language} title={text('配置後單筆盈虧（點）','Allocated trade P&L (points)')} />
        <AveragePnlChart win={savedNumber(trades,'average_winning_trade_return')} loss={savedNumber(trades,'average_losing_trade_return')} percent language={language} title={text('來源單筆報酬（%）','Source trade returns (%)')} />
      </div>
      {projection?.source_return_distribution && projection.index_point_distribution && projection.positive_concentration && <div className="composition-trade-charts benchmark-return-grid">
        <section className="trade-analysis-panel"><h3>{text('來源交易報酬分布', 'Source trade return distribution')}</h3><SharedReturnHistogram histogram={projection.source_return_distribution.histogram} language={language} onRendered={() => {}} onError={() => {}} /></section>
        <section className="trade-analysis-panel"><h3>{text('配置後盈虧分布（指數點）', 'Allocated P&L distribution (index points)')}</h3><Plot data={[{type:'bar', x:projection.index_point_distribution.map((_,i) => i), y:projection.index_point_distribution.map(row => row.count), customdata:projection.index_point_distribution.map(row => `${row.lower.toFixed(2)} – ${row.upper.toFixed(2)}`), hovertemplate:'%{customdata}<br>%{y}<extra></extra>'}]} layout={makeChartLayout({height:340, xTitle:text('盈虧（點）', 'P&L (points)'), yTitle:text('已平倉筆數', 'Closed trades'), xaxis:{showticklabels:false}, yaxis:{dtick:Math.max(...projection.index_point_distribution.map(row => row.count),0) <= 5 ? 1 : undefined}})} config={plotConfig} useResizeHandler style={{width:'100%',height:340}} /></section>
        <section className="trade-analysis-panel"><h3>{text('盈利集中度', 'Profit concentration')} <InfoHint label={text('盈利集中度', 'Profit concentration')} body={text('曲線越偏離平均分佈參考線，盈利越集中於少數交易。', 'The farther the curve from equality, the more profit is concentrated in fewer trades.')} /></h3>{projection.positive_concentration.length ? <SharedProfitCurve points={projection.positive_concentration.map(row => ({cycle_fraction:row.trade_share,profit_fraction:row.profit_share}))} language={language} onRendered={() => {}} onError={() => {}} /> : <p>{text('沒有盈利交易。', 'No winning trades.')}</p>}</section>
      </div>}
      <PnlBridge cash={cash} />
      <div><h3>{text('資金盈虧明細', 'Other cash attribution')}</h3><Metrics values={Object.fromEntries(Object.entries(cash).filter(([key]) => !['win_rate', 'profit_factor', 'closed_net_pnl', 'average_net_pnl'].includes(key)))} namespace={v2 ? "analysis_cash_attribution" : "cash_attribution"} definitions={definitions} compact /></div>
      {cash.account_dividend_tax_policy === 'not_modeled' && <p>{text('此結果未計入股息預扣稅。','This result does not include dividend withholding tax.')}</p>}
      <h3>{text('來源交易報酬', 'Source trade returns')}</h3>
      <p>{text('已納入交易', 'Included trades')}：{String(trades.included_count)} · {text('跨邊界排除交易', 'Boundary exclusions')}：{String(trades.excluded_boundary_count)}</p>
      <Metrics values={trades} namespace={v2 ? "analysis_trade_statistics" : "trade_statistics"} definitions={definitions} compact />
      {Boolean(projectionError) && <p>{text('交易分布暫不可用。', 'Trade distributions are unavailable.')}</p>}
      <p>{text('跨來源交易的先後次序未經證實，連續交易及關聯分析暫不可用。', 'Cross-source order is unverified; streak and serial association are unavailable.')}</p>
    </SectionCard>
}

function DrawdownSection({ data, pending }: { data?: CompositionSavedProjection; pending: boolean }) {
  const language = useAppStore(state => state.language)
  const text = useCompositionCopy()
  return <SectionCard title={text('回撤與風險', 'Drawdown and risk')}>
    {data ? <DrawdownChart language={language} x={(data.drawdown || []).map(row => safeIsoString(row.time_ms) ?? '')} y={(data.drawdown || []).map(row => row.drawdown)} /> : <p className={pending ? 'inline-loading' : undefined}>{pending ? text('載入風險資料…', 'Loading risk data…') : text('回撤資料暫不可用。', 'Drawdown data is unavailable.')}</p>}
  </SectionCard>
}

export function CompositionResultView({ runId, onAnalyze, onAdjust }: { runId: string; onAnalyze?: () => void; onAdjust?: { label: string; run: (result: CompositionResult) => void } }) {
  const language = useAppStore(state => state.language)
  const text = useCompositionCopy()
  const query = useQuery({ queryKey: ['composition-result', runId], queryFn: ({ signal }) => api.compositionResult(runId, signal), gcTime: 0 })
  const charts = useQuery({ queryKey: ['composition-charts', runId], queryFn: ({ signal }) => api.compositionCharts(runId, signal), enabled: Boolean(query.data), gcTime: 0 })
  const projection = useQuery({ queryKey: ['composition-saved-projection', runId], queryFn: ({ signal }) => api.compositionSavedProjection(runId, signal), enabled: Boolean(query.data), gcTime: 0, retry: false })
  if (query.error) return <SectionCard><p role="alert">{errorText(query.error)}</p></SectionCard>
  if (!query.data) return <p role="status" className="inline-loading">{text('載入組合結果…', 'Loading composition…')}</p>
  const result = query.data
  if (result.schema_version === 'strategy_composition_analysis_bundle.v2') return <SavedAnalysisResult result={result} charts={charts.data} chartError={charts.error} projection={projection.data} projectionPending={projection.isPending} projectionError={projection.error} />
  const v2 = result.schema_version === 'strategy_composition_bundle.v2'
  const cash = (v2 ? result.analysis_cash_attribution : result.cash_attribution) ?? {}
  const trades = (v2 ? result.analysis_trade_statistics : result.trade_statistics) ?? {}
  const explicitMetrics = result.metric_contract_version ?.startsWith('composition_metrics.v2')
  const legacyKeys = new Set(['sharpe', 'sortino', 'annualized_downside_risk', 'average_drawdown'])
  const mainMetrics = explicitMetrics ? Object.fromEntries(Object.entries(result.metrics).filter(([key]) => !legacyKeys.has(key))) : result.metrics
  const legacyMetrics = Object.fromEntries(Object.entries(result.metrics).filter(([key]) => legacyKeys.has(key)))
  const benchmarkMissing = Object.fromEntries(Object.entries(mainMetrics).filter(([, metric]) => metric.unavailable_reason === 'benchmark_not_selected'))
  const shownMetrics = Object.fromEntries(Object.entries(mainMetrics).filter(([, metric]) => metric.unavailable_reason !== 'benchmark_not_selected'))
  const period = <span className="composition-result-period" title={utc(result.start_time_ms) + ' → ' + utc(result.end_time_ms)}>
    {shortUtc(result.start_time_ms)} → {shortUtc(result.end_time_ms)}
  </span>
  return <div className="page-stack composition-result" data-testid="composition-result">
    <SectionCard title={result.name} subtitle={period} actions={<div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, minWidth: 'min(300px, 80vw)' }}>{onAnalyze && <button type="button" onClick={onAnalyze}>{text('分析時段', 'Analyze period')}</button>}<CompositionMetricExportControls key={result.run_id} runId={result.run_id} /></div>}>
      <div className="composition-saved-settings" style={{ display: 'grid', gap: 10, marginBottom: 16 }}>
        <div className="benchmark-return-heading">
          <strong>{text('初始配置', 'Initial allocation')}</strong>
          {onAdjust && result.sources.length > 0 && <button type="button" className="inline-action-button" onClick={() => onAdjust.run(result)}>{onAdjust.label}</button>}
        </div>
        <div className="composition-allocation-segments" style={{ display: 'flex', height: 12 }} aria-label={text('初始策略配置比例', 'Initial strategy allocations')}>{result.sources.map((source, i) => <div key={`${source.identity.run_id}/${source.identity.candidate_id}`} style={{ flexGrow: result.weights_bps[i] ?? 0, flexBasis: 0, background: i % 2 ? '#b3a699' : 'var(--accent-gold)' }} title={`${source.label}: ${result.weights_bps[i] == null ? '—' : `${result.weights_bps[i] / 100}%`}`} />)}</div>
        <div className="composition-allocation-key" style={{ display: 'flex', flexWrap: 'wrap', gap: '8px 18px' }}>{result.sources.map((source, i) => <span key={`${source.identity.run_id}/${source.identity.candidate_id}`} style={{ overflowWrap: 'anywhere' }}><i aria-hidden="true" style={{ display: 'inline-block', width: 10, height: 10, marginRight: 5, background: i % 2 ? '#b3a699' : 'var(--accent-gold)' }} />{i + 1}. <Link to="/metrics/backtests" search={sourceSearch(source.identity)}>{source.label}</Link> · {result.weights_bps[i] == null ? '—' : `${(result.weights_bps[i] / 100).toFixed(2)}%`}</span>)}</div>
        <div className="composition-setting-grid" style={{ display: 'flex', flexWrap: 'wrap', gap: '8px 18px' }}>
          <span>{text('配置方式', 'Mode')} <strong>{result.config?.mode === 'initial_only' ? text('僅初始配置', 'Initial only') : result.config?.mode === 'periodic' ? text('定期再平衡', 'Periodic rebalance') : result.config?.mode || '—'}</strong></span>
          <span>{text('頻率', 'Schedule')} <strong>{result.config?.mode === 'initial_only' ? '—' : result.config?.rebalance_schedule === 'monthly' ? text('每月', 'Monthly') : result.config?.rebalance_schedule || '—'}</strong></span>
          <span title={text('使用者輸入的手續費及估計滑點合計，按策略間買賣轉移金額計算。', 'User-entered combined commission and estimated slippage, applied to inter-strategy transfers.')}>{text('總成本費率', 'Total cost rate')} ⓘ <strong>{result.config?.rebalance_fee_bps == null ? '—' : `${(result.config.rebalance_fee_bps / 100).toFixed(2)}%`}</strong></span>
          <span>{text('實際再平衡次數', 'Rebalance events')} <strong>{result.metrics.rebalance_count?.value == null ? '—' : result.metrics.rebalance_count.value}</strong></span>
          <span title={String(result.total_rebalance_fees ?? '')}>{text('實際成本（指數單位）', 'Actual cost (index units)')} <strong>{result.total_rebalance_fees == null ? '—' : result.total_rebalance_fees.toFixed(2)}</strong></span>
        </div>
      </div>

      {v2 && <p>{text('重新配置結果・申請 UTC', 'Reconfigured result · Requested UTC')} {utc(result.requested_window?.start_time_ms)} → {utc(result.requested_window?.end_time_ms)}<br />
        {text('有效 UTC', 'Effective UTC')} {utc(result.effective_window?.start_time_ms)} → {utc(result.effective_window?.end_time_ms)}<br />
        {result.boundary_trade_policy} · rf {result.calculation?.risk_free_rate_annual ?? '—'} · MAR {result.calculation?.minimum_acceptable_return_annual ?? '—'}</p>}
    </SectionCard>
    <BacktestReportLayout performance={<BacktestPerformance language={language} summary={<PerformanceKpis values={result.metrics} explicit={Boolean(explicitMetrics)} />}
      curve={charts.error ? <p role="alert">{errorText(charts.error)}</p> : charts.data && <EquityChart charts={charts.data} result={result} />}
      benchmark={result.benchmark && <BenchmarkMetadata benchmark={result.benchmark} window={result.effective_window} />} />}
      riskReturns={<>
        <CompositionHealth metrics={result.metrics} cash={cash} charts={charts.data} sourceCount={result.sources.length} />
        <div className="composition-core-charts"><CompositionContributionChart result={result} />
          {charts.data && <ResultCharts charts={charts.data} result={result} />}
        </div>
      </>}
      records={<AuditDetails count={Object.keys(result.metrics).length}>
        <SectionCard title={text('績效明細', 'Performance breakdown')}>
          <MetricGroups values={Object.fromEntries(Object.entries(shownMetrics).filter(([key]) => !kpiKeys.some(primary => metricKey(primary, Boolean(explicitMetrics)) === key)))} definitions={result.metric_definitions} />
          <details><summary>{text('年化口徑及樣本', 'Calculation and data details')}</summary><p>{text('共同頻率', 'Aligned period')}：{result.aligned_period.kind === 'fixed' ? `${result.aligned_period.seconds} ${text('秒', 'seconds')}` : `${result.aligned_period.months} ${text('個月', 'months')}`} · {text('完整資料點數', 'Complete observations')}：{result.observation_count}</p><p>{text('年化按 UTC 日曆年（365 日）計算。', 'Annualized on a 365-day UTC calendar.')}</p></details>
          {Object.keys(benchmarkMissing).length > 0 && <details><summary>{text('尚未選擇組合基準', 'No composition benchmark selected')}</summary><Metrics values={benchmarkMissing} definitions={result.metric_definitions} compact /></details>}
          {explicitMetrics && <details className="composition-advanced"><summary>{text('比較舊版計算方式', 'Compare legacy calculation bases')}</summary>
            <Metrics values={legacyMetrics} definitions={result.metric_definitions} compact />
          </details>}
          <p className="section-subtitle">{explicitMetrics
            ? text('下行風險以全部樣本及 0% 目標計算；曝險按估值時點計。', 'Downside risk uses all returns and a 0% target. Exposure uses valuation points.')
            : text('舊版指標沿用保存值。', 'Legacy metrics use saved values.')}</p>
        </SectionCard>
        <DrawdownSection data={projection.data} pending={projection.isPending} />
        <CompositionSummaryCharts result={result} />
        <TradeBoard cash={cash} trades={trades} definitions={result.metric_definitions} v2={v2} projection={projection.data} projectionError={projection.error} />
        {charts.data && <ResultAuditCharts charts={charts.data} result={result} />}
    <SectionCard title={text('來源策略與資金貢獻', 'Sources and cash contribution')}>
      <div className="composition-table-scroll"><table><thead><tr>{[text('策略／參數', 'Source / parameters'), text('初始配置', 'Initial weight'), text('淨盈虧貢獻（點）', 'Net P&L contribution (points)'), text('變異數貢獻', 'Variance contribution')].map(label => <th key={label}>{label}</th>)}</tr></thead>
        <tbody>{result.sources.map((source, i) => <tr key={i}><td><Link to="/metrics/backtests" search={sourceSearch(source.identity)}>{i + 1}. {source.label}</Link>
          <details><summary>{text('來源識別資料', 'Source identity')}</summary><small>{source.identity.candidate_id} · {result.source_currencies[i]}</small></details></td><td>{result.weights_bps[i] / 100}%</td><td>{result.cumulative_sleeve_pnl[i]?.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</td><td>{metricText(result.variance_contributions[i], true)}</td></tr>)}
          <tr><td>{text('策略間再平衡成本（另計）', 'Inter-strategy rebalance cost (separate)')}</td><td>—</td><td>{(result.total_rebalance_fees ? -result.total_rebalance_fees : 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</td><td>{metricText(result.variance_contributions[result.variance_contributions.length - 1], true)}</td></tr></tbody></table></div>
    </SectionCard>
        <ResultTable result={result} />
      </AuditDetails>} />
  </div>
}


function SavedAnalysisResult({ result, charts, chartError, projection, projectionPending, projectionError }: {
  result: CompositionAnalysisResult; charts?: CompositionCharts; chartError: unknown; projection?: CompositionSavedProjection; projectionPending: boolean; projectionError?: unknown
}) {
  const language = useAppStore(state => state.language)
  const text = useCompositionCopy()
  return <div className="page-stack composition-result" data-testid="composition-result">
    <SectionCard title={result.name} subtitle={text('已保存曲線分析・研究指數單位', 'Saved curve analysis · research-index units')} actions={<CompositionMetricExportControls key={result.run_id} runId={result.run_id} />}>
      <Link to="/compositions" search={{ runId: result.parent.run_id, view: 'results' }}>{text('返回原組合結果', 'Return to original composition')}</Link>
      <p>{text('申請 UTC', 'Requested UTC')}：{utc(result.requested_window.start_time_ms)} → {utc(result.requested_window.end_time_ms)}</p>
      <p>{text('有效 UTC', 'Effective UTC')}：{utc(result.effective_window.start_time_ms)} → {utc(result.effective_window.end_time_ms)}</p>
      <p>{text('報酬區間數', 'Return intervals')}：{result.return_interval_count} · rf {result.calculation.risk_free_rate_annual} · MAR {result.calculation.minimum_acceptable_return_annual}</p>
      <details><summary>{text('計算詳情', 'Calculation details')}</summary><p>{result.interval_boundary} · {result.initial_allocation_fee_policy} · {result.boundary_trade_policy}</p></details>
      <p>{text('首列排除再平衡費', 'Excluded first-row rebalance fee')}：{result.excluded_first_row_rebalance_fee}</p>
      <details><summary>{text('來源結果與計算詳情', 'Parent identity and normalization')}</summary>
        <pre>{JSON.stringify({ parent: result.parent, normalization: result.normalization }, null, 2)}</pre>
      </details>
    </SectionCard>
    <BacktestReportLayout performance={<BacktestPerformance language={language} summary={<PerformanceKpis values={result.metrics} explicit={Boolean(result.metric_contract_version?.startsWith('composition_metrics.v2'))} analysis />}
      benchmark={result.benchmark && <BenchmarkMetadata benchmark={result.benchmark} window={result.effective_window} />}
      curve={chartError ? <p role="alert">{errorText(chartError)}</p> : charts && <>
      <Plot data={[{ x: (charts.equity || []).map(rowIso),
        y: (charts.equity || []).map(row => row.equity), type: 'scatter', mode: 'lines+markers', name: text('研究指數', 'Research index') },
        ...(result.benchmark ? benchmarkTrace(charts, result.benchmark.label) : [])]}
        layout={makeChartLayout({ height: 360 })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 360 }} />
      <details><summary>{text('圖表資料說明', 'Chart data')}</summary><small>{text('完整資料點', 'Full observations')} {charts.source_observations} · {text('圖上資料點', 'Display observations')} {charts.display_observations}</small></details>
      </>} />}
      riskReturns={<CompositionHealth metrics={result.metrics} cash={result.analysis_cash_attribution}
        charts={charts} sourceCount={result.sources.length} />}
      records={<AuditDetails count={Object.keys(result.metrics).length}>
        <DrawdownSection data={projection} pending={projectionPending} />
        <CompositionSummaryCharts result={result} />
        <TradeBoard cash={result.analysis_cash_attribution} trades={result.analysis_trade_statistics} definitions={result.metric_definitions} projection={projection} projectionError={projectionError} v2 />
        <SectionCard title={text('績效明細', 'Performance breakdown')}><MetricGroups values={Object.fromEntries(Object.entries(result.metrics).filter(([key]) => !kpiKeys.some(primary => metricKey(primary, Boolean(result.metric_contract_version?.startsWith('composition_metrics.v2')), true) === key)))} definitions={result.metric_definitions} /></SectionCard>
    <SectionCard title={text('已保存期間與相關性診斷', 'Saved period and correlation diagnostics')}>
      <details><summary>{text('查看詳細資料', 'View saved producer data')}</summary><pre>{JSON.stringify({
        monthly_returns: result.monthly_returns, yearly_returns: result.yearly_returns,
        correlations: result.correlations, rolling_correlations: result.rolling_correlations,
        variance_contributions: result.variance_contributions,
      }, null, 2)}</pre></details>
    </SectionCard>
        <ResultTable key={result.run_id} result={result} />
      </AuditDetails>} />
  </div>
}

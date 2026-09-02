import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Plot } from '../components/LazyPlot'
import { SectionCard } from '../components/SectionCard'
import { Link } from '../routing'
import { CompositionPagination, useCompositionCopy } from './CompositionControls'
import { metricText, sourceSearch } from './compositionModel'
import type { Metric, Cell, CompositionCharts, CompositionResult } from './compositionModel'

const errorText = (error: unknown) => error instanceof AppApiError ? error.detail : String(error)
const utc = (time: number) => new Date(time).toISOString().replace('T', ' ').replace('.000Z', ' UTC')
const metricLabels: Record<string, [string, string]> = {
  total_return: ['總報酬', 'Total return'], cagr: ['年化報酬', 'CAGR'], sharpe: ['夏普比率', 'Sharpe'],
  sortino: ['索提諾比率', 'Sortino'], calmar: ['卡瑪比率', 'Calmar'], max_drawdown: ['最大回撤', 'Maximum drawdown'],
  average_drawdown: ['平均回撤', 'Average drawdown'], annualized_std: ['年化波動率', 'Annualized volatility'],
  annualized_downside_risk: ['年化下行風險', 'Annualized downside risk'], recovery_factor: ['恢復因子', 'Recovery factor'],
  periods_per_year: ['年化期數', 'Periods per year'], elapsed_years: ['經過年數', 'Elapsed years'],
  var_95: ['VaR 95%', 'VaR 95%'], var_99: ['VaR 99%', 'VaR 99%'], cvar_95: ['CVaR 95%', 'CVaR 95%'], cvar_99: ['CVaR 99%', 'CVaR 99%'],
  skewness: ['偏度', 'Skewness'], kurtosis: ['峰度', 'Kurtosis'],
  max_drawdown_duration_days: ['最大回撤日數', 'Drawdown days'], max_drawdown_duration_periods: ['最大回撤期數', 'Drawdown periods'],
  best_month: ['最佳月份', 'Best month'], worst_month: ['最差月份', 'Worst month'], positive_month_ratio: ['正報酬月份比例', 'Positive months'],
  average_long_exposure: ['平均多頭曝險', 'Average long exposure'], average_short_exposure: ['平均空頭曝險', 'Average short exposure'],
  average_cash_weight: ['平均現金權重', 'Average cash weight'], avg_holdings: ['平均持有資產數', 'Average holdings'],
  bah_total_return: ['基準總回報', 'Benchmark return'], bah_cagr: ['基準年化回報', 'Benchmark CAGR'], bah_sharpe: ['基準夏普比率', 'Benchmark Sharpe'],
  benchmark_correlation: ['與基準相關性', 'Benchmark correlation'], excess_return: ['超額回報', 'Excess return'], alpha: ['Alpha', 'Alpha'], beta: ['Beta', 'Beta'],
  avg_turnover: ['平均換手率', 'Average turnover'], rebalance_count: ['再平衡次數', 'Rebalance count'],
  win_rate: ['勝率', 'Win rate'], average_trade_return: ['平均原交易回報', 'Mean source trade return'],
  average_winning_trade_return: ['原交易平均獲利', 'Mean winning source return'], average_losing_trade_return: ['原交易平均虧損', 'Mean losing source return'],
  capital_weighted_profit_factor: ['資金加權獲利因子', 'Capital-weighted profit factor'],
  closed_net_pnl: ['已平倉淨盈虧', 'Closed net P&L'], boundary_closed_net_pnl: ['跨起點平倉盈虧', 'Boundary-closed P&L'],
  open_cycle_net_pnl: ['終點未平倉盈虧', 'Open-cycle P&L'], gross_profit: ['獲利交易合計', 'Winning trade P&L'],
  gross_loss: ['虧損交易合計', 'Losing trade P&L'], average_profit: ['平均獲利金額', 'Mean cash profit'],
  average_loss: ['平均虧損金額', 'Mean cash loss'], profit_factor: ['獲利因子', 'Profit factor'], reconciled_net_pnl: ['核對後淨盈虧', 'Reconciled net P&L'],
}
const percentages = new Set(['total_return', 'cagr', 'max_drawdown', 'average_drawdown', 'annualized_std', 'annualized_downside_risk', 'var_95', 'var_99', 'cvar_95', 'cvar_99', 'best_month', 'worst_month', 'positive_month_ratio', 'average_long_exposure', 'average_short_exposure', 'average_cash_weight', 'bah_total_return', 'bah_cagr', 'excess_return', 'alpha', 'avg_turnover', 'win_rate', 'average_trade_return', 'average_winning_trade_return', 'average_losing_trade_return'])
const reasons: Record<string, [string, string]> = {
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
const tableLabels: Record<string, [string, string]> = {
  composition_equity: ['組合資金及曝險', 'Equity and exposure'], composition_sleeves: ['各策略資金及權重', 'Strategy sleeves'],
  composition_assets: ['底層資產權重', 'Underlying asset weights'], composition_transfers: ['策略間再平衡', 'Sleeve transfers'],
  composition_calendar: ['月度及年度回報', 'Monthly and annual returns'], composition_correlations: ['全期策略相關性', 'Full-period correlations'],
  composition_rolling: ['滾動相關性', 'Rolling correlations'], composition_trades: ['來源已平倉交易', 'Source closed trades'],
  composition_trade_attribution: ['逐筆資金盈虧歸屬', 'Trade cash attribution'],
}
const columns: Record<string, [string, string]> = {
  time_ms: ['時間', 'Time'], equity: ['資金指數', 'Equity index'], period_return: ['期間報酬', 'Period return'], rebalance_fee: ['外層費用', 'Outer fee'],
  gross_transfer_notional: ['轉移總額', 'Gross transfer'], long_exposure: ['多頭曝險', 'Long exposure'], short_exposure: ['空頭曝險', 'Short exposure'], cash_weight: ['現金權重', 'Cash weight'],
  source_index: ['來源策略', 'Source'], sleeve_value: ['策略資金', 'Sleeve value'], weight: ['權重', 'Weight'], normalized_source_nav: ['來源資金指數', 'Source NAV index'], sleeve_pnl: ['策略盈虧', 'Sleeve P&L'],
  asset: ['資產', 'Asset'], before_value: ['調整前資金', 'Before'], after_value: ['調整後資金', 'After'], cash_transfer: ['資金轉移', 'Transfer'],
  kind: ['週期', 'Period type'], period: ['期間', 'Period'], net_return: ['淨回報', 'Net return'], interval_count: ['區間數', 'Intervals'],
  left: ['策略 A', 'Strategy A'], right: ['策略 B', 'Strategy B'], sample_count: ['樣本數', 'Samples'], pearson: ['Pearson 相關', 'Pearson'], spearman: ['Spearman 相關', 'Spearman'],
  joint_loss_frequency: ['同時虧損比例', 'Joint loss frequency'], joint_drawdown_frequency: ['同時回撤比例', 'Joint drawdown frequency'],
  pearson_reason: ['Pearson 缺值原因', 'Pearson availability'], spearman_reason: ['Spearman 缺值原因', 'Spearman availability'], joint_loss_reason: ['同虧缺值原因', 'Joint loss availability'], joint_drawdown_reason: ['同回撤缺值原因', 'Joint drawdown availability'],
  trade_id: ['交易編號', 'Trade ID'], entry_time_ms: ['開倉時間', 'Entry'], exit_time_ms: ['平倉時間', 'Exit'], side: ['方向', 'Side'], scope: ['統計範圍', 'Scope'],
  gross_pnl: ['扣費前盈虧', 'Gross P&L'], source_trade_cost: ['來源交易費', 'Source trade cost'], source_borrow_cost: ['來源借貸費', 'Source borrow cost'], net_pnl: ['淨盈虧', 'Net P&L'], scaled_new_entry_notional: ['期間新增倉位名義額', 'Scaled new-entry notional'],
}

function Metrics({ values }: { values: Record<string, unknown> }) {
  const text = useCompositionCopy()
  const priority = ['total_return', 'cagr', 'sharpe', 'max_drawdown', 'annualized_std']
  const rank = (key: string) => priority.includes(key) ? priority.indexOf(key) : priority.length
  return <div className="composition-metrics">{Object.entries(values).filter(([, v]) => v && typeof v === 'object' && 'value' in v).sort(([a], [b]) => rank(a) - rank(b)).map(([key, v]) => {
    const metric = v as Metric
    const reason = metric.unavailable_reason || ''
    return <div key={key} data-metric={key}><span>{metricLabels[key] ? text(...metricLabels[key]) : key}</span><strong>{metricText(metric, percentages.has(key))}</strong>
      {metric.value === null && <small title={reason}>{reasons[reason] ? text(...reasons[reason]) : `${text('未定義', 'Unavailable')} · ${reason}`}</small>}</div>
  })}</div>
}

function ResultCharts({ charts, result }: { charts: CompositionCharts; result: CompositionResult }) {
  const text = useCompositionCopy()
  const [correlationKind, setCorrelationKind] = useState('pearson')
  const series = useMemo(() => [
    { x: charts.equity.map(row => new Date(row.time_ms!).toISOString()), y: charts.equity.map(row => row.equity), name: text('組合', 'Composition'), type: 'scatter', mode: 'lines', line: { color: '#e8b97d', width: 3 } },
    ...result.sources.map((source, i) => { const rows = charts.sleeves.filter(row => row.source_index === i); return {
      x: rows.map(row => new Date(row.time_ms).toISOString()), y: rows.map(row => row.normalized_source_nav),
      name: `${i + 1}. ${source.label}`, type: 'scatter', mode: 'lines', visible: 'legendonly',
    } }),
  ], [charts, result, text])
  const matrix = useMemo(() => {
    const rows = result.sources.map(() => result.sources.map(() => null as Cell))
    for (const pair of charts.correlations) {
      const left = Number(pair.left), right = Number(pair.right)
      rows[left][right] = pair[correlationKind]; rows[right][left] = pair[correlationKind]
    }
    return rows
  }, [charts, result, correlationKind])
  return <>
    <SectionCard title={text('組合資金曲線', 'Composition equity')} subtitle={text('點擊圖例比較各來源；來源及組合都由 100 起算。', 'Toggle legends to compare sources; all curves start at 100.')}>
      <Plot data={series} layout={makeChartLayout({ yTitle: text('資金指數', 'Equity index'), height: 420, showlegend: true })} config={plotConfig} useResizeHandler style={{ width: '100%' }} />
      <p className="section-subtitle">{text('全期觀測', 'Full observations')} {charts.source_observations} · {text('圖上觀測', 'Chart observations')} {charts.display_observations}。
        {text('圖表顯示密度不影響績效；完整各期資料可在下方逐頁查看或下載。', 'Chart density never affects metrics. Every observation is available in tables and downloads below.')}</p>
    </SectionCard>
    <SectionCard title={text('底層多／空／現金曝險', 'Look-through long / short / cash exposure')}>
      <Plot data={(['long_exposure', 'short_exposure', 'cash_weight'] as const).map((key, i) => ({
        x: charts.equity.map(row => new Date(row.time_ms!).toISOString()), y: charts.equity.map(row => row[key]),
        name: text(...columns[key]), type: 'scatter', mode: 'lines', line: { color: ['#5ad3a2', '#ee7d81', '#e8b97d'][i] },
      }))} layout={makeChartLayout({ height: 300, yaxis: { tickformat: '.0%' } })} config={plotConfig} useResizeHandler style={{ width: '100%' }} />
    </SectionCard>
    <SectionCard title={text('策略相關性', 'Strategy correlations')} actions={<select aria-label={text('相關性種類', 'Correlation measure')} value={correlationKind} onChange={e => setCorrelationKind(e.target.value)}>
      {['pearson', 'spearman', 'joint_loss_frequency', 'joint_drawdown_frequency'].map(key => <option value={key} key={key}>{text(...columns[key])}</option>)}
    </select>}>
      <Plot data={[{ type: 'heatmap', z: matrix, x: result.sources.map((_, i) => String(i + 1)), y: result.sources.map((_, i) => String(i + 1)),
        zmin: correlationKind.includes('frequency') ? 0 : -1, zmax: 1, colorscale: 'RdBu', reversescale: true, hoverongaps: false }]}
        layout={makeChartLayout({ height: 370, xTitle: text('策略編號', 'Source number'), yTitle: text('策略編號', 'Source number') })} config={plotConfig} useResizeHandler style={{ width: '100%' }} />
      <p className="section-subtitle">{text('空白代表未定義；零變異及不足樣本不當作零相關。完整值、樣本數及原因見下方全期相關性表。', 'Blank means undefined, not zero correlation. Exact values, sample counts and reasons are in the correlation table.')}</p>
    </SectionCard>
    {result.config.rolling_pairs.length > 0 && <SectionCard title={text('滾動 Pearson 相關性', 'Rolling Pearson correlation')}>
      {charts.rolling.length ? <Plot data={result.config.rolling_pairs.map(([a, b]) => { const rows = charts.rolling.filter(row => row.left === a && row.right === b); return {
        x: rows.map(row => new Date(Number(row.time_ms)).toISOString()), y: rows.map(row => row.pearson), name: `${a + 1} ↔ ${b + 1}`, type: 'scatter', mode: 'lines',
      } })} layout={makeChartLayout({ height: 300, yaxis: { range: [-1, 1] } })} config={plotConfig} useResizeHandler style={{ width: '100%' }} />
        : <p>{text('尚無符合窗口的可顯示觀測；請檢查完整滾動資料表。', 'No display observations for this window. Check the complete rolling table.')}</p>}
    </SectionCard>}
  </>
}

function ResultTable({ result }: { result: CompositionResult }) {
  const text = useCompositionCopy()
  const [role, setRole] = useState('composition_trade_attribution')
  const [page, setPage] = useState(1)
  const [size, setSize] = useState(10)
  const query = useQuery({ queryKey: ['composition-table', result.run_id, role, page, size],
    queryFn: ({ signal }) => api.compositionTable(result.run_id, role, page, size, signal), gcTime: 0 })
  function cell(key: string, value: Cell) {
    if (value === null) return '—'
    if (['source_index', 'left', 'right'].includes(key)) {
      const index = Number(value), source = result.sources[index]
      return source ? <Link to="/metrics/backtests" search={sourceSearch(source.identity)}>{index + 1}. {source.label}</Link> : String(value)
    }
    if (key.endsWith('_ms')) return utc(Number(value))
    if (key === 'scope') return value === 'closed' ? text('期間內已平倉', 'Closed in period') : value === 'boundary_closed' ? text('跨起點後平倉', 'Boundary closed') : text('終點未平倉', 'Open at end')
    if (key === 'side') return value === 'long' ? text('多頭', 'Long') : value === 'short' ? text('空頭', 'Short') : String(value)
    if (typeof value === 'number') {
      const percent = ['period_return', 'weight', 'long_exposure', 'short_exposure', 'cash_weight', 'net_return', 'joint_loss_frequency', 'joint_drawdown_frequency'].includes(key)
      return `${(value * (percent ? 100 : 1)).toLocaleString(undefined, { maximumFractionDigits: 6 })}${percent ? '%' : ''}`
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
    {query.isPending && <p role="status">{text('正在載入資料…', 'Loading data…')}</p>}
    <div className="composition-table-scroll"><table><thead><tr>{query.data?.columns.map(key => <th key={key}>{columns[key] ? text(...columns[key]) : key}</th>)}</tr></thead>
      <tbody>{query.data?.rows.map((row, i) => <tr key={i}>{query.data.columns.map(key => <td key={key}>{cell(key, row[key])}</td>)}</tr>)}</tbody></table></div>
    {!query.isPending && !query.data?.total_rows && !query.error && <p>{text('此範圍沒有紀錄。', 'No records in this scope.')}</p>}
    {role === 'composition_trade_attribution' && <p className="section-subtitle">{text('金額為研究指數單位；期間新增倉位名義額不是投入本金，也不是回報率分母。', 'Amounts are research-index units. Scaled new-entry notional is not invested capital or a return denominator.')}</p>}
    <CompositionPagination data={query.data} page={page} setPage={setPage} />
  </SectionCard>
}

export function CompositionResultView({ runId }: { runId: string }) {
  const text = useCompositionCopy()
  const query = useQuery({ queryKey: ['composition-result', runId], queryFn: ({ signal }) => api.compositionResult(runId, signal), gcTime: 0 })
  const charts = useQuery({ queryKey: ['composition-charts', runId], queryFn: ({ signal }) => api.compositionCharts(runId, signal), enabled: Boolean(query.data), gcTime: 0 })
  if (query.error) return <SectionCard><p role="alert">{errorText(query.error)}</p></SectionCard>
  if (!query.data) return <p role="status">{text('載入組合結果…', 'Loading composition…')}</p>
  const result = query.data
  return <div className="page-stack" data-testid="composition-result">
    <SectionCard title={result.name} subtitle={`${utc(result.start_time_ms)} → ${utc(result.end_time_ms)}`}>
      <p>{text('共同頻率', 'Aligned period')}：{result.aligned_period.kind === 'fixed' ? `${result.aligned_period.seconds} ${text('秒', 'seconds')}` : `${result.aligned_period.months} ${text('個月', 'months')}`} · {text('完整觀測數', 'Complete observations')}：{result.observation_count}</p>
      <p>{text('未換匯收益指數 · 年化使用完整 UTC 格點（365 日），不是假設 252 個股票交易日。', 'Unconverted return index · Annualization uses the complete UTC grid (365 days), not an assumed 252 equity sessions.')}</p>
      <Metrics values={result.metrics} />
    </SectionCard>
    <SectionCard title={text('來源策略與資金貢獻', 'Sources and cash contribution')}>
      <div className="composition-table-scroll"><table><thead><tr>{[text('策略／參數', 'Source / parameters'), text('初始配置', 'Initial weight'), text('淨盈虧貢獻', 'Net P&L contribution'), text('變異數貢獻', 'Variance contribution')].map(label => <th key={label}>{label}</th>)}</tr></thead>
        <tbody>{result.sources.map((source, i) => <tr key={i}><td><Link to="/metrics/backtests" search={sourceSearch(source.identity)}>{i + 1}. {source.label}</Link>
          <small>{source.identity.candidate_id} · {result.source_currencies[i]}</small></td><td>{result.weights_bps[i] / 100}%</td><td>{result.cumulative_sleeve_pnl[i]?.toLocaleString(undefined, { maximumFractionDigits: 4 })}</td><td>{metricText(result.variance_contributions[i], true)}</td></tr>)}
          <tr><td>{text('外層費用（另計）', 'Outer fees (separate)')}</td><td>—</td><td>-{result.total_rebalance_fees.toLocaleString()}</td><td>{metricText(result.variance_contributions[result.variance_contributions.length - 1], true)}</td></tr></tbody></table></div>
    </SectionCard>
    {charts.error && <SectionCard><p role="alert">{errorText(charts.error)}</p></SectionCard>}
    {charts.data && <ResultCharts charts={charts.data} result={result} />}
    <SectionCard title={text('交易品質：來源交易統計', 'Trade quality: source trades')} subtitle={text('合併共同區間內的完整已平倉交易，不平均各策略勝率。點來源策略可回到原回測。', 'Pools complete closed source trades in the common window, not an average of win rates. Source links return to original backtests.')}>
      <p>{text('已納入交易', 'Included trades')}：{String(result.trade_statistics.included_count)} · {text('跨邊界排除交易', 'Boundary exclusions')}：{String(result.trade_statistics.excluded_boundary_count)}</p>
      <Metrics values={result.trade_statistics} />
    </SectionCard>
    <SectionCard title={text('交易品質：組合資金盈虧', 'Trade quality: funded cash P&L')} subtitle={text('按各期實際配置資金歸屬，與原策略百分比交易勝率不同；未平倉及跨期盈虧分開核對。', 'Attributed using actual sleeve funding, distinct from original source percentage outcomes; open and boundary cycles reconcile separately.')}>
      <Metrics values={result.cash_attribution} />
    </SectionCard>
    <ResultTable result={result} />
  </div>
}

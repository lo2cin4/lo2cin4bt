import { MonthlyReturnHeatmap } from '../components/BacktestAnalysisVisuals'
import { useAppStore } from '../store'
import { useQuery } from '@tanstack/react-query'
import { api } from '../api'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Plot } from '../components/LazyPlot'
import { SectionCard } from '../components/SectionCard'
import { formatTwoDecimals } from '../frontendTruth.js'
import { useCompositionCopy } from './CompositionControls'
import { calendarMatrix } from './compositionModel'
import type { CalendarRow, CompositionPublicResult, CompositionResult } from './compositionModel'

export function CompositionSummaryCharts({ result }: { result: CompositionPublicResult }) {
  const text = useCompositionCopy()
  const language = useAppStore(state => state.language)
  const analysis = result.schema_version === 'strategy_composition_analysis_bundle.v2'
  const loadCalendar = !analysis && Boolean(result.tables.composition_calendar)
  const calendar = useQuery({ queryKey: ['composition-calendar-all', result.run_id], enabled: loadCalendar, gcTime: 0,
    queryFn: async ({ signal }) => {
      const first = await api.compositionTable(result.run_id, 'composition_calendar', 1, 50, signal)
      const pages = Math.ceil(first.total_rows / first.page_size)
      const rest = await Promise.all(Array.from({ length: Math.max(0, pages - 1) }, (_, i) => api.compositionTable(result.run_id, 'composition_calendar', i + 2, 50, signal)))
      return [first, ...rest].flatMap(page => page.rows)
    } })
  const rows: CalendarRow[] = analysis
    ? [...result.monthly_returns.map(row => ({ ...(row as CalendarRow), kind: 'monthly' })), ...result.yearly_returns.map(row => ({ ...(row as CalendarRow), kind: 'yearly' }))]
    : calendar.data || []
  const matrix = calendarMatrix(rows)
  const monthly = matrix.months.map((_, month) => matrix.z.map(year => year[month]))
  const yearly = rows.filter(row => row.kind === 'yearly' && typeof row.period === 'string')
  const hasMonths = matrix.years.length > 0
  const hasYears = yearly.length > 0
  const pending = loadCalendar && calendar.isPending
  return <SectionCard title={text('每月及每年報酬', 'Monthly and annual returns')}>
    {calendar.error && <p role="alert">{text('無法讀取完整日曆資料。', 'Unable to read complete calendar data.')}</p>}
    {pending && <p role="status" className="inline-loading">{text('載入日曆資料…', 'Loading calendar data…')}</p>}
    {!hasMonths && !hasYears && !calendar.error && !pending && <p>{text('未提供', 'Not provided')}</p>}
    {(hasMonths || hasYears) && <div className={hasMonths && hasYears ? 'composition-calendar two-column-chart-grid' : 'composition-calendar'}>
      {hasMonths && <section>
        <h3>{text('月度報酬', 'Monthly returns')}</h3>
        <MonthlyReturnHeatmap language={language} years={matrix.years} values={monthly}
          labels={monthly.map(row => row.map(value => value == null ? '' : formatTwoDecimals(value, true)))} />
      </section>}
      {hasYears && <section>
        <h3>{text('年度報酬', 'Annual returns')}</h3>
        <Plot data={[{
          type: 'bar', x: yearly.map(row => String(row.period)), y: yearly.map(row => row.net_return),
          marker: { color: yearly.map(row => typeof row.net_return === 'number' && row.net_return < 0 ? '#ff9b8d' : '#e8b97d') },
          hovertemplate: '%{x}: %{y:.2%}<extra></extra>',
        }]} layout={makeChartLayout({
          autosize: true, xTitle: text('年份', 'Year'), yTitle: text('報酬', 'Return'),
          xaxis: { type: 'category' }, yaxis: { tickformat: '.0%' },
        })} config={plotConfig} className="plot-card" useResizeHandler style={{ width: '100%', height: '360px' }} />
      </section>}
    </div>}
  </SectionCard>
}

export function CompositionContributionChart({ result }: { result: CompositionResult }) {
  const text = useCompositionCopy()
  const cost = result.total_rebalance_fees ? -result.total_rebalance_fees : 0
  const values = [...result.cumulative_sleeve_pnl, cost]
  const labels = [...result.sources.map(source => source.label), text('再平衡成本', 'Rebalance cost')]
  const categories = result.sources.map((source, index) =>
    (index + 1) + '. ' + (source.label.length > 26 ? source.label.slice(0, 25) + '…' : source.label))
  const min = Math.min(0, ...values)
  const max = Math.max(0, ...values)
  const padding = (max - min || 1) * 0.24
  const height = Math.max(220, result.sources.length * 38 + 120)
  return <SectionCard title={text('各策略的盈虧貢獻', 'Profit contribution by strategy')} subtitle={text('組合起點 100；單位：點。策略間再平衡成本另列。', 'Composition starts at 100; units: points. Rebalancing cost is separate.')}>
    <Plot data={[{
      type: 'bar', orientation: 'h', y: [...categories, labels[labels.length - 1]], x: values,
      text: values.map(value => (value > 0 ? '+' : '') + formatTwoDecimals(value)),
      textposition: 'outside', cliponaxis: false, customdata: labels,
      marker: { color: values.map(value => value < 0 ? '#b66a72' : '#63a58f') },
      hovertemplate: '%{customdata}: %{text} ' + text('點', 'points') + '<extra></extra>',
    }]}
      layout={makeChartLayout({ height, xTitle: text('指數點', 'Index points'), xaxis: { zeroline: true, range: [min - padding, max + padding] }, yaxis: { type: 'category', automargin: true } })}
      config={plotConfig} useResizeHandler style={{ width: '100%', height }} />
  </SectionCard>
}

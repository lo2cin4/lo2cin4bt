import { useQuery } from '@tanstack/react-query'
import { api } from '../api'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Plot } from '../components/LazyPlot'
import { SectionCard } from '../components/SectionCard'
import { useCompositionCopy } from './CompositionControls'
import { calendarMatrix } from './compositionModel'
import type { CalendarRow, CompositionAnalysisResult, CompositionResult } from './compositionModel'

export function CompositionSummaryCharts({ result }: { result: CompositionResult | CompositionAnalysisResult }) {
  const text = useCompositionCopy()
  const analysis = result.schema_version === 'strategy_composition_analysis_bundle.v2'
  const calendar = useQuery({ queryKey: ['composition-calendar-all', result.run_id], enabled: !analysis && Boolean(result.tables.composition_calendar), gcTime: 0,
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
  const yearly = rows.filter(row => row.kind === 'yearly' && typeof row.period === 'string')
  return <>
    <SectionCard title={text('每月及每年報酬', 'Monthly and annual returns')}>
      {calendar.error && <p role="alert">{text('無法讀取完整日曆資料。', 'Unable to read complete calendar data.')}</p>}
      {!analysis && calendar.isPending && <p role="status">{text('載入日曆資料…', 'Loading calendar data…')}</p>}
      {matrix.years.length > 0 && <Plot data={[{ type: 'heatmap', x: matrix.months, y: matrix.years, z: matrix.z, colorscale: [[0, '#a14f54'], [0.5, '#27313a'], [1, '#438d70']], zmid: 0, colorbar: { tickformat: '.0%' }, hoverongaps: false, hovertemplate: '%{y}-%{x}: %{z:.2%}<extra></extra>' }]}
        layout={makeChartLayout({ height: Math.max(230, matrix.years.length * 36 + 100), xaxis: { type: 'category' }, yaxis: { type: 'category' } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: Math.max(230, matrix.years.length * 36 + 100) }} />}
      {yearly.length > 0 && <Plot data={[{ type: 'bar', x: yearly.map(row => String(row.period)), y: yearly.map(row => row.net_return), marker: { color: '#e8b97d' }, hovertemplate: '%{x}: %{y:.2%}<extra></extra>' }]}
        layout={makeChartLayout({ height: 260, xaxis: { type: 'category' }, yaxis: { tickformat: '.0%' } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: 260 }} />}
    </SectionCard>
    {!analysis && <SectionCard title={text('來源貢獻', 'Source contribution')} subtitle={text('研究指數單位；策略間再平衡成本另列。', 'Research-index units; inter-strategy rebalance cost is separate.')}>
      <Plot data={[{ type: 'bar', orientation: 'h', y: [...result.sources.map((_, i) => text(`來源 ${i + 1}`, `Source ${i + 1}`)), text('再平衡成本', 'Rebalance cost')], x: [...result.cumulative_sleeve_pnl, -result.total_rebalance_fees], marker: { color: '#e8b97d' }, hovertemplate: '%{y}: %{x:.2f}<extra></extra>' }]}
        layout={makeChartLayout({ height: Math.max(220, result.sources.length * 38 + 120), yaxis: { type: 'category', automargin: true } })} config={plotConfig} useResizeHandler style={{ width: '100%', height: Math.max(220, result.sources.length * 38 + 120) }} />
    </SectionCard>}
  </>
}

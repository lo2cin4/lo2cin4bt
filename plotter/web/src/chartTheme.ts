type AxisConfig = Record<string, unknown>
type LayoutConfig = Record<string, unknown>

const CHAMPAGNE = '#e8b97d'
const TEXT_MAIN = '#f5f2eb'
const TEXT_DIM = '#a8a29e'
const AXIS_TITLE_FONT = { color: CHAMPAGNE, size: 13 }
const AXIS_TICK_FONT = { color: TEXT_DIM, size: 11 }
const GRID_COLOR = 'rgba(232, 185, 125, 0.08)'
const AXIS_LINE_COLOR = 'rgba(232, 185, 125, 0.24)'

export const plotConfig = { displaylogo: false, responsive: true }

export function makeChartLayout(options: {
  xTitle?: string
  yTitle?: string
  xaxis?: AxisConfig
  yaxis?: AxisConfig
  margin?: Record<string, number>
  legend?: LayoutConfig
  [key: string]: unknown
} = {}) {
  const {
    xTitle, yTitle, xaxis = {}, yaxis = {}, margin = { l: 64, r: 24, t: 24, b: 58 },
    legend, ...rest
  } = options
  const horizontalLegend = legend?.orientation === 'h' && rest.showlegend !== false
  return {
    template: 'plotly_dark',
    paper_bgcolor: 'rgba(5, 7, 10, 0)',
    plot_bgcolor: 'rgba(11, 12, 16, 0.82)',
    font: { color: TEXT_MAIN, family: 'Inter, Noto Sans TC, Segoe UI, sans-serif' },
    margin: horizontalLegend
      ? { ...margin, t: Math.max(margin.t ?? 0, 44), r: Math.max(margin.r ?? 0, 32) }
      : margin,
    // Keep chart controls clear of the legend when it wraps across the top.
    ...(horizontalLegend && { modebar: { orientation: 'v' } }),
    hovermode: 'closest',
    hoverlabel: {
      bgcolor: 'rgba(13, 14, 18, 0.96)',
      bordercolor: 'rgba(232, 185, 125, 0.48)',
      font: { color: TEXT_MAIN, size: 12 },
    },
    legend: {
      font: { color: TEXT_DIM, size: 11 },
      bgcolor: 'rgba(0, 0, 0, 0)',
      ...legend,
      // Anchor above the plot so Plotly can expand the top margin for wrapped rows.
      ...(horizontalLegend && { x: 0, xanchor: 'left', y: 1.02, yanchor: 'bottom' }),
    },
    xaxis: {
      title: xTitle ? { text: xTitle, font: AXIS_TITLE_FONT, standoff: 10 } : undefined,
      tickfont: AXIS_TICK_FONT,
      gridcolor: GRID_COLOR,
      linecolor: AXIS_LINE_COLOR,
      zerolinecolor: 'rgba(232, 185, 125, 0.22)',
      automargin: true,
      ...xaxis,
    },
    yaxis: {
      title: yTitle ? { text: yTitle, font: AXIS_TITLE_FONT, standoff: 10 } : undefined,
      tickfont: AXIS_TICK_FONT,
      gridcolor: GRID_COLOR,
      linecolor: AXIS_LINE_COLOR,
      zerolinecolor: 'rgba(232, 185, 125, 0.22)',
      automargin: true,
      ...yaxis,
    },
    ...rest,
  }
}

import { lazy, Suspense } from 'react'
import type { ComponentType } from 'react'

export function privateTradeRows(rows: any[], mosaic: boolean, universe?: string[]) {
  if (!mosaic) return rows
  const assets = universe ?? [...new Set(rows.map((row) => String(row.Asset ?? row.asset ?? row.Symbol ?? row.symbol ?? '-')))].sort()
  return rows.map((row) => {
    const redacted = `Asset ${assets.indexOf(String(row.Asset ?? row.asset ?? row.Symbol ?? row.symbol ?? '-')) + 1}`
    const next: Record<string, unknown> = { ...row, Asset: redacted }
    if ('asset' in row) next.asset = redacted
    if ('Symbol' in row) next.Symbol = redacted
    if ('symbol' in row) next.symbol = redacted
    return next
  })
}

function resolvePlotlyComponent(module: any): ComponentType<any> {
  let candidate = module
  while (candidate && typeof candidate === 'object' && 'default' in candidate) {
    candidate = candidate.default
  }
  return candidate as ComponentType<any>
}

const loadPlotlyChart = () =>
  import('./plotlyBundle').then((module) => ({
    default: resolvePlotlyComponent(module),
  }))

const PlotlyChart = lazy(loadPlotlyChart)

export function preloadPlotly() {
  void loadPlotlyChart()
}

export function Plot(props: any) {
  return (
    <Suspense fallback={<div className="chart-loading" />}>
      <PlotlyChart {...props} />
    </Suspense>
  )
}

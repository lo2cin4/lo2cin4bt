import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import type { ComponentType } from 'react'
import { useMobileMemberEmbed } from '../memberEmbed'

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

let plotlyRequest: Promise<{ default: ComponentType<any> }> | undefined
const loadPlotlyChart = () =>
  plotlyRequest ??= import('./plotlyBundle').then((module) => ({
    default: resolvePlotlyComponent(module),
  }))

const PlotlyChart = lazy(loadPlotlyChart)

export function preloadPlotly() {
  void loadPlotlyChart()
}

export function Plot({ defer = false, ...props }: any) {
  const compact = useMobileMemberEmbed()
  const slot = useRef<HTMLDivElement>(null)
  const delayed = defer || props.className === 'trade-analysis-plot'
  const capture = typeof window !== 'undefined' && new URLSearchParams(window.location.search).get('captureScreenshot') === '1'
  const [visible, setVisible] = useState(() => !delayed || capture || typeof IntersectionObserver === 'undefined')

  useEffect(() => {
    if (visible || !slot.current) return
    const observer = new IntersectionObserver(entries => {
      if (entries.some(entry => entry.isIntersecting)) {
        setVisible(true)
        observer.disconnect()
      }
    }, { rootMargin: '200px' })
    observer.observe(slot.current)
    return () => observer.disconnect()
  }, [visible])

  const style = delayed ? { ...props.style, height: '320px' } : props.style
  const pending = <div className="chart-loading" style={{height: style?.height}} />
  const config = compact ? { ...props.config, displayModeBar: false } : props.config
  const chart = <Suspense fallback={pending}><PlotlyChart {...props} config={config} style={style} /></Suspense>
  return delayed ? <div ref={slot} className="trade-plot-slot" style={{height:style.height}}>
    {visible || capture ? chart : pending}
  </div> : chart
}

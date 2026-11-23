import type { ComponentType } from 'react'
import createPlotlyComponentModule from 'react-plotly.js/factory'
import PlotlyModule from 'plotly.js/lib/core'
// Built-in trace from plotly.js/lib/core: scatter
// Add any new Plotly trace type below (1 import + 1 entry in Plotly.register).
import bar from 'plotly.js/lib/bar'
import candlestick from 'plotly.js/lib/candlestick'
import contour from 'plotly.js/lib/contour'
import heatmap from 'plotly.js/lib/heatmap'
import histogram from 'plotly.js/lib/histogram'
import pie from 'plotly.js/lib/pie'
import waterfall from 'plotly.js/lib/waterfall'

function resolveDefault<T>(module: any): T {
  let candidate = module
  while (candidate && typeof candidate === 'object' && 'default' in candidate) {
    candidate = candidate.default
  }
  return candidate as T
}

const Plotly = resolveDefault<any>(PlotlyModule)
const createPlotlyComponent = resolveDefault<(plotly: any) => ComponentType<any>>(createPlotlyComponentModule)

Plotly.register([
  resolveDefault(bar),
  resolveDefault(candlestick),
  resolveDefault(contour),
  resolveDefault(heatmap),
  resolveDefault(histogram),
  resolveDefault(pie),
  resolveDefault(waterfall),
])

const PlotComponent = createPlotlyComponent(Plotly)

export default PlotComponent

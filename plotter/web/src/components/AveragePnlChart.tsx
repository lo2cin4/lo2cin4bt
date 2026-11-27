import { Plot } from './LazyPlot'
import { makeChartLayout, plotConfig } from '../chartTheme'

export function AveragePnlChart({ win, loss, percent, title, language }: {
  win?: number | null; loss?: number | null; percent?: boolean; title: string; language: 'en' | 'zh-Hant'
}) {
  const zh = language === 'zh-Hant'
  const values = [win, loss]
  if (!values.some(value => value != null)) return null
  const format = percent ? '.2%' : ',.2f'
  return <section className="trade-analysis-panel trade-board-main" data-chart="average-pnl"><header className="trade-analysis-header"><h3>{title}</h3></header>
    <Plot data={[{type:'bar', orientation:'h', x:values, y:zh ? ['平均獲利','平均虧損'] : ['Average win','Average loss'],
      marker:{color:['#63a58f','#cf8881']}, text:values.map(v => v == null ? '—' : percent ? (v*100).toFixed(2)+'%' : v.toFixed(2)), textposition:'auto',
      hovertemplate:'%{y} · %{x:'+format+'}<extra></extra>'}]}
      layout={makeChartLayout({height:320, xaxis:{tickformat:format, rangemode:'tozero'}, yaxis:{autorange:'reversed',automargin:true}, margin:{l:75,r:15,t:8,b:35}})}
      config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:320}} />
  </section>
}

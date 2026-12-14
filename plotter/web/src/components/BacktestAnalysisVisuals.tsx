import type { ReactNode } from 'react'
import { Plot } from './LazyPlot'
import { makeChartLayout, plotConfig } from '../chartTheme'

type Callbacks = { onRendered?: () => void; onError?: () => void }
type Language = 'en' | 'zh-Hant'
type DisplayMetric = { label: ReactNode; value: ReactNode; tone?: string; testId?: string }

export const equityPlotStyle = { width: '100%', height: '320px' }

export function DrawdownSummary({maximum,opening,terminal,period,average,recovery}:{
  maximum:DisplayMetric; opening:DisplayMetric; terminal:DisplayMetric; period:DisplayMetric; average:DisplayMetric; recovery:DisplayMetric
}) {
  const metric=(item:DisplayMetric)=><div className="metric-card compact"><div className="metric-label">{item.label}</div><div className={`metric-value ${item.tone || ''}`} data-testid={item.testId}>{item.value}</div></div>
  return <section className="drawdown-metrics"><div className="drawdown-summary"><div className="drawdown-primary">{metric(maximum)}</div>
    <div className="drawdown-equity">{metric(opening)}<span aria-hidden="true">→</span>{metric(terminal)}</div>{metric(period)}</div>
    <div className="drawdown-secondary">{metric(average)}{metric(recovery)}</div></section>
}

export function DrawdownChart({ x, y, hoverText, range, trough, language, timeLabel, onRendered, onError }: Callbacks & {
  x: string[]; y: Array<number | null>; hoverText?: string[]; range?: [string, string]; trough?: { x: string; y: number; text?: string }; language: Language; timeLabel?: string
}) {
  const text = (zh: string, en: string) => language === 'zh-Hant' ? zh : en
  const traces: any[] = [{type:'scatter',mode:'lines',name:text('回撤','Drawdown'),x,y,text:hoverText,
    hovertemplate:hoverText ? '%{x}<br>%{y:.2%}<br>%{text}<extra></extra>' : '%{x}<br>%{y:.2%}<extra></extra>',connectgaps:false}]
  if (trough) {
    traces.push({type:'scatter',mode:'markers',name:text('最大回撤谷底','Maximum drawdown trough'),
      x:[trough.x],y:[trough.y],text:trough.text ? [trough.text] : undefined,
      marker:{color:'#ff6b6b',size:9,line:{color:'#ffffff',width:1.5}},
      hovertemplate:trough.text ? '%{text}<extra></extra>' : `${text('最大回撤谷底','Maximum drawdown trough')}<br>%{x}<br>%{y:.2%}<extra></extra>`})
  }
  return <Plot onInitialized={onRendered} onUpdate={onRendered} onError={onError}
    data={traces}
    layout={makeChartLayout({autosize:true,xTitle:timeLabel || text('日期','Date'),yTitle:text('回撤','Drawdown'),yaxis:{tickformat:'.0%'},
      showlegend:Boolean(trough),
      shapes:range ? [{type:'rect',xref:'x',yref:'paper',x0:range[0],x1:range[1],y0:0,y1:1,fillcolor:'rgba(255,107,107,0.14)',line:{color:'rgba(255,107,107,0.42)',width:1},layer:'below'}] : []})}
    config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'280px'}} />
}

export function MonthlyReturnHeatmap({years,months,values,labels,hover,language,onRendered,onError}:Callbacks & {
  years:string[]; months?:string[]; values:Array<Array<number|null>>; labels?:string[][]; hover?:string[][]; language:Language
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const monthLabels = months ?? ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'].map((name, i) => text(`${i + 1}月`, name))
  return <Plot onInitialized={onRendered} onUpdate={onRendered} onError={onError}
    data={[{type:'heatmap',x:years,y:monthLabels,z:values,text:labels,hovertext:hover,
      hovertemplate:hover?'%{hovertext}<extra></extra>':`%{y} %{x}<br>${text('報酬','Return')} %{z:.1%}<extra></extra>`,
      texttemplate:labels && years.length<=6?'%{text}':'',hoverongaps:false,zmid:0,
      colorscale:[[0,'#ff9b8d'],[0.5,'#1b1d26'],[1,'#7ae0a4']],colorbar:{tickformat:'.0%',title:{text:text('報酬','Return')}}}]}
    layout={makeChartLayout({autosize:true,xTitle:text('年份','Year'),yTitle:text('月份','Month'),xaxis:{type:'category'},yaxis:{type:'category'},margin:{l:70,r:70,t:24,b:58}})}
    config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'360px'}} />
}

export function TradeSummary({ items, basis, fullWidth }: { items: Array<{key:string;label:ReactNode;value:ReactNode;testId?:string;title?:string;tone?:string}>; basis:ReactNode; fullWidth?: boolean }) {
  return <div className="trade-quality-primary trade-analysis-panel trade-board-main" style={{order:1,gridColumn:fullWidth?'1 / -1':undefined,gridTemplateColumns:'repeat(2,minmax(0,1fr))'}}>
    <p className="trade-board-counts">{basis}</p>
    {items.map(item=><div className="trade-primary-stat" key={item.key} data-testid={item.testId}><div className="metric-label">{item.label}</div><div className={`metric-value ${item.tone || ''}`} title={item.title}>{item.value}</div></div>)}
  </div>
}

import { InfoHint } from './InfoHint'
import { Plot } from './LazyPlot'
import { makeChartLayout, plotConfig } from '../chartTheme'

export function SharedTradeOutcome({ completed, winning, losing, flat, total, language, onRendered, onError, intervals }: {
  completed: number; winning: number; losing: number; flat: number; total?: number | null;
  language: 'en' | 'zh-Hant'; onRendered: () => void; onError: () => void; intervals?: boolean
}) {
  const text = (zh: string, en: string) => language === 'zh-Hant' ? zh : en
  const intervalLabel = text('組合區段','Portfolio intervals')
  return <div className={`trade-analysis-panel trade-board-outcome trade-board-main${intervals?' iv-outcome':''}`} style={{order:intervals?3:2}}>
    <header className="trade-analysis-header"><h3>{text('勝負分佈','Trade outcomes')} <InfoHint label={intervals ? intervalLabel : text('交易筆數','Trade counts')} body={intervals ? `${intervalLabel}: ${completed}` : `${text('全部保存交易／已平倉交易','All saved trades / completed trades')}: ${total ?? text('未提供','Not provided')} / ${completed}`} /></h3></header>
    {completed>0 ? <div data-testid="trade-report-outcome-donut"><Plot
      onInitialized={()=>onRendered()} onUpdate={()=>onRendered()} onError={onError}
      data={[{type:'pie',hole:0.6,sort:false,labels:[text('勝','Winning')+' '+winning,text('負','Losing')+' '+losing,text('平','Breakeven')+' '+flat],
        values:[winning,losing,flat],marker:{colors:['#57b79d','#de7281','#8b97aa']},
        textinfo:'percent',textposition:'inside',hovertemplate:'%{label} · %{percent:.2%}<extra></extra>'}]}
      layout={makeChartLayout({autosize:true,margin:{l:16,r:16,t:12,b:16},showlegend:false})}
      config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'240px'}} /><p className="trade-analysis-note">{text('勝','Winning')} {winning} · {text('負','Losing')} {losing} · {text('平','Breakeven')} {flat}</p></div>
      : <p data-testid="trade-report-outcome-unavailable">{intervals ? `${intervalLabel}: 0` : text('沒有已平倉交易，暫無勝負分佈圖。','No completed trades; the outcome chart is unavailable.')}</p>}
    </div>
}

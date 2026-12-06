import type { ReactNode } from 'react'
import {AnalysisFlow} from './AnalysisDiagram'
import {metricTone} from './metricPresentation'

import { InfoHint } from './InfoHint'
import type {AccountTradeReport} from '../api'
import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'
import {percentageAnalysis,percentageReason} from './perpetualPercentage'

function returnSampleBins(samples: number[]) {
  let low = Infinity
  let high = -Infinity
  for (const value of samples) {
    if (!Number.isFinite(value)) continue
    low = Math.min(low, value)
    high = Math.max(high, value)
  }
  if (!Number.isFinite(low)) return {start:0,end:.01,size:.01}
  const target = Math.max(.01, (high-low)/Math.min(20,Math.max(5,Math.ceil(Math.sqrt(samples.length)))))
  const magnitude = 10 ** Math.floor(Math.log10(target))
  const size = ([1,2,5,10].find(step=>step*magnitude>=target) ?? 10) * magnitude
  const start = Math.floor(low/size + 1e-10)*size
  const end = (Math.floor(high/size + 1e-10)+1)*size
  return {start,end,size}
}

export function SharedReturnHistogram({histogram,samples,language,onRendered,onError,basisLabel,countLabel}:{histogram?:Array<{lower_fraction:number;upper_fraction:number;count:number}>;samples?:number[];language:'en'|'zh-Hant';onRendered:()=>void;onError:()=>void;basisLabel?:string;countLabel?:string}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const percent=(n:number)=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(n)
  if (samples) {
    const bins = returnSampleBins(samples)
    return <Plot onInitialized={onRendered} onUpdate={onRendered} onError={onError}
      data={[{type:'histogram', x:samples, xbins:bins, autobinx:false, marker:{color:'#e1b12c'},
        xhoverformat:'.2%', hovertemplate:language==='zh-Hant'?'[%{x}]：%{y:,d} 筆<extra></extra>':'[%{x}]: %{y:,d} trades<extra></extra>'}]}
      layout={makeChartLayout({autosize:true,xTitle:basisLabel || text('交易報酬百分比區間','Trade return percentage range'),yTitle:countLabel || text('已平倉交易數','Completed trade count'),
        xaxis:{tickformat:bins.size<.01?'.2%':'.0%',tick0:0,dtick:bins.size*Math.max(1,Math.ceil((bins.end-bins.start)/bins.size/7))},
        shapes:[{type:'line',x0:0,x1:0,y0:0,y1:1,xref:'x',yref:'paper',line:{color:'#a8a29e',width:1,dash:'dot'}}],margin:{l:60,r:20,t:20,b:65}})}
      config={plotConfig} className="trade-analysis-plot" useResizeHandler />
  }
  const bins=histogram || []
  return <Plot
        onInitialized={()=>onRendered()} onUpdate={()=>onRendered()} onError={onError}
        data={[{type:'bar',x:bins.map((_,i)=>i),y:bins.map(b=>b.count),marker:{color:'#e1b12c'},customdata:bins.map(b=>percent(b.lower_fraction)+' → '+percent(b.upper_fraction)),hovertemplate:language==='zh-Hant'?'[%{customdata}]：%{y:,d} 筆<extra></extra>':'[%{customdata}]: %{y:,d} trades<extra></extra>'}]}
        layout={makeChartLayout({autosize:true,xTitle:text('淨報酬百分比區間','Net return percentage range'),yTitle:text('已平倉交易數','Completed trade count'),
          yaxis:{dtick:Math.max(...bins.map(row=>row.count),0)<=5 ? 1 : undefined},
          xaxis:{type:'linear',tickmode:'array',tickvals:bins.map((_,i)=>i).filter(i=>i===0||i===bins.length-1||i%Math.ceil(bins.length/4)===0),
            ticktext:bins.filter((_,i)=>i===0||i===bins.length-1||i%Math.ceil(bins.length/4)===0).map(b=>percent(b.lower_fraction)),tickangle:0,automargin:true},margin:{l:60,r:20,t:20,b:65}})}
        config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'340px'}} />
}

/** Display native aggregates only. Audit samples and page rows never enter these charts. */
export function PerpetualPercentageAnalysis({report,language,onRendered,onError,verifiedSourceHashes,renderStats}:{
  report:AccountTradeReport;verifiedSourceHashes?:string[];language:'en'|'zh-Hant';onRendered:(kind:'percentage'|'acf')=>void;onError:()=>void
  renderStats?: (stats: ReactNode) => ReactNode
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const p=percentageAnalysis(report,verifiedSourceHashes)
  const percent=(n:number)=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(n)
  const signedPercent=(n:number)=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2,signDisplay:'exceptZero'}).format(n)
  const cash=report.schema_version==='cash_trade_report.v1'
  const acf=p.available && p.acf.available?p.acf:null
  const bandTraces=acf?[1,-1].map(sign=>({type:'scatter' as const,mode:'lines' as const,name:(sign>0?'+':'−')+text('參考帶','Reference band'),
    x:acf.points.map(v=>v.lag),y:acf.points.map(()=>sign*acf.reference_band),line:{dash:'dash' as const}})):[]
  const method=<details className="trade-analysis-method trade-board-percent-method" style={{order:10,gridColumn:'1 / -1'}} data-testid="trade-percentage-method"><summary>{text('計算方式','Calculation method')}</summary>
    <AnalysisFlow label={text('單筆交易報酬計算','Single-trade return calculation')} operators={['÷','→']} steps={[
      text('已實現淨損益','Realized net PnL'),
      cash?text('實際開倉成交毛額','Actual opening gross consideration'):text('實際開倉部分名義本金','Actual opening-part notional'),
      text('單筆已平倉交易報酬','Single completed-trade return'),
    ]}/><p className="muted">{cash?text('淨損益扣費；非帳戶、含股息或保證金報酬。','After fees; not account, dividend-inclusive or margin return.'):text('含費用及資金費；非保證金或年化報酬。','Includes fees and funding; not margin or annualized return.')}</p></details>
  const heading = <header className="trade-analysis-header"><h3>{text('已平倉交易報酬','Completed trade returns')} <InfoHint label={text('交易報酬計算方式','Trade return basis')} body={text('每筆淨損益除以開倉成交金額；非年化或帳戶總報酬。','Per trade: net PnL / opening consideration; not annualized or account return.')} /></h3>
      {p.available && <p className="trade-analysis-population" data-testid="trade-percentage-population">{text(`已平倉 ${p.completed_count} 筆 · 成交 ${p.fill_row_count} 筆`,`${p.completed_count} completed trades · ${p.fill_row_count} fills`)}</p>}
    </header>
  const stats = p.available ? <div className="trade-analysis-comparison trade-board-percent-stats" style={{display:'contents'}}>
        <div className="trade-analysis-stat"><div className="metric-label">{text('平均盈利報酬','Mean winning return')} <InfoHint label={text('平均盈利報酬','Mean winning return')} body={text('盈利交易平均報酬。','Mean winning trade return.')} /></div><strong className={metricTone('avg_trade_return',p.mean_winning_fraction)} title={String(p.mean_winning_fraction)} data-testid="trade-percentage-mean-win">{p.mean_winning_fraction===null?text('未提供：沒有盈利交易','Not provided: no winning trades'):signedPercent(p.mean_winning_fraction)}</strong></div>
        <div className="trade-analysis-stat"><div className="metric-label">{text('平均虧損報酬','Mean losing return')} <InfoHint label={text('平均虧損報酬','Mean losing return')} body={text('虧損交易平均報酬。','Mean losing trade return.')} /></div><strong className={metricTone('avg_trade_return',p.mean_losing_fraction)} title={String(p.mean_losing_fraction)} data-testid="trade-percentage-mean-loss">{p.mean_losing_fraction===null?text('未提供：沒有虧損交易','Not provided: no losing trades'):signedPercent(p.mean_losing_fraction)}</strong></div>
      </div> : null
  return <div className="trade-analysis trade-analysis-returns" style={{display:'contents'}} data-testid="trade-percentage-analysis">
    {renderStats ? renderStats(stats) : stats}
    {!p.available ? <><div style={{order:8,gridColumn:'1 / -1'}}>{heading}</div>{method}<p className="trade-board-percent-unavailable" style={{order:9,gridColumn:'1 / -1'}} data-testid="trade-percentage-unavailable">{text('未提供：','Not provided: ')}{percentageReason(p.reason,language)}</p></> : <>
    {method}
      <div className="trade-analysis-grid" style={{display:'contents'}}>
      <section className="trade-analysis-panel trade-board-percent-hist trade-board-main" style={{order:3}}>{heading}
      {p.histogram.length ? <div data-testid="trade-percentage-histogram"><SharedReturnHistogram histogram={p.histogram} language={language} onRendered={() => onRendered('percentage')} onError={onError} />
      </div> : <p>{percentageReason('no_completed_cycles',language)}</p>}
      </section>
      <section className="trade-analysis-panel trade-board-acf trade-board-main" style={{order:6}}><header className="trade-analysis-header"><h4>{text('交易報酬關聯','Trade-return association')} <InfoHint label={text('交易報酬自相關','Trade-return autocorrelation')} body={(cash?text('跨資產平倉按時間排序；同時平倉按帳本次序。間隔以交易筆數計，非日數。','Cross-asset closes; ties: verified ledger order. Lag: trades, not days.'):text('按平倉次序比較交易報酬。','Returns by closing order.'))+text('近 1 同向、-1 反向；不證明有效。',' Near 1: positive, -1: negative; not proof of validity.')} /></h4>{p.acf.available && <p className="trade-analysis-note" title={String(p.acf.available?p.acf.reference_band:undefined)} data-testid="trade-percentage-acf-band">{text('參考帶','Reference band')} <InfoHint label={text('自相關參考帶','Autocorrelation reference band')} body={text('參考範圍內外皆不足以判定統計顯著性。','Inside or outside alone does not establish significance.')} />: ±{p.acf.reference_band.toFixed(2)}</p>}</header>
      {p.acf.available ? <>

        <div data-testid="trade-percentage-acf"><Plot onInitialized={()=>onRendered('acf')} onUpdate={()=>onRendered('acf')} onError={onError}
          data={[{type:'bar',name:'ACF',x:p.acf.points.map(v=>v.lag),y:p.acf.points.map(v=>v.correlation),hovertemplate:'lag %{x}: %{y:.2f}<extra></extra>'},
            ...bandTraces]}
          layout={makeChartLayout({autosize:true,xTitle:text('相隔交易筆數','Lag in closing order'),yTitle:text('相關係數','Correlation'),xaxis:{dtick:1},yaxis:{range:[-1,1]},margin:{l:60,r:20,t:45,b:50},legend:{orientation:'h',x:0,y:1.16}})}
          config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'340px'}} /></div>
      </> : <p data-testid="trade-percentage-acf-unavailable">{text('交易報酬關聯未提供：','Trade-return association unavailable: ')}{percentageReason(p.acf.reason,language)}</p>}
      </section>
      </div>

    </>}
  </div>
}

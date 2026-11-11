import {AnalysisFlow} from './AnalysisDiagram'
import {metricTone} from './metricPresentation'

import { InfoHint } from './InfoHint'
import type {AccountTradeReport} from '../api'
import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'
import {percentageAnalysis,percentageReason} from './perpetualPercentage'

export function SharedReturnHistogram({histogram,language,onRendered,onError}:{histogram:Array<{lower_fraction:number;upper_fraction:number;count:number}>;language:'en'|'zh-Hant';onRendered:()=>void;onError:()=>void}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const percent=(n:number)=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(n)
  return <Plot
        onInitialized={()=>onRendered()} onUpdate={()=>onRendered()} onError={onError}
        data={[{type:'bar',x:histogram.map((_,i)=>i),y:histogram.map(b=>b.count),customdata:histogram.map(b=>percent(b.lower_fraction)+' → '+percent(b.upper_fraction)),hovertemplate:'%{customdata}<br>%{y}<extra></extra>'}]}
        layout={makeChartLayout({autosize:true,xTitle:text('淨報酬百分比區間','Net return percentage range'),yTitle:text('已平倉交易數','Completed trade count'),
          yaxis:{dtick:Math.max(...histogram.map(row=>row.count),0)<=5 ? 1 : undefined},
          xaxis:{type:'linear',tickmode:'array',tickvals:histogram.map((_,i)=>i).filter(i=>i===0||i===histogram.length-1||i%Math.ceil(histogram.length/4)===0),
            ticktext:histogram.filter((_,i)=>i===0||i===histogram.length-1||i%Math.ceil(histogram.length/4)===0).map(b=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(b.lower_fraction)),tickangle:0,automargin:true},margin:{l:60,r:20,t:20,b:65}})}
        config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'340px'}} />
}

/** Display native aggregates only. Audit samples and page rows never enter these charts. */
export function PerpetualPercentageAnalysis({report,language,onRendered,onError,verifiedSourceHashes}:{
  report:AccountTradeReport;verifiedSourceHashes?:string[];language:'en'|'zh-Hant';onRendered:(kind:'percentage'|'acf')=>void;onError:()=>void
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
    ]}/><p className="muted">{cash?text('淨損益已扣費用；不是帳戶總報酬、含股息總報酬或保證金報酬。','Net PnL includes fees; not account, total-dividend or margin returns.'):text('淨損益含費用及資金費；不是保證金報酬或年化。','Net PnL includes fees and funding; not margin returns or annualized returns.')}</p></details>
  const heading = <header className="trade-analysis-header"><h3>{text('已平倉交易報酬','Completed trade returns')} <InfoHint label={text('交易報酬計算方式','Trade return basis')} body={text('每筆已平倉交易以開倉成交金額為基準，計入保存的淨損益。這是交易報酬，未年化，也不是帳戶總報酬。','Each completed trade uses opening consideration as its basis and saved net PnL. These trade returns are not annualized or account total returns.')} /></h3>
      {p.available && <p className="trade-analysis-population" data-testid="trade-percentage-population">{text(`已平倉 ${p.completed_count} 筆 · 成交 ${p.fill_row_count} 筆`,`${p.completed_count} completed trades · ${p.fill_row_count} fills`)}</p>}
    </header>
  return <div className="trade-analysis trade-analysis-returns" style={{display:'contents'}} data-testid="trade-percentage-analysis">


    {!p.available ? <><div style={{order:8,gridColumn:'1 / -1'}}>{heading}</div>{method}<p className="trade-board-percent-unavailable" style={{order:9,gridColumn:'1 / -1'}} data-testid="trade-percentage-unavailable">{text('未提供：','Not provided: ')}{percentageReason(p.reason,language)}</p></> : <>
      <div className="trade-analysis-comparison trade-board-percent-stats" style={{display:'contents'}}>
        <div className="trade-analysis-stat"><div className="metric-label">{text('平均盈利報酬','Mean winning return')} <InfoHint label={text('平均盈利報酬','Mean winning return')} body={text('只取已平倉且報酬為正的交易，計算其百分比報酬平均。','Mean percentage return of completed trades with positive returns.')} /></div><strong className={metricTone('avg_trade_return',p.mean_winning_fraction)} title={String(p.mean_winning_fraction)} data-testid="trade-percentage-mean-win">{p.mean_winning_fraction===null?text('未提供：沒有盈利交易','Not provided: no winning trades'):signedPercent(p.mean_winning_fraction)}</strong></div>
        <div className="trade-analysis-stat"><div className="metric-label">{text('平均虧損報酬','Mean losing return')} <InfoHint label={text('平均虧損報酬','Mean losing return')} body={text('只取已平倉且報酬為負的交易，計算其百分比報酬平均。','Mean percentage return of completed trades with negative returns.')} /></div><strong className={metricTone('avg_trade_return',p.mean_losing_fraction)} title={String(p.mean_losing_fraction)} data-testid="trade-percentage-mean-loss">{p.mean_losing_fraction===null?text('未提供：沒有虧損交易','Not provided: no losing trades'):signedPercent(p.mean_losing_fraction)}</strong></div>
      </div>
    {method}
      <div className="trade-analysis-grid" style={{display:'contents'}}>
      <section className="trade-analysis-panel trade-board-percent-hist trade-board-main" style={{order:3}}>{heading}
      {p.histogram.length ? <div data-testid="trade-percentage-histogram"><SharedReturnHistogram histogram={p.histogram} language={language} onRendered={() => onRendered('percentage')} onError={onError} />
      </div> : <p>{percentageReason('no_completed_cycles',language)}</p>}
      </section>
      <section className="trade-analysis-panel trade-board-acf trade-board-main" style={{order:6}}><header className="trade-analysis-header"><h4>{text('交易報酬關聯','Trade-return association')} <InfoHint label={text('交易報酬自相關','Trade-return autocorrelation')} body={text('比較平倉順序中相隔幾筆交易的報酬關聯。接近 1 表示同向，接近 -1 表示反向；這張圖不能證明策略有效。','Compares returns separated by a number of completed trades. Near 1 means positive association and near -1 negative association; this chart does not establish strategy validity.')} /></h4>{p.acf.available && <p className="trade-analysis-note" title={String(p.acf.available?p.acf.reference_band:undefined)} data-testid="trade-percentage-acf-band">{text('參考帶','Reference band')} <InfoHint label={text('自相關參考帶','Autocorrelation reference band')} body={text('用於觀察相關係數的參考範圍；超出或未超出都不能單獨作為統計顯著性的判決。','A reference range for correlations; being inside or outside it alone is not a statistical significance verdict.')} />: ±{p.acf.reference_band.toFixed(2)}</p>}</header>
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

import {useMemo,useState} from 'react'
import {cashTargetPlans,cashPlanReason,sampleCashTargetPlans} from './cashTargetPlanModel'
import {SectionCard} from './SectionCard'
import {InfoHint} from './InfoHint'
import {ResultSource} from './ResultSources'
import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'

export function CashTargetPlans({audit,verified,language}:{audit:unknown;verified:boolean;language:'en'|'zh-Hant'}) {
  const plans=useMemo(()=>verified?cashTargetPlans(audit):[],[audit,verified])
  const chartPlans=useMemo(()=>sampleCashTargetPlans(plans),[plans])
  const assets=useMemo(()=>[...new Set(plans.flatMap(plan=>Object.keys(plan.targetWeights)))].sort(),[plans])
  const [page,setPage]=useState(1),[pageSize,setPageSize]=useState(10)
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  if(!verified || !plans.length)return null
  const pages=Math.ceil(plans.length/pageSize),current=Math.min(page,pages)
  const visible=plans.slice((current-1)*pageSize,current*pageSize)
  return <SectionCard title={text('目標配置與調整計畫','Allocation plans')}
    subtitle={text('計畫目標，非實際成交或曝險。','Targets, not fills/exposure.')}>
    <InfoHint label={text('分組','Grouping')} body={text('同日同因同權重合併；不同計畫保留，不含成交／准入。','Group equal session/reason/targets; exclude fills/admissions.')} />
    <h3>{text('計畫目標權重隨時間','Planned weights')}</h3>
    <p>{text('圖示','Chart')}: {chartPlans.length} / {plans.length} · {chartPlans.length<plans.length ? text('均勻取樣，保留首末','Uniform sample incl. endpoints') : text('全量','All')} · {text('全量精確來源見表；缺值留空。','All/exact: table; missing: gaps.')}</p>
    <Plot data={assets.map(asset=>({type:'scatter',mode:'lines',name:asset,
      x:chartPlans.map(plan=>plan.session),y:chartPlans.map(plan=>plan.targetWeights[asset]??null),
      connectgaps:false,line:{shape:'hv'},
      hovertemplate:'%{x}<br>%{fullData.name}: %{y:.2%}<extra></extra>'}))}
      layout={makeChartLayout({yaxis:{tickformat:'.2%'}})}
      config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'320px'}} />
    <div className="data-table-wrap paged-table-wrap" style={{maxHeight:'24rem',overflow:'auto'}}>
      <table className="data-table"><thead><tr>
        <th>{text('交易日','Session')}</th><th>{text('原因','Reason')}</th><th>{text('目標配置','Targets')}</th>
      </tr></thead><tbody>{visible.map((plan,index)=><tr key={(current-1)*pageSize+index}>
        <td>{plan.session}</td><td title={plan.reason}>{cashPlanReason(plan.reason,language)}</td>
        <td title={JSON.stringify(plan.sourceRows.map(row=>row.selection))}>{Object.entries(plan.targetWeights).map(([asset,value])=><div key={asset}>{asset} {(value*100).toFixed(2)}%</div>)}</td>
      </tr>)}</tbody></table>
    </div>
    <div className="pagination-row"><label>{text('每頁計畫 ','Plans per page ')}<select className="text-input text-input-compact" value={pageSize} onChange={event=>{setPageSize(Number(event.target.value));setPage(1)}}>{[10,20,50].map(size=><option key={size} value={size}>{size}</option>)}</select></label>
      <span>{current} / {pages}</span>{[-1,1].map(direction=><button key={direction} className="ghost-button" disabled={direction<0?current<=1:current>=pages} onClick={()=>setPage(current+direction)}>{direction<0?text('上一頁','Previous'):text('下一頁','Next')}</button>)}
    </div>
    <ResultSource label={text('當頁原始來源','Page sources')} data={{plans:visible,totalPlans:plans.length,page:current,pageSize}} />
  </SectionCard>
}
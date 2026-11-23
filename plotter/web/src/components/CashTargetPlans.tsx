import {useMemo,useState} from 'react'
import {cashTargetPlans,cashPlanReason,cashPlanTime,sampleCashTargetPlans,cashTargetPlanTraces} from './cashTargetPlanModel'
import {SectionCard} from './SectionCard'
import {InfoHint} from './InfoHint'

import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'

export function CashTargetPlans({audit,verified,language}:{audit:unknown;verified:boolean;language:'en'|'zh-Hant'}) {
  const plans=useMemo(()=>verified?cashTargetPlans(audit):[],[audit,verified])
  const chartPlans=useMemo(()=>sampleCashTargetPlans(plans),[plans])
  const ticks=sampleCashTargetPlans(chartPlans,8).map(plan=>chartPlans.indexOf(plan))
  const [page,setPage]=useState(1),[pageSize,setPageSize]=useState(10)
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  if(!verified || !plans.length)return null
  const pages=Math.ceil(plans.length/pageSize),current=Math.min(page,pages)
  const visible=plans.slice((current-1)*pageSize,current*pageSize)
  return <SectionCard title={text('配置調整','Allocation adjustments')}>
    <div className="allocation-layout"><div className="allocation-table">
    <div className="data-table-wrap paged-table-wrap" >
      <table className="data-table"><thead><tr>
        <th>{text('交易日','Session')}</th><th>{text('原因','Reason')}</th><th>{text('目標配置','Targets')}</th>
      </tr></thead><tbody>{visible.map((plan,index)=><tr key={(current-1)*pageSize+index}>
        <td title={cashPlanTime(plan.preparedAt,true)}>{plan.session}{plan.preparedAt && <><br/>{cashPlanTime(plan.preparedAt)}</>}</td><td title={plan.reason}>{cashPlanReason(plan.reason,language)}</td>
        <td><div className="allocation-targets">{Object.entries(plan.targetWeights).map(([asset,value])=><span key={asset}>{asset} {(value*100).toFixed(2)}%</span>)}</div></td>
      </tr>)}</tbody></table>
    </div>
    <div className="pagination-row"><label>{text('每頁計畫 ','Plans per page ')}<select className="text-input text-input-compact" value={pageSize} onChange={event=>{setPageSize(Number(event.target.value));setPage(1)}}>{[10,20,50].map(size=><option key={size} value={size}>{size}</option>)}</select></label>
      <span>{current} / {pages}</span>{[-1,1].map(direction=><button key={direction} className="ghost-button" disabled={direction<0?current<=1:current>=pages} onClick={()=>setPage(current+direction)}>{direction<0?text('上一頁','Previous'):text('下一頁','Next')}</button>)}
    </div>
    </div><div className="allocation-chart">    <h3>{text('目標持倉比例','Target position weights')} <InfoHint label={text('計畫顯示','Plan display')} body={text(`目標非實際持倉；受成交、費用及資金影響。同日同時同因同權重合併。圖 ${chartPlans.length}／${plans.length} 筆，取樣保留首末；表列全部。`,`Targets differ from holdings affected by fills, costs and capital. Equal session/time/reason/targets are grouped. Chart ${chartPlans.length}/${plans.length} retains endpoints; table: all.`)} /></h3>
    <Plot data={cashTargetPlanTraces(chartPlans,language)}
      layout={makeChartLayout({barmode:'relative',xaxis:{tickvals:ticks,ticktext:ticks.map(index=>chartPlans[index].session)},yaxis:{tickformat:'.2%'}})}
      config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'320px'}} />
    </div></div>

  </SectionCard>
}

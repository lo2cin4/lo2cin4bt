type PresentationLanguage = 'en' | 'zh-Hant'

type StrategySummary = Record<string, any>

/** Read only the explicitly saved step grammar; never fill operands from a name. */
function savedStepFields(detail: unknown): Record<string,string> | null {
  if(typeof detail!=='string') return null
  const result:Record<string,string>={}
  for(const part of detail.split(';')) {
    const match=/^\s*([^:]+):\s*(.+?)\s*$/.exec(part)
    if(!match) return null
    const key=match[1].trim().toLowerCase().replace(/_/g,' ')
    if(key in result) return null
    result[key]=match[2]
  }
  return result
}

export function savedStrategySummaryValue(summary:StrategySummary,key:string,language:PresentationLanguage):string|undefined {
  const zh=language==='zh-Hant',raw=String(summary?.[key]||'').trim()
  const steps=Array.isArray(summary?.logic_steps)?summary.logic_steps:[]
  const kind=(step:any,name:string)=>String(step?.kind||'').toLowerCase()===name
  if(key==='entry_rule'||key==='exit_rule') {
    const label=key==='entry_rule'?'entry':'exit'
    const signals=steps.filter((step:any)=>kind(step,'signal')&&String(step.label).toLowerCase()===label)
    const fields=signals.length===1?savedStepFields(signals[0].detail):null
    const op=fields?.op?.toLowerCase().replace(/_/g,' ')
    if(fields && ['crosses above','crosses below'].includes(op||'') && fields.field && fields['right field']) {
      const fieldName=(value:string)=>{
        const normalize=(s:string)=>s.trim().toLowerCase().replace(/_/g,' ')
        const labels=steps.filter((step:any)=>kind(step,'indicator')&&typeof step.label==='string'&&normalize(step.label)===normalize(value))
        return labels.length===1?labels[0].label:value
      }
      const left=fieldName(fields.field),right=fieldName(fields['right field'])
      return zh?`${left} ${op==='crosses above'?'向上穿越':'向下穿越'} ${right}`:`${left} ${op} ${right}`
    }
    if(/\bcross(?:es)?[ _](?:above|below)\b/i.test(raw)||/crosses (?:above|below)/.test(op||'')
      || signals.length>0 && (!fields||!fields.field||!fields.op) || /(?:->|→)\s*$/.test(raw)) {
      return zh?'保存的訊號資料不足，無法提供完整規則':'Saved signal evidence is insufficient for a complete rule'
    }
  }
  if(key==='execution_label' && raw.toLowerCase()==='timeline') {
    const actions=steps.filter((step:any)=>kind(step,'action'))
    const descriptions=actions.map((step:any)=>{
      const fields=savedStepFields(step.detail)
      if(!fields?.signal||!fields.action||!fields['execution timing']) return null
      const timing=fields['execution timing']
      const after=/^(\d+) bars? after signal at (open|close)$/.exec(timing)
      const scheduled=timing==='current session close (pre-scheduled initialization or rebalance)'
      if(!after&&!scheduled) return null
      const action=fields.action.toLowerCase().replace(/_/g,' ')
      const names:Record<string,string>={enter:'入場',exit:'出場','apply position decision':'套用持倉決策','set target weights':'套用目標權重'}
      const label=zh?`${names[action]||fields.action}（${fields.signal}）`:`${fields.action} (${fields.signal})`
      const when=after?(zh?`訊號後第 ${after[1]} 根 K 線${after[2]==='open'?'開盤':'收盤'}`:timing)
        :(zh?'當期交易時段收盤（預先排定的初始化或再平衡）':timing)
      return `${label}: ${when}`
    })
    if(descriptions.length && descriptions.every(Boolean)) return descriptions.join(zh?'；':'; ')
    return zh?'已保存時間序列模式，但缺少完整動作執行時點':'Timeline mode saved; complete action timing was not provided'
  }
  return undefined
}

/** Configured rate formatting only; raw config/source is never changed. */
export function configuredCostSummary(value:string,language:PresentationLanguage):string {
  const names:Record<string,[string,string]>={
    'transaction cost':['交易成本','transaction cost'],slippage:['滑價','slippage'],
    'short borrow rate annual':['年化融券費率','annual short borrow rate'],
  }
  return value.replace(/\b(transaction[_ ]cost|slippage|short[_ ]borrow[_ ]rate[_ ]annual)\s*[:=]\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)(?![\w.%])/gi,(raw,key:string,rate:string)=>{
    const number=Number(rate)
    if(!Number.isFinite(number)) return raw
    const label=names[key.toLowerCase().replace(/_/g,' ')][language==='zh-Hant'?0:1]
    return `${label}: ${new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(number)}`
  })
}

export function eventTimeLabel(
  summary: StrategySummary,
  isEventStrategy: boolean,
  language: PresentationLanguage,
): string {
  if (!isEventStrategy) return language === 'zh-Hant' ? '時間' : 'Time'
  const timezone = String(
    summary?.timezone || summary?.time_context?.session?.timezone || '',
  ).trim()
  if (!timezone) return language === 'zh-Hant' ? '事件時間' : 'Event Time'
  return language === 'zh-Hant' ? `時間 (${timezone})` : `Time (${timezone})`
}

export function formatRatePercent(value: unknown): string {
  const numeric = Number(value)
  if (value === null || value === undefined || value === '' || !Number.isFinite(numeric)) return '-'
  const [whole, fraction = ''] = (numeric * 100).toFixed(4).split('.')
  const trimmedFraction = fraction.replace(/0+$/, '')
  return `${whole}.${trimmedFraction.padEnd(2, '0')}%`
}

export function localizeExecutionSummary(
  key: string,
  value: string,
  language: PresentationLanguage,
): string {
  if (language !== 'zh-Hant') return value
  if (key === 'execution_label' && value === 'first open strictly after decision availability; IOC market') {
    return '訊號已可用之後的首個開盤；即時成交，未成交部分取消'
  }
  if (key === 'entry_rule' || key === 'exit_rule') {
    return value
      .replace(/: long\b/g, '：做多')
      .replace(/: short\b/g, '：做空')
      .replace(/: flat\b/g, '：空倉')
      .replace(/missing: keep current position/g, '缺少訊號：保持現有持倉')
      .replace(/: keep current position/g, '：保持現有持倉')
      .replace(/hold current filled position until target changes/g, '目標改變前保持實際已成交的持倉')
      .replace(/reapply target at each decision/g, '每次訊號重新套用目標持倉')
      .replace(/;/g, '；')
  }
  if (key === 'cost_label') {
    return value
      .replace(/fixed fee (\d+) money atoms/g, '固定手續費 $1 金額最小單位')
      .replace(/fee (\d+) bps/g, '手續費 $1 基點')
      .replace(/slippage (\d+) bps/g, '滑價 $1 基點')
      .replace(/funding from recorded events/g, '資金費按歷史紀錄計算')
      .replace(/;/g, '；')
  }
  return value
}

export function removePositionStateDefaultWeight(detail: string): string {
  if (!/\bmethod: position state\b/i.test(detail)) return detail
  return detail
    .replace(/;\s*target weight:\s*[^;]+/i, '')
    .trim()
}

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

/** Caller must bind both summaries to the selected run; candidate fields remain authoritative. */
export function supplementStrategyRuleEvidence(detail:StrategySummary,overview:StrategySummary):StrategySummary {
  const result={...overview,...detail}
  const saved=Array.isArray(overview.logic_steps)?overview.logic_steps:[]
  const selected=Array.isArray(detail.logic_steps)?detail.logic_steps:[]
  const key=(step:any)=>`${String(step?.kind||'').toLowerCase()}:${String(step?.label||'').toLowerCase()}`
  const complete=(step:any)=>{
    if(typeof step?.detail!=='string'||!step.detail.trim()||/\bNone\b/.test(step.detail))return false
    const fields=savedStepFields(step.detail),op=fields?.op?.toLowerCase().replace(/_/g,' ')
    return !op||!['gt','lt','gte','lte','eq','crosses above','crosses below'].includes(op)
      || Boolean(fields?.field&&(fields['right field']||fields.value))
  }
  result.logic_steps=selected.map((step:any)=>complete(step)?step:saved.find((source:any)=>key(source)===key(step)&&complete(source))||step)
  for(const step of saved)if(!result.logic_steps.some((selected:any)=>key(selected)===key(step)))result.logic_steps.push(step)
  for(const field of ['entry_rule','exit_rule']) {
    const raw=String(detail[field]||'').trim()
    if(!raw||/\bNone\b|(?:->|→)\s*$/.test(raw)||raw==='Replaced or resized at next rebalance') {
      if(typeof overview[field]==='string')result[field]=overview[field]
    }
  }
  return result
}

export function savedStrategySummaryValue(summary:StrategySummary,key:string,language:PresentationLanguage):string|undefined {
  const zh=language==='zh-Hant',raw=String(summary?.[key]||'').trim()
  const steps=Array.isArray(summary?.logic_steps)?summary.logic_steps:[]
  const normalize=(value:string)=>value.trim().toLowerCase().replace(/_/g,' ')
  const kind=(step:any,name:string)=>normalize(String(step?.kind||''))===name
  const missing=zh?'保存步驟未提供完整規則':'Saved steps do not provide a complete rule'
  const operand=(value:string)=>{
    const text=value.replace(/^parameter\s+/i,zh?'參數 ':'parameter ')
    const indicators=steps.filter((step:any)=>kind(step,'indicator')&&normalize(String(step.label))===normalize(value))
    return indicators.length===1?String(indicators[0].label):text
  }
  const actionDescription=(step:any)=>{
    const fields=savedStepFields(step.detail)
    if(!fields?.signal||!fields.action||!fields['execution timing'])return null
    const timing=fields['execution timing']
    const after=/^([a-zA-Z_][\w]*|\d+) bars? after signal at (open|close)$/.exec(timing)
    const current=/^current session (open|close) \((pre-scheduled initialization or rebalance|calendar event known before session)\)$/.exec(timing)
    if(!after&&!current)return null
    const names:Record<string,string>={enter:'入場',exit:'出場',flatten:'平倉','apply position decision':'套用持倉決策','set target weights':'套用目標權重'}
    const name=names[normalize(fields.action)]||fields.action
    const when=after?(zh?`訊號後第 ${operand(after[1])} 根 K 線${after[2]==='open'?'開盤':'收盤'}`:timing)
      :(zh?`當期交易時段${current![1]==='open'?'開盤':'收盤'}（預先排定）`:timing)
    return {fields,text:zh?`${name}：${when}${fields.weights?'；權重：'+fields.weights:''}`:`${fields.action}: ${when}${fields.weights?'; weights: '+fields.weights:''}`}
  }
  if(key==='entry_rule'||key==='exit_rule') {
    const label=key==='entry_rule'?'entry':'exit'
    const signals=steps.filter((step:any)=>kind(step,'signal')&&normalize(String(step.label))===label)
    const fields=signals.length===1?savedStepFields(signals[0].detail):null
    const op=normalize(fields?.op||'')
    if(fields && ['crosses above','crosses below','gt','lt','gte','lte','eq'].includes(op) && fields.field && (fields['right field']||fields.value)) {
      const operators:Record<string,string>={'crosses above':'向上穿越','crosses below':'向下穿越',gt:'大於',lt:'小於',gte:'大於或等於',lte:'小於或等於',eq:'等於'}
      return `${operand(fields.field)} ${zh?operators[op]:op} ${operand(fields['right field']||fields.value)}`
    }
    if(fields && op==='calendar.nth weekday of month' && fields.ordinal && fields.weekday) {
      const weekday:Record<string,string>={monday:'星期一',tuesday:'星期二',wednesday:'星期三',thursday:'星期四',friday:'星期五',saturday:'星期六',sunday:'星期日'}
      const day=weekday[normalize(fields.weekday)]||operand(fields.weekday)
      return zh?`${/^parameter\s/i.test(fields.ordinal)||/^parameter\s/i.test(fields.weekday)?`每月按序位（${operand(fields.ordinal)}）與星期（${day}）選定交易日`:`每月第 ${operand(fields.ordinal)} 個${day}`}${fields.months?'；月份：'+fields.months:''}`:`Nth weekday of month: ${fields.ordinal}, ${fields.weekday}; months: ${fields.months||'not provided'}`
    }
    if(op==='session.same session close')return zh?'同一交易時段收盤出場':'Exit at the same session close'
    if(key==='exit_rule') {
      const actions=steps.filter((step:any)=>kind(step,'action')).map(actionDescription).filter(Boolean)
      const exits=actions.filter((action:any)=>normalize(action.fields.action)==='exit'||normalize(action.fields.action)==='flatten'
        || action.fields.signal==='entry' && /(?:^|[,;]\s*)[A-Z0-9-]+ 0%$/.test(action.fields.weights||''))
      if(exits.length)return exits.map((action:any)=>action.text).join(zh?'；':'; ')
    }
    if(signals.length && !fields || /\bNone\b|(?:->|→)\s*$|\bcross(?:es)?[ _](?:above|below)\b/i.test(raw))return missing
  }
  if(key==='execution_label') {
    if(normalize(raw)==='timeline') {
      const actions=steps.filter((step:any)=>kind(step,'action')).map(actionDescription)
      if(actions.length&&actions.every(Boolean))return actions.map((action:any)=>action.text).join(zh?'；':'; ')
      return zh?'已保存執行步驟，但部分時點未提供':'Execution steps saved; some timing is unavailable'
    }
    if(normalize(raw)==='signal close for next bar') {
      const fields=savedStepFields(steps.find((step:any)=>kind(step,'execution'))?.detail)
      const prices:Record<string,string>={'next open':'下一根 K 線開盤價','close to close':'收盤價'}
      return zh?`訊號於收盤確認，下一根 K 線執行${fields?.price&&prices[fields.price]?'；價格：'+prices[fields.price]:''}`:'Signal confirmed at close; execute on the next bar'
    }
  }
  if((key==='entry_rule'||key==='exit_rule') && /\bNone\b/i.test(raw))return missing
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

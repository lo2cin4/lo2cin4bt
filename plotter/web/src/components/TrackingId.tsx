import { useState } from 'react'
import { shortTrackingId } from './resultPresentation'

export function TrackingId({value,language,onSelect}: {value:string;language:'en'|'zh-Hant';onSelect?:()=>void}) {
  const [copied,setCopied]=useState(false)
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  return <span className="tracking-id" data-testid="tracking-id">
    {onSelect?<button type="button" className="inline-action-button" title={value} onClick={onSelect}>{shortTrackingId(value)}</button>:<code title={value}>{shortTrackingId(value)}</code>}
    <button type="button" className="inline-action-button" data-testid="copy-full-fill-id"
      title={text('複製完整模擬追蹤編號，非交易所成交號','Copy full simulation tracking ID, not an exchange fill ID')}
      onClick={async event=>{event.stopPropagation();try{await navigator.clipboard.writeText(value);setCopied(true)}catch{setCopied(false)}}}>
      {copied?text('已複製','Copied'):text('複製完整','Copy full')}
    </button>
  </span>
}

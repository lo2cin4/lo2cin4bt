import {createContext,useContext,useMemo,useState,type ReactNode} from 'react'
import {createPortal} from 'react-dom'
import {useAppStore} from '../store'

const SourceContext=createContext<{target:HTMLDivElement|null;open:boolean}|null>(null)

/** One deferred audit disclosure; individual panels keep ownership of their saved data. */
export function ResultSources({children}:{children:ReactNode}) {
  const language=useAppStore(state=>state.language)
  const [target,setTarget]=useState<HTMLDivElement|null>(null),[open,setOpen]=useState(false)
  const value=useMemo(()=>({target,open}),[target,open])
  return <SourceContext.Provider value={value}>{children}<details className="result-advanced-sources" style={{border:'1px solid var(--panel-border)',borderRadius:12,padding:16}} onToggle={event=>setOpen(event.currentTarget.open)} data-testid="result-advanced-sources">
    <summary>{language==='zh-Hant'?'進階來源與精確原值':'Advanced sources and exact values'}</summary>
    <div ref={setTarget} style={{maxHeight:'36rem',overflow:'auto',overflowWrap:'anywhere'}} />
  </details></SourceContext.Provider>
}

export function ResultSource({label,data}:{label:string;data:unknown}) {
  const context=useContext(SourceContext)
  const [open,setOpen]=useState(false)
  const content=()=> <details data-testid="result-source" open={open} onToggle={event=>{if(event.target===event.currentTarget)setOpen(event.currentTarget.open)}} style={{border:'1px solid var(--panel-border)',borderRadius:8,padding:12,marginBlock:12}}><summary>{label}</summary>{open?<pre style={{whiteSpace:'pre-wrap',overflowWrap:'anywhere',maxHeight:'none',overflow:'visible'}}>{JSON.stringify(data,null,2)}</pre>:null}</details>
  return context ? context.open&&context.target ? createPortal(content(),context.target) : null
    : <div style={{maxHeight:'36rem',overflow:'auto'}}>{content()}</div>
}

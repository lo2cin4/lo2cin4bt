import {createContext,useContext,useMemo,useState,type ReactNode} from 'react'
import {createPortal} from 'react-dom'
import {useAppStore} from '../store'

const SourceContext=createContext<{target:HTMLDivElement|null;open:boolean}|null>(null)

/** One deferred audit disclosure; individual panels keep ownership of their saved data. */
export function ResultSources({children}:{children:ReactNode}) {
  const language=useAppStore(state=>state.language)
  const [target,setTarget]=useState<HTMLDivElement|null>(null),[open,setOpen]=useState(false)
  const value=useMemo(()=>({target,open}),[target,open])
  return <SourceContext.Provider value={value}>{children}<details className="result-advanced-sources" onToggle={event=>setOpen(event.currentTarget.open)} data-testid="result-advanced-sources">
    <summary>{language==='zh-Hant'?'進階來源與精確原值':'Advanced sources and exact values'}</summary>
    <div ref={setTarget} style={{maxHeight:'36rem',overflow:'auto',overflowWrap:'anywhere'}} />
  </details></SourceContext.Provider>
}

export function ResultSource({label,data}:{label:string;data:unknown}) {
  const context=useContext(SourceContext)
  const [open,setOpen]=useState(false)
  const content=()=> <section><h3>{label}</h3><pre style={{whiteSpace:'pre-wrap',overflowWrap:'anywhere',maxHeight:'24rem',overflow:'auto'}}>{JSON.stringify(data,null,2)}</pre></section>
  return context ? context.open&&context.target ? createPortal(content(),context.target) : null
    : <details onToggle={event=>setOpen(event.currentTarget.open)}><summary>{label}</summary>{open?content():null}</details>
}

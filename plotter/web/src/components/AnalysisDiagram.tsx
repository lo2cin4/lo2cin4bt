import type {ReactNode} from 'react'

/** Ordered explanatory steps only; callers supply saved-data definitions. */
export function AnalysisFlow({steps,label,operators=[]}:{steps:ReactNode[];label:string;operators?:string[]}) {
  return <ol className="analysis-flow" aria-label={label}>{steps.map((step,index)=><li key={index}>{index>0 && <span className="analysis-flow-operator" aria-hidden="true">{operators[index-1]||'→'}</span>}<span className="analysis-flow-step">{step}</span></li>)}</ol>
}

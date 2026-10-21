import { PropsWithChildren, type ReactNode } from 'react'

type Props = PropsWithChildren<{
  title?: string
  subtitle?: ReactNode
  actions?: ReactNode
  captureId?: string
  captureState?: 'loading' | 'ready' | 'unavailable' | 'error'
  captureReason?: string
}>

export function SectionCard({ title, subtitle, actions, captureId, captureState, captureReason, children }: Props) {
  const hasHeader = Boolean(title || subtitle || actions)
  return (
    <section className="section-card" data-screenshot-section={captureId}
      data-capture-state={captureId ? captureState : undefined} data-capture-reason={captureId ? captureReason : undefined}>
      {hasHeader ? (
        <div className="section-header">
          <div>
            {title ? <div className="section-title">{title}</div> : null}
            {subtitle ? <div className="section-subtitle">{subtitle}</div> : null}
          </div>
          {actions ? <div className="section-actions">{actions}</div> : null}
        </div>
      ) : null}
      <div className="section-body">{children}</div>
    </section>
  )
}

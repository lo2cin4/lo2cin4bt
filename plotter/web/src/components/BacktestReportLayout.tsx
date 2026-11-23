import type { ReactNode } from 'react'
import { SectionCard } from './SectionCard'

type Props = {
  performance: ReactNode
  price?: ReactNode
  riskReturns?: ReactNode
  trades?: ReactNode
  allocationExtras?: ReactNode
  records?: ReactNode
  className?: string
  nativeIdentity?: { runId: string; candidateId: string }
  captureRiskTrades?: boolean
}

export function BacktestPerformance({ summary, curve, benchmark, language, subtitle, actions }: { summary: ReactNode; curve?: ReactNode; benchmark?: ReactNode; language: 'en' | 'zh-Hant'; subtitle?: ReactNode; actions?: ReactNode }) {
  return <SectionCard title={language === 'zh-Hant' ? '策略績效' : 'Strategy performance'} subtitle={subtitle} actions={actions}>
    {summary}{(curve || benchmark) && <div className="cash-performance-board backtest-performance-board"><div className="cash-performance-curve" style={benchmark ? undefined : {gridColumn:"1/-1"}}>{curve}</div>{benchmark}</div>}
  </SectionCard>
}

export function BacktestIdentity({ language, title, subtitle, children, testId }: { language: 'en' | 'zh-Hant'; title: ReactNode; subtitle?: ReactNode; children?: ReactNode; testId?: string }) {
  return <div className="snapshot-identity-card" data-testid={testId}>
    <div className="snapshot-eyebrow">{language === 'zh-Hant' ? '目前選取' : 'Current selection'}</div>
    <div className="snapshot-strategy-title" data-private-strategy>{title}</div>
    {subtitle && <div className="snapshot-strategy-subtitle" data-private-strategy>{subtitle}</div>}
    {children && <div className="snapshot-meta-grid">{children}</div>}
  </div>
}

/** Owns report order; callers retain their own validated data and unavailable states. */
export function BacktestReportLayout({ performance, price, riskReturns, trades, allocationExtras, records, className = '', nativeIdentity, captureRiskTrades }: Props) {
  return <div className={`page-stack backtest-analysis-page ${className}`.trim()} data-testid={nativeIdentity ? 'perpetual-result' : undefined} data-capture-run-id={nativeIdentity?.runId} data-capture-candidate-id={nativeIdentity?.candidateId}>
    {performance}{price}{captureRiskTrades ? <div className="screenshot-section-group" data-screenshot-section="metrics2">{riskReturns}{trades}</div> : <>{riskReturns}{trades}</>}{allocationExtras}{records}
  </div>
}

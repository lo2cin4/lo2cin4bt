import type { ReactNode } from 'react'
import type { Paged } from './compositionModel'
import { useCallback } from 'react'
import { useAppStore } from '../store'

export function useCompositionCopy() {
  const zh = useAppStore(state => state.language) === 'zh-Hant'
  return useCallback((chinese: string, english: string) => zh ? chinese : english, [zh])
}
export function CompositionPagination({ data, page, setPage }: {
  data?: Paged<unknown>; page: number; setPage: (page: number) => void
}) {
  const text = useCompositionCopy()
  const pages = Math.max(1, Math.ceil((data?.total_rows || 0) / (data?.page_size || 10)))
  if (pages <= 1) return null
  const start = Math.max(1, Math.min(page - 2, pages - 4))
  return <div className="pagination-row composition-pagination">
    <button type="button" className="ghost-button" disabled={page <= 1} onClick={() => setPage(page - 1)}>{text('上一頁', 'Previous')}</button>
    {Array.from({ length: Math.min(5, pages) }, (_, i) => start + i).map(n =>
      <button type="button" key={n} className="ghost-button" aria-label={text(`第 ${n} 頁`, `Page ${n}`)} aria-current={page === n ? 'page' : undefined}
        onClick={() => setPage(n)}>{n}</button>)}
    <span>{page} / {pages} · {data?.total_rows || 0} {text('筆', 'rows')}</span>
    <button type="button" className="ghost-button" disabled={page >= pages} onClick={() => setPage(page + 1)}>{text('下一頁', 'Next')}</button>
  </div>
}

export function AllocationMeter({ total, actions }: { total: number | null; actions?: ReactNode }) {
  const text = useCompositionCopy()
  return <div className="allocation-meter trade-analysis-panel" aria-live="polite">
          <div className="benchmark-return-heading"><span>{text('配置合計', 'Total allocation')}</span><strong className="metric-value">{total === null ? '—' : `${total / 100}%`}</strong>{actions}</div>
          <div className="job-stage-meter" aria-hidden="true"><div className="job-stage-meter-fill" style={{backgroundColor:total !== null && total > 10000 ? 'var(--tone-negative, #e49386)' : undefined, transform: `scaleX(${Math.min(total ?? 0, 10000) / 10000})`}} /></div>
          <small>{total === null ? text('請檢查配置比例', 'Check weights') : total === 10000 ? text('已全數分配', 'Fully allocated') : total < 10000 ? text(`待分配 ${(10000-total)/100}%`, `${(10000-total)/100}% available`) : text(`超出 ${(total-10000)/100}%`, `${(total-10000)/100}% over`)}</small>
        </div>
}

export function CompositionSubmitFooter({ missing, onReview }: { missing: string[]; onReview: () => void }) {
  const text = useCompositionCopy()
  return <footer className="composition-allocation-footer" data-testid="composition-allocation-footer">
    <p className="section-subtitle" aria-live="polite">{missing.length > 0 && <>{text('尚需', 'Still needed')}：{missing.join('；')}</>}</p>
    <button className="primary-button" type="button" disabled={missing.length > 0} onClick={onReview}>{text('檢查並確認配置', 'Review allocation')}</button>
  </footer>
}

export function CompositionChoice<T extends string>({ label, value, onChange, options, disabled }: {
  label: string; value: T; onChange: (value: T) => void; options: [T, string][]; disabled: boolean
}) {
  return <div className="composition-choice">
    <span>{label}</span>
    <div role="group" className="segmented-control" aria-label={label}>
      {options.map(([key, caption]) => <button key={key} className="subnav-link" type="button" aria-pressed={value === key}
        disabled={disabled} onClick={() => onChange(key)}>{caption}</button>)}
    </div>
  </div>
}

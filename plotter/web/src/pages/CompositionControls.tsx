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
    <button type="button" disabled={page <= 1} onClick={() => setPage(page - 1)}>{text('上一頁', 'Previous')}</button>
    {Array.from({ length: Math.min(5, pages) }, (_, i) => start + i).map(n =>
      <button type="button" key={n} aria-label={text(`第 ${n} 頁`, `Page ${n}`)} aria-current={page === n ? 'page' : undefined}
        onClick={() => setPage(n)}>{n}</button>)}
    <span>{page} / {pages} · {data?.total_rows || 0} {text('筆', 'rows')}</span>
    <button type="button" disabled={page >= pages} onClick={() => setPage(page + 1)}>{text('下一頁', 'Next')}</button>
  </div>
}

export function AllocationMeter({ total }: { total: number | null }) {
  const text = useCompositionCopy()
  return <div className="allocation-meter trade-analysis-panel" aria-live="polite">
          <div className="benchmark-return-heading"><span>{text('配置合計', 'Total allocation')}</span><strong className="metric-value">{total === null ? '—' : `${total / 100}%`}</strong></div>
          <div className="job-stage-meter" aria-hidden="true"><div className="job-stage-meter-fill" style={{backgroundColor:total !== null && total > 10000 ? 'var(--tone-negative, #e49386)' : undefined, width: `${Math.min(total ?? 0, 10000) / 100}%`}} /></div>
          <small>{total === null ? text('請檢查配置比例', 'Check weights') : total === 10000 ? text('已全數分配', 'Fully allocated') : total < 10000 ? text(`待分配 ${(10000-total)/100}%`, `${(10000-total)/100}% available`) : text(`超出 ${(total-10000)/100}%`, `${(total-10000)/100}% over`)}</small>
        </div>
}

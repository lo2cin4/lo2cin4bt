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

import { useEffect, useRef, useState } from 'react'
import { api, AppApiError } from '../api'
import { SectionCard } from '../components/SectionCard'
import { useCompositionCopy } from './CompositionControls'

export function CompositionMetricExportControls({ runId }: { runId: string }) {
  const text = useCompositionCopy()
  const active = useRef<AbortController | null>(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [done, setDone] = useState(false)
  useEffect(() => () => { active.current?.abort() }, [])

  async function download(surface: 'export' | 'ai-readable') {
    if (active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true); setError(''); setDone(false)
    try {
      const data = await api.compositionMetricExport(runId, surface, controller.signal)
      if (controller.signal.aborted) return
      const url = URL.createObjectURL(new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' }))
      const link = document.createElement('a')
      try {
        link.href = url
        link.download = surface === 'export' ? 'composition-metrics.json' : 'composition-ai-data.json'
        document.body.appendChild(link)
        link.click()
      } finally {
        link.remove()
        URL.revokeObjectURL(url)
      }
      setDone(true)
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause instanceof AppApiError
        ? cause.detail : text('下載失敗，請稍後重試。', 'Download failed. Please retry.'))
    } finally {
      active.current = null
      if (!controller.signal.aborted) setBusy(false)
    }
  }

  return <SectionCard title={text('指標匯出與 AI 資料', 'Metric export and AI data')}>
    <p>{text('下載此保存契約的全部指標、缺值原因及公式定義。AI 資料僅為本機 JSON，不會傳送至外部服務。',
      'Download every metric, unavailable reason and formula definition in this saved contract. AI data is local JSON; nothing is sent to an external service.')}</p>
    <button type="button" disabled={busy} onClick={() => void download('export')}>{text('匯出指標 JSON', 'Export metrics JSON')}</button>
    <button type="button" disabled={busy} onClick={() => void download('ai-readable')}>{text('下載 AI 結構化資料', 'Download structured AI data')}</button>
    {busy && <p role="status">{text('正在驗證保存資料…', 'Verifying saved data…')}</p>}
    {done && <p role="status">{text('已準備下載。', 'Download prepared.')}</p>}
    {error && <p role="alert">{error}</p>}
  </SectionCard>
}

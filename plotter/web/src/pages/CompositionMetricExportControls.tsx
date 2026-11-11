import { useEffect, useRef, useState } from 'react'
import { api, AppApiError } from '../api'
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

  return <div className="control-row" title={text('下載保存的指標、缺值原因及計算定義。', 'Download saved metrics, availability reasons and definitions.')}>
    <button type="button" disabled={busy} onClick={() => void download('export')}>{text('匯出指標', 'Export metrics')}</button>
    <button type="button" disabled={busy} onClick={() => void download('ai-readable')}>{text('下載 AI 資料', 'Download AI data')}</button>
    {busy && <small role="status">{text('下載中…', 'Downloading…')}</small>}
    {done && <small role="status">{text('下載已準備。', 'Download ready.')}</small>}
    {error && <small role="alert">{error}</small>}
  </div>
}

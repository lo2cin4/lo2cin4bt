import { useEffect, useState } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'

export function SelectedReplayButton({ runId, candidateId, language, onComplete }: {
  runId: string; candidateId: string; language: 'en' | 'zh-Hant'; onComplete: () => void
}) {
  const zh = language === 'zh-Hant'
  const [batchId, setBatchId] = useState<string>()
  const saved = useQuery({ queryKey:['selected-replay-attempt',runId,candidateId],
    queryFn:({ signal }) => api.selectedReplayStatus(runId,candidateId,signal) })
  useEffect(() => { if (saved.data?.status === 'active' && saved.data.batch_id) setBatchId(saved.data.batch_id) }, [saved.data])
  const start = useMutation({ mutationFn: () => api.selectedReplay(runId, candidateId),
    onSuccess: batch => setBatchId(batch.batch_id) })
  const batch = useQuery({ queryKey: ['selected-replay-batch', runId, candidateId, batchId],
    queryFn: async ({ signal }) => {
      const value = await api.getBatch(batchId!, signal)
      return value
    }, enabled: Boolean(batchId), refetchInterval: query =>
      query.state.status === 'error'
        ? false
        : ['queued', 'running'].includes(query.state.data?.status ?? 'queued') ? 500 : false })
  const cancel = useMutation({ mutationFn: () => api.cancelBatch(batchId!),
    onSuccess: () => batch.refetch() })
  useEffect(() => { if (batch.data?.status === 'completed') onComplete() }, [batch.data?.status])
  const active = start.isPending || (!batch.isError && ['queued', 'running'].includes(batch.data?.status ?? (batchId ? 'queued' : '')))
  const job = batch.data?.jobs?.[0]
  return <div data-testid="selected-replay-control">
    <button type="button" disabled={active} onClick={() => { cancel.reset(); start.mutate() }}>{zh ? '重播此參數組合，取得完整明細' : 'Replay this candidate for Full detail'}</button>
    {active && batchId ? <button type="button" disabled={cancel.isPending} onClick={() => cancel.mutate()}>{zh ? '取消重播' : 'Cancel replay'}</button> : null}
    {job ? <p role="status">{job.stage_message} {job.failure?.message ?? ''}</p> : saved.data?.status && saved.data.status !== 'active' ? <p role="status">{saved.data.status} {saved.data.diagnostic?.detail ?? ''}</p> : null}
    {start.error ? <p role="alert">{String(start.error)}</p> : null}
    {batch.error ? <p role="alert">{batch.error instanceof AppApiError ? batch.error.detail : String(batch.error)}</p> : null}
    {cancel.error ? <p role="alert">{cancel.error instanceof AppApiError ? cancel.error.detail : String(cancel.error)}</p> : null}
  </div>
}

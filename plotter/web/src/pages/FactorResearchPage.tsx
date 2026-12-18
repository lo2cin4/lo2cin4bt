import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { SectionCard } from '../components/SectionCard'
import { StatusBadge } from '../components/StatusBadge'
import { useCopy } from '../i18n'
import { factorCopy, type FactorCopy } from '../i18n/factorResearch'
import { useNavigate, useRouterState } from '../routing'
import { useAppStore } from '../store'
import { factorApi, modelLabel, type FactorBatch, type FactorOverview } from './factorResearch'
import { FactorStudy, ResearchTable } from './FactorStudy'

function Problem({ error }: { error: Error | string | null }) {
  if (!error) return null
  return <p role="alert" className="composition-error">
    {error instanceof AppApiError ? error.detail : error instanceof Error ? error.message : error}
  </p>
}

function Workspace({ data, t, onOpen, busy }: {
  data: FactorOverview; t: FactorCopy; onOpen: (id: string) => void; busy: boolean
}) {
  return <div className="page-stack">
    <details className="matrix-rule-editor">
      <summary>{t.store} · factor_table.v1 ({data.factors.length})</summary>
      {data.factors.length ? <ResearchTable label={t.store} columns={[t.factor, t.clock, t.rows, t.path]}
        rows={data.factors.map(row => [row.factor_id, row.clock, row.row_count, <code>{row.path}</code>])} />
        : <p className="muted">{t.noFactors}</p>}
    </details>
    <details className="matrix-rule-editor">
      <summary>{t.signals} · alpha_signal.v1 ({data.signals.length})</summary>
      {data.signals.length ? <ResearchTable label={t.signals} columns={[t.signal, t.model, t.rows, t.study, t.path]}
        rows={data.signals.map(({ signal_id, model_kind, row_count, path, study_id }) => [
          signal_id, modelLabel(model_kind), row_count,
          study_id ? <button type="button" className="secondary-button" disabled={busy} onClick={() => onOpen(study_id)}>{t.open}</button> : '—',
          <code>{path}</code>,
        ])} /> : <p className="muted">{t.noSignals}</p>}
    </details>
  </div>
}

function Launcher({ presets, t, disabled, submit }: {
  presets: FactorOverview['presets']; t: FactorCopy; disabled: boolean; submit: (body: string) => void
}) {
  const [draft, setDraft] = useState('')
  const [invalid, setInvalid] = useState(false)

  function runCustom() {
    try {
      const request = JSON.parse(draft)
      if (!request || typeof request !== 'object' || Array.isArray(request) || 'preset' in request) {
        setInvalid(true)
        return
      }
    } catch {
      setInvalid(true)
      return
    }
    submit(draft)
  }

  return <div className="page-stack">
    <div className="metric-grid">
      {presets.map(preset => <div key={preset.id} className="metric-card control-row-wrap">
        <button type="button" className="primary-button" disabled={disabled}
          onClick={() => submit(JSON.stringify({ preset: preset.id }))}>{t[preset.id]}</button>
        <span>{preset.symbols.join(' · ')}</span>
        <span className="mini-badge">{preset.calendar}</span>
      </div>)}
    </div>
    <details className="matrix-rule-editor">
      <summary>{t.custom} · ResearchRequest</summary>
      <div className="run-editor">
        <label>{t.request}
          <textarea aria-label="ResearchRequest JSON" className="text-input" rows={8} spellCheck={false}
            value={draft} onChange={event => { setDraft(event.target.value); setInvalid(false) }} />
        </label>
        <small className="muted">{t.example} <code style={{ overflowWrap: 'anywhere' }}>workspace/outputs/factor-research/&lt;study_id&gt;/research.json</code></small>
        <p className="tone-warning">{t.vaultWarning}</p>
        {invalid && <Problem error={t.invalid} />}
        <button type="button" className="primary-button" disabled={disabled || !draft.trim()} onClick={runCustom}>{t.run}</button>
      </div>
    </details>
  </div>
}

const overviewKey = ['factor-overview']
const pending = (batch?: FactorBatch) => batch?.status === 'running' || batch?.status === 'queued'

export default function FactorResearchPage() {
  const language = useAppStore(state => state.language)
  const copy = useCopy(language)
  const t = factorCopy[language]
  const navigate = useNavigate()
  const { studyId = '', batchId = '' } = useRouterState({ select: state => state.location.search })
  const client = useQueryClient()
  const overview = useQuery({ queryKey: overviewKey, queryFn: ({ signal }) => factorApi.overview(signal) })
  const submit = useMutation({ mutationFn: factorApi.run, retry: false, gcTime: 0 })
  const batch = useQuery<FactorBatch>({
    queryKey: ['factor-batch', batchId], enabled: !!batchId, gcTime: 0,
    queryFn: ({ signal }) => api.getBatch(batchId, signal),
    refetchInterval: query => pending(query.state.data) ? 1000 : false,
  })
  const detail = useQuery({
    queryKey: ['factor-study', studyId], enabled: !!studyId, gcTime: 0,
    queryFn: ({ signal }) => factorApi.study(studyId, signal),
  })
  const job = batch.data?.module === 'factor_research' ? batch.data.jobs[0] : undefined
  const busy = submit.isPending || batch.isLoading || pending(batch.data)
  const selected = overview.data?.studies.find(study => study.study_id === studyId)

  useEffect(() => {
    if (!job || pending(batch.data)) return
    void client.invalidateQueries({ queryKey: ['live-status'] })
    if (job.status === 'completed' && job.run_id) {
      void client.invalidateQueries({ queryKey: overviewKey })
      navigate({ to: '/factors', search: { studyId: job.run_id }, replace: true })
    }
  }, [batch.data, job, client, navigate])

  function run(body: string) {
    submit.mutate(body, { onSuccess: result => {
      client.setQueryData(['factor-batch', result.batch_id], result)
      void client.invalidateQueries({ queryKey: ['live-status'] })
      navigate({ to: '/factors', search: { batchId: result.batch_id } })
    } })
  }

  function open(id: string) {
    submit.reset()
    navigate({ to: '/factors', search: { studyId: id } })
  }

  function refresh() {
    void overview.refetch()
    if (batchId) void batch.refetch()
    if (studyId) void detail.refetch()
  }

  return <div className="page-stack metrics-cosmos">
    <SectionCard title={copy('nav.factorResearch')} subtitle={t.demo}
      actions={<button type="button" className="secondary-button" disabled={overview.isFetching} onClick={refresh}>{t.refresh}</button>}>
      {overview.isLoading && <p className="inline-loading" role="status">{t.loading}</p>}
      <Problem error={overview.error} />
      {overview.data && <Launcher presets={overview.data.presets} t={t} disabled={busy} submit={run} />}
      {submit.isPending && <p role="status" className="inline-loading">{t.submitting}</p>}
      <Problem error={submit.error} />
      {batchId && <div role="status" className="control-row-wrap">
        {job && <StatusBadge status={job.status} />}
        <Problem error={batch.error || job?.error || null} />
      </div>}
    </SectionCard>
    {overview.data && <SectionCard title={t.saved}
      actions={selected?.preset && <span className="mini-badge">{t.synthetic}</span>}>
      <div className="page-stack">
        <div className="control-row-wrap">
          <select className="text-input" aria-label={t.saved}
            style={{ minWidth: 0, maxWidth: '100%', paddingInlineEnd: '2rem', textOverflow: 'ellipsis' }}
            disabled={busy || !overview.data.studies.length} value={studyId} onChange={event => open(event.target.value)}>
            <option value="">{t.select}</option>
            {studyId && !selected && <option value={studyId}>{studyId}</option>}
            {overview.data.studies.map(study => <option key={study.study_id} value={study.study_id}>
              {study.signal_id} · {modelLabel(study.model_kind)} · {study.created_at} · {study.study_id}
            </option>)}
          </select>
          <span className="muted">{studyId ? t.unavailable : t.empty}</span>
        </div>
        <Workspace t={t} data={overview.data} onOpen={open} busy={busy} />
      </div>
    </SectionCard>}
    {detail.isLoading && <p className="inline-loading" role="status">{t.loading}</p>}
    <Problem error={detail.error} />
    {detail.data && !detail.error && <FactorStudy study={detail.data} t={t} />}
  </div>
}

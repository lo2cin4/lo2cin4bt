// Source admission is verified against the exact requested saved candidate.
import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { useAppStore } from '../store'
import { CompositionPagination, useCompositionCopy } from './CompositionControls'
import { candidateParameterLabel, sourceKey } from './compositionModel'
import type { Allocation, Candidate, CatalogRun } from './compositionModel'

type CandidateIssue = { summary: string; detail: string }

function compatibilityIssue(error: unknown, zh: boolean): CandidateIssue {
  const detail = error instanceof AppApiError ? error.detail : String(error instanceof Error ? error.message : error)
  const code = error instanceof AppApiError ? error.code : 'request_failed'
  const messages: Record<string, [string, string]> = {
    source_identity_invalid: ['找不到與所選回測和候選設定相符的來源。', 'The saved run and candidate could not be matched.'],
    source_ledger_missing: ['目前來源帳本格式尚未支援策略組合。', 'This source ledger format is not supported by strategy composition.'],
    source_actual_holdings_missing: ['來源缺少已核對的實際持倉證據。', 'Verified actual-holdings evidence is unavailable.'],
    source_provenance_missing: ['來源的策略或市場資料身分無法完整核對。', 'The strategy or market-data provenance could not be verified.'],
    source_not_validated: ['來源的結果驗證格式或狀態未通過核對。', 'The source result validation format or status did not pass verification.'],
  }
  if (messages[code]) return { summary: messages[code][zh ? 0 : 1], detail }
  return {
    summary: zh ? '暫時無法核對這個來源，尚未加入清單。' : 'This source could not be verified and was not added.',
    detail,
  }
}

const catalogCache = { staleTime: 60_000, refetchOnWindowFocus: false, refetchOnReconnect: false } as const
const queryError = (error: unknown) => error instanceof AppApiError ? error.detail : String(error)
const identityKey = (run: CatalogRun, candidate: Candidate) => sourceKey({ run_id: run.run_id, candidate_id: candidate.candidate_id })

export function CompositionSourcePicker({ allocations, active, editable, onAdd, onRemove, onPending }: {
  allocations: Allocation[]; active: boolean; editable: boolean; onAdd: (row: Allocation) => void
  onRemove: (key: string) => void; onPending: (pending: boolean) => void
}) {
  const text = useCompositionCopy()
  const zh = useAppStore(state => state.language) === 'zh-Hant'
  const checks = useRef(new Map<string, AbortController>())
  const [ready, setReady] = useState(false)
  const [search, setSearch] = useState('')
  const [catalogSearch, setCatalogSearch] = useState('')
  const [page, setPage] = useState(1)
  const [history, setHistory] = useState(false)
  const [run, setRun] = useState<CatalogRun | null>(null)
  const [candidateSearch, setCandidateSearch] = useState('')
  const [candidatePage, setCandidatePage] = useState(1)
  const [checking, setChecking] = useState<Set<string>>(new Set())
  const [issues, setIssues] = useState<Record<string, CandidateIssue | undefined>>({})
  useEffect(() => {
    let frame = requestAnimationFrame(() => { frame = requestAnimationFrame(() => setReady(true)) })
    return () => cancelAnimationFrame(frame)
  }, [])
  useEffect(() => {
    const timer = window.setTimeout(() => {
      setCatalogSearch(search)
      setPage(1)
    }, 160)
    return () => window.clearTimeout(timer)
  }, [search])
  useEffect(() => {
    if (active && editable) return () => {
      checks.current.forEach(controller => controller.abort())
      checks.current.clear()
    }
    setChecking(new Set())
    onPending(false)
  }, [active, editable, onPending])

  const runs = useQuery({
    queryKey: ['composition-catalog', catalogSearch, page, history],
    queryFn: ({ signal }) => api.compositionCatalog('sources', catalogSearch, page, signal, history),
    enabled: ready, ...catalogCache,
  })
  const candidates = useQuery({
    queryKey: ['composition-candidates', run?.run_id, candidateSearch, candidatePage],
    queryFn: ({ signal }) => api.compositionCandidates(run!.run_id, candidateSearch, candidatePage, signal),
    enabled: Boolean(run), ...catalogCache,
  })
  const added = new Set(allocations.map(row => sourceKey(row.identity)))
  const full = allocations.length + checking.size >= 32

  async function toggle(row: CatalogRun, candidate?: Candidate) {
    const key = candidate ? identityKey(row, candidate) : row.run_id
    const selected = candidate
      ? allocations.find(item => sourceKey(item.identity) === key)
      : allocations.find(item => item.identity.run_id === row.run_id)
    if (!editable) return
    if (selected) { onRemove(sourceKey(selected.identity)); return }
    if (checks.current.has(key) || allocations.length + checks.current.size >= 32) return
    const controller = new AbortController()
    checks.current.set(key, controller)
    onPending(true)
    setChecking(previous => new Set(previous).add(key))
    setIssues(previous => ({ ...previous, [key]: undefined }))
    try {
      if (!candidate) {
        const list = await api.compositionCandidates(row.run_id, '', 1, controller.signal)
        if (list.total_rows !== 1 || !list.rows[0]) throw new Error(text('找不到唯一保存的配置。', 'Expected one saved configuration.'))
        candidate = list.rows[0]
      }
      const selection = await api.compositionSelection(row.run_id, candidate.candidate_id, controller.signal)
      if (controller.signal.aborted) return
      if (sourceKey(selection.identity) !== identityKey(row, candidate)) {
        throw new Error(text('來源識別資料不一致。', 'Source identity mismatch.'))
      }
      onAdd({ ...selection, label: row.label, parameterLabel: candidateParameterLabel(candidate, zh), percent: '' })
    } catch (error) {
      if (!controller.signal.aborted) setIssues(previous => ({ ...previous, [key]: compatibilityIssue(error, zh) }))
    } finally {
      if (checks.current.get(key) === controller) {
        checks.current.delete(key)
        onPending(checks.current.size > 0)
        setChecking(previous => {
          const next = new Set(previous)
          next.delete(key)
          return next
        })
      }
    }
  }

  function action(row: CatalogRun, key: string, selected: boolean, candidate?: Candidate) {
    const label = candidate ? candidateParameterLabel(candidate, zh) : row.label
    const pending = checking.has(key)
    return <button type="button" className="ghost-button composition-source-action" aria-pressed={selected}
      aria-label={(selected ? text('移出 ', 'Remove ') : text('加入 ', 'Add ')) + label}
      disabled={!editable || pending || (full && !selected)} onClick={() => void toggle(row, candidate)}>
      {pending ? text('核對中…', 'Checking…') : selected ? text('✓ 已選', '✓ Selected') : text('+ 加入', '+ Add')}
    </button>
  }
  function issue(key: string) {
    const error = issues[key]
    return error && <details className="composition-candidate-issue">
      <summary><span role="alert">{error.summary}</span></summary><small>{error.detail}</small>
    </details>
  }

  return <>
    <div className="composition-library-tools">
      <input aria-label={text('搜尋已回測策略', 'Search saved runs')} value={search} maxLength={200}
        placeholder={text('搜尋策略、資產或批次', 'Search strategy, asset or run')} onChange={event => setSearch(event.target.value)} />
      <button className="ghost-button" type="button" aria-pressed={history}
        onClick={() => { setHistory(!history); setPage(1) }}>{text('歷史版本', 'History')}</button>
    </div>
    {runs.isPending && <p role="status" className="inline-loading muted">{text('載入策略目錄…', 'Loading strategy catalog…')}</p>}
    {runs.error && <p role="alert" className="composition-error">{queryError(runs.error)}</p>}
    {runs.isSuccess && !runs.data.total_rows && <p className="muted">{text('沒有符合搜尋的回測結果。', 'No matching saved runs.')}</p>}
    <ul className="composition-library">
      {runs.data?.rows.map(row => {
        const count = allocations.filter(item => item.identity.run_id === row.run_id).length
        const expanded = run?.run_id === row.run_id
        const single = row.candidate_count === 1
        const metadata = (row.created_at?.slice(0, 10) || '—') + ' · ' + text(row.candidate_count + ' 組參數', row.candidate_count + ' candidates')
        return <li key={row.run_id}>
          <div className="composition-library-row">
            {single || !row.candidate_count
              ? <div className="composition-library-name" title={row.label + ' · ' + row.run_id}><strong>{row.label}</strong><small>{metadata}</small></div>
              : <button type="button" className="ghost-button composition-library-name" title={row.label + ' · ' + row.run_id}
                  aria-expanded={expanded} onClick={() => { setRun(expanded ? null : row); setCandidatePage(1); setCandidateSearch('') }}>
                  <span className="composition-library-label">
                    <strong>{row.label}</strong>
                    <small>{metadata}{count ? ' · ' + text('已選 ' + count, count + ' selected') : ''}</small>
                  </span>
                  <span aria-hidden="true">{expanded ? '▾' : '▸'}</span>
                </button>}
            {single && action(row, row.run_id, count > 0)}
          </div>
          {issue(row.run_id)}
          {expanded && <div className="composition-candidates">
            <input aria-label={text('搜尋候選參數', 'Search candidate parameters')} value={candidateSearch} maxLength={200}
              placeholder={text('搜尋參數', 'Search parameters')} onChange={event => { setCandidateSearch(event.target.value); setCandidatePage(1) }} />
            {candidates.isPending && <p role="status" className="inline-loading muted">{text('載入候選…', 'Loading candidates…')}</p>}
            {candidates.error && <p role="alert" className="composition-error">{queryError(candidates.error)}</p>}
            {candidates.isSuccess && !candidates.data.total_rows && <p className="muted">{text('沒有符合搜尋的參數。', 'No matching parameters.')}</p>}
            {candidates.data?.rows.map(candidate => {
              const key = identityKey(row, candidate)
              const label = candidateParameterLabel(candidate, zh)
              const details = candidate.strategy_logic?.map(step => step.label + ': ' + step.detail).join('\n')
              return <div key={key}>
                <div className="composition-library-row">
                  <span className="composition-library-name" title={details ? label + '\n' + details : label}>{label}</span>
                  {action(row, key, added.has(key), candidate)}
                </div>
                {issue(key)}
              </div>
            })}
            <CompositionPagination data={candidates.data} page={candidatePage} setPage={setCandidatePage} />
          </div>}
        </li>
      })}
    </ul>
    <CompositionPagination data={runs.data} page={page} setPage={setPage} />
  </>
}

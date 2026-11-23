import { useEffect, useRef, useState, type KeyboardEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { useAppStore } from '../store'
import { AllocationMeter, CompositionPagination, useCompositionCopy } from './CompositionControls'
import { allocationTotal, candidateParameterLabel, sourceKey } from './compositionModel'
import type { Allocation, Candidate, CatalogRun } from './compositionModel'
import { CompositionSelectionCart, pendingKey, type PendingSource } from './CompositionSelectionCart'

type CandidateIssue = { summary: string; detail: string }

function compatibilityIssue(error: unknown, zh: boolean): CandidateIssue {
  const detail = error instanceof AppApiError ? error.detail : String(error instanceof Error ? error.message : error)
  const code = error instanceof AppApiError ? error.code : 'request_failed'
  const messages: Record<string, [string,string]> = {
    source_ledger_missing: ['目前來源帳本格式尚未支援策略組合。','This source ledger format is not supported by strategy composition.'],
    source_actual_holdings_missing: ['來源缺少已核對的實際持倉證據。','Verified actual-holdings evidence is unavailable.'],
    source_provenance_missing: ['來源的策略或市場資料身分無法完整核對。','The strategy or market-data provenance could not be verified.'],
    source_not_validated: ['來源的結果驗證格式或狀態未通過核對。','The source result validation format or status did not pass verification.'],
  }
  if (messages[code]) return {summary: messages[code][zh ? 0 : 1], detail}
  return {
    summary: zh ? '暫時無法核對這個來源，尚未加入清單。' : 'This source could not be verified and was not added.',
    detail,
  }
}

// Mounted only while choosing sources: pagination queries and admission requests
// are cancelled on close. Draft selections never mutate the saved source runs.
export function CompositionSourcePicker({ allocations, onAdd, onClose }: {
  allocations: Allocation[]; onAdd: (rows: Allocation[]) => void; onClose: () => void
}) {
  const text = useCompositionCopy()
  const zh = useAppStore(state => state.language) === 'zh-Hant'
  const dialog = useRef<HTMLDialogElement>(null)
  const runInput = useRef<HTMLInputElement>(null)
  const candidateInput = useRef<HTMLInputElement>(null)
  const checks = useRef<Map<string, AbortController>>(new Map())
  const [run, setRun] = useState<CatalogRun | null>(null)
  const [runSearch, setRunSearch] = useState('')
  const [candidateSearch, setCandidateSearch] = useState('')
  const [runPage, setRunPage] = useState(1)
  const [candidatePage, setCandidatePage] = useState(1)
  const [showHistory, setShowHistory] = useState(false)
  const [step, setStep] = useState<'runs' | 'candidates'>('runs')
  const [view, setView] = useState<'browse' | 'cart'>('browse')
  const [pending, setPending] = useState<PendingSource[]>([])
  const [checking, setChecking] = useState<Set<string>>(new Set())
  const [issues, setIssues] = useState<Record<string, CandidateIssue>>({})
  useEffect(() => {
    const element = dialog.current!
    const previousOverflow = document.body.style.overflow
    const trigger = document.activeElement as HTMLElement | null
    document.body.style.overflow = 'hidden'
    element.showModal()
    return () => {
      checks.current.forEach(controller => controller.abort())
      checks.current.clear()
      element.close()
      document.body.style.overflow = previousOverflow
      trigger?.focus({ preventScroll: true })
    }
  }, [])
  useEffect(() => {
    if (view === 'cart') dialog.current?.querySelector<HTMLElement>('#composition-cart-title')?.focus({ preventScroll: true })
    else if (step === 'candidates') candidateInput.current?.focus({ preventScroll: true })
    else runInput.current?.focus({ preventScroll: true })
  }, [step, run?.run_id, view])
  const runs = useQuery({ queryKey: ['composition-catalog', runSearch, runPage, showHistory],
    queryFn: ({ signal }) => api.compositionCatalog('sources', runSearch, runPage, signal, showHistory), gcTime: 0 })
  const candidates = useQuery({ queryKey: ['composition-candidates', run?.run_id, candidateSearch, candidatePage],
    queryFn: ({ signal }) => api.compositionCandidates(run!.run_id, candidateSearch, candidatePage, signal), enabled: Boolean(run), gcTime: 0 })
  const added = new Set(allocations.map(row => sourceKey(row.identity)))
  const selected = new Set(pending.map(pendingKey))
  const busy = checking.size > 0
  const full = allocations.length + pending.length + checking.size >= 32

  function chooseRun(row: CatalogRun) {
    setRun(row); setCandidatePage(1); setCandidateSearch(''); setStep('candidates')
  }
  async function toggle(candidate: Candidate) {
    if (!run || busy) return
    const item = { run, candidate }
    const key = pendingKey(item)
    if (selected.has(key)) {
      setPending(rows => rows.filter(row => pendingKey(row) !== key))
      return
    }
    if (added.has(key) || full) return
    const controller = new AbortController()
    checks.current.set(key, controller)
    setChecking(keys => new Set(keys).add(key))
    setIssues(rows => { const next = { ...rows }; delete next[key]; return next })
    try {
      const selection = await api.compositionSelection(run.run_id, candidate.candidate_id, controller.signal)
      if (controller.signal.aborted) return
      if (sourceKey(selection.identity) !== key) throw new Error(text('來源識別資料不一致。', 'Source identity mismatch.'))
      setPending(rows => rows.some(row => pendingKey(row) === key) || rows.length + allocations.length >= 32
        ? rows : [...rows, { run: item.run, candidate: item.candidate, selection, percent: '' }])
    } catch (err) {
      if (!controller.signal.aborted) setIssues(rows => ({ ...rows, [key]: compatibilityIssue(err, zh) }))
    } finally {
      checks.current.delete(key)
      if (!controller.signal.aborted) setChecking(keys => { const next = new Set(keys); next.delete(key); return next })
    }
  }
  function removePending(keys: Set<string>) {
    if (busy) return
    setPending(rows => rows.filter(item => !keys.has(pendingKey(item))))
  }
  function keepFocusInside(event: KeyboardEvent<HTMLDialogElement>) {
    if (event.key !== 'Tab') return
    const controls = Array.from(event.currentTarget.querySelectorAll<HTMLElement>(
      'button:not(:disabled), input:not(:disabled), select:not(:disabled), a[href], summary, [tabindex="0"]',
    )).filter(element => element.getClientRects().length > 0)
    const first = controls[0], last = controls[controls.length - 1]
    if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus() }
    else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus() }
  }
  function addSelected() {
    if (busy || !pending.length) return
    onAdd(pending.map(item => ({ ...item.selection, label: item.run.label,
      parameterLabel: candidateParameterLabel(item.candidate, zh), percent: item.percent })))
    onClose()
  }
  const queryError = (err: unknown) => err instanceof AppApiError ? err.detail : String(err instanceof Error ? err.message : err)
  return <dialog ref={dialog} className="composition-source-picker" aria-labelledby="composition-picker-title" onKeyDown={keepFocusInside}
    onCancel={event => { event.preventDefault(); onClose() }}>
    <header className="composition-picker-header">
      <div><h2 id="composition-picker-title">{text('加入策略', 'Add strategies')}</h2>
        <p>{text('選取回測批次，再勾選參數；可跨批次及分頁選取。', 'Choose saved runs, then select parameters across runs and pages.')}</p></div>
      <button type="button" aria-label={text('關閉策略選擇', 'Close source picker')} onClick={onClose}>×</button>
    </header>
    <div className="composition-picker-body" data-step={step} data-view={view}>
      <section className="composition-picker-pane composition-picker-runs" aria-label={text('回測批次', 'Saved runs')}>
        <div className="composition-picker-pane-heading"><div className="composition-run-heading"><h3>{text('1. 選擇回測', '1. Choose a run')}</h3>
          <button type="button" className="composition-history-toggle" aria-pressed={showHistory} onClick={() => {
            setShowHistory(value => !value); setRunPage(1); setRun(null); setStep('runs')
          }}>{showHistory ? text('只顯示最新結果', 'Show latest only') : text('顯示歷史版本', 'Show history')}</button></div>
          <label>{text('搜尋已回測策略', 'Search saved runs')}<input ref={runInput} autoFocus value={runSearch} maxLength={200} placeholder={text('策略名稱、資產或批次', 'Strategy, asset or run')}
            onChange={e => { setRunSearch(e.target.value); setRunPage(1) }} /></label></div>
        <div className="composition-picker-scroll">
          {runs.error && <p role="alert" className="composition-error">{queryError(runs.error)}</p>}
          {runs.isPending && <p role="status">{text('載入來源…', 'Loading sources…')}</p>}
          {runs.isSuccess && !runs.data.total_rows && <p>{text('沒有符合搜尋的回測結果。', 'No matching saved runs.')}</p>}
          <div className="composition-run-list">{runs.data?.rows.map(row => <button key={row.run_id} type="button" aria-pressed={run?.run_id === row.run_id} onClick={() => chooseRun(row)}>
            <strong>{row.label}</strong><small>{row.created_at?.slice(0, 10) || row.run_id} · {row.candidate_count} {text('組參數', 'candidates')}</small>
            <small className="composition-run-version"><span data-latest={row.is_latest}>{row.is_latest ? text('最新', 'Latest') : text('歷史版本', 'History')}</span>
              {row.history_count > 1 && <span>{text(`同一設定共 ${row.history_count} 次回測`, `${row.history_count} runs of this configuration`)}</span>}</small>
            <small>{text('批次', 'Run')} {row.run_id}</small>
            {pending.some(item => item.run.run_id === row.run_id) && <span className="composition-run-selected-count">{text(`已選 ${pending.filter(item => item.run.run_id === row.run_id).length} 組`, `${pending.filter(item => item.run.run_id === row.run_id).length} selected`)}</span>}
          </button>)}</div>
        </div>
        <CompositionPagination data={runs.data} page={runPage} setPage={setRunPage} />
      </section>
      <section className="composition-picker-pane composition-picker-candidates" aria-label={text('候選參數', 'Candidate parameters')}>
        <div className="composition-picker-pane-heading">
          <button type="button" className="composition-picker-back" onClick={() => setStep('runs')}>{text('← 返回選擇策略', '← Back to runs')}</button>
          <h3>{text('2. 選擇回測結果', '2. Choose a saved result')}</h3>
          {run && <><p className="composition-picker-selected-run" title={run.label}>{run.label}</p>
            {run.candidate_count > 1 && <label>{text('搜尋候選參數', 'Search candidate parameters')}<input ref={candidateInput} value={candidateSearch} maxLength={200}
              placeholder={text('例如 m = 50、weekday = friday', 'For example m = 50 or weekday = friday')}
              onChange={e => { setCandidateSearch(e.target.value); setCandidatePage(1) }} /></label>}</>}
        </div>
        <div className="composition-picker-scroll">
          {!run && <p className="composition-picker-empty">{text('先選擇一個回測批次，即可查看全部候選參數。', 'Choose a saved run to browse all its candidate parameters.')}</p>}
          {run && candidates.isPending && <p role="status">{text('載入候選…', 'Loading candidates…')}</p>}
          {candidates.error && <p role="alert" className="composition-error">{queryError(candidates.error)}</p>}
          {run && candidates.isSuccess && !candidates.data.total_rows && <p>{text('沒有符合搜尋的參數。', 'No matching parameters.')}</p>}
          {run && candidates.data?.rows.map(candidate => {
            const key = sourceKey({ run_id: run.run_id, candidate_id: candidate.candidate_id })
            const exists = added.has(key)
            const issue = issues[key]
            return <div className="composition-picker-candidate" key={key} data-selected={selected.has(key) || exists} data-invalid={Boolean(issue)}>
              <label className="composition-picker-choice"><input type="checkbox" checked={exists || selected.has(key) || checking.has(key)} disabled={busy || exists || (full && !selected.has(key))} onChange={() => void toggle(candidate)} />
                <strong>{candidateParameterLabel(candidate, zh)}</strong>{checking.has(key) && <span>{text('正在檢查…', 'Checking…')}</span>}{exists && <span className="composition-valid">{text('已加入', 'Added')}</span>}</label>
              {candidate.parameter_status === 'fixed' && <small className="composition-fixed-note">{text('這次回測只有一組已保存配置，沒有參數矩陣可選。', 'This run has one saved configuration and no parameter matrix.')}</small>}
              {candidate.strategy_logic?.map((step, index) => <small className="composition-fixed-note" key={`${step.label}-${index}`}>{step.label}: {step.detail}</small>)}
              {issue && <div role="alert" className="composition-candidate-issue"><strong>{issue.summary}</strong>
                <details><summary>{text('技術詳情', 'Technical details')}</summary><small>{issue.detail}</small></details></div>}
              <details className="composition-source-identity"><summary>{text('來源識別資料', 'Source identity')}</summary><small>{run.run_id}<br />{candidate.candidate_id}</small></details>
            </div>
          })}
        </div>
        {run && <CompositionPagination data={candidates.data} page={candidatePage} setPage={setCandidatePage} />}
      </section>
      <CompositionSelectionCart rows={pending} onPercent={(key, percent) => setPending(rows => rows.map(row => pendingKey(row) === key ? { ...row, percent } : row))} busy={busy} zh={zh} onRemove={removePending} onBack={() => setView('browse')} />
    </div>
    <footer className="composition-picker-footer">
      <AllocationMeter total={allocationTotal([...allocations, ...pending].map(row => ({ percent: row.percent || '0' })))} />
      <div><span role="status">{busy ? text('正在檢查來源相容性…', 'Checking source compatibility…')
        : text(`已選 ${pending.length} 組參數 · 主頁已有 ${allocations.length} / 32`, `${pending.length} selected · ${allocations.length} / 32 already added`)}</span>
        <div className="composition-picker-footer-actions"><button type="button" className="composition-cart-toggle" aria-controls="composition-cart-title" aria-expanded={view === 'cart'} onClick={() => setView(view === 'cart' ? 'browse' : 'cart')}>{view === 'cart' ? text('繼續選擇', 'Continue choosing') : text(`已選清單（${pending.length}）`, `Selected list (${pending.length})`)}</button>
          <button type="button" disabled={busy || !pending.length} onClick={() => removePending(new Set(pending.map(pendingKey)))}>{text('清空清單', 'Clear list')}</button>
          <button type="button" className="primary-button" disabled={busy || !pending.length} onClick={addSelected}>{text(`加入所選策略（${pending.length}）`, `Add selected (${pending.length})`)}</button></div>
      </div>
    </footer>
  </dialog>
}

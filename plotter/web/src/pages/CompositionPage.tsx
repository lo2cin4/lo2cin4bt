import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { SectionCard } from '../components/SectionCard'
import { Link, useNavigate, useRouterState } from '../routing'
import { useAppStore } from '../store'
import { CompositionPagination, useCompositionCopy } from './CompositionControls'
import { CompositionResultView } from './CompositionResultView'
import { CompositionSourcePicker } from './CompositionSourcePicker'
import { formatRunLogLine } from './runLogs'
import { buildCompositionAnalysis, allocationTotal, compositionReadiness, equalAllocationPercents, isSavedCompositionParent, percentBps, sourceKey, sourceSearch } from './compositionModel'
import type { Allocation, CompositionBenchmarkRequest, CompositionBenchmarkSelection, CompositionJob, CompositionIntent } from './compositionModel'
import { pendingComposition, prepareComposition, saveCompositionSubmission, clearCompositionSubmission } from './compositionSubmission'
import type { CompositionSubmission } from './compositionSubmission'

export const compositionError = (error: unknown) => error instanceof AppApiError ? error.detail : String(error instanceof Error ? error.message : error || '')

function BenchmarkSelectionDetails({ selection }: { selection?: CompositionBenchmarkSelection }) {
  const text = useCompositionCopy()
  if (!selection) return null
  const hasCoverage = Number.isSafeInteger(selection.coverage_start_ms) && Number.isSafeInteger(selection.coverage_end_ms)
  return <div className="composition-benchmark-details">
    <strong>{selection.label}</strong>
    <small>{text('計價幣別', 'Valuation currency')}：{selection.valuation_currency}</small>
    <small>{text('資料來源', 'Provenance')}：{selection.provenance_kind || text('伺服器未提供', 'Not provided by server')}</small>
    {hasCoverage && <small>{text('來源覆蓋 UTC', 'Source coverage UTC')}：{new Date(selection.coverage_start_ms!).toISOString()} → {new Date(selection.coverage_end_ms!).toISOString()}</small>}
    {selection.availability_policy && <small>{text('可用性政策', 'Availability policy')}：{selection.availability_policy}</small>}
  </div>
}

export function CompositionPage() {
  const text = useCompositionCopy()
  const navigate = useNavigate()
  const search = useRouterState({ select: state => state.location.search })
  const [picking, setPicking] = useState(false)
  const [resultPage, setResultPage] = useState(1)
  const [allocations, setAllocations] = useState<Allocation[]>([])
  const [name, setName] = useState('')
  const [operation, setOperation] = useState<'v1' | 'analyze_saved' | 'reconfigure_new'>('v1')
  const [benchmarkKind, setBenchmarkKind] = useState<'none' | 'saved_strategy_nav' | 'passive_total_return_price'>('none')
  const [benchmarkSourcePage, setBenchmarkSourcePage] = useState(1)
  const [benchmarkCandidatePage, setBenchmarkCandidatePage] = useState(1)
  const [benchmarkSourceRun, setBenchmarkSourceRun] = useState('')
  const [benchmarkCandidateId, setBenchmarkCandidateId] = useState('')
  const [passiveBenchmarkId, setPassiveBenchmarkId] = useState('')
  const [savedRun, setSavedRun] = useState('')
  const [startUtc, setStartUtc] = useState('')
  const [endUtc, setEndUtc] = useState('')
  const [mar, setMar] = useState('0')
  const [analysisBatch, setAnalysisBatch] = useState(() => {
    try { return sessionStorage.getItem('lo2cin4bt.composition.analysis-batch') || '' } catch { return '' }
  })
  const [mode, setMode] = useState<'initial_only' | 'periodic'>('initial_only')
  const [schedule, setSchedule] = useState('monthly')
  const [fee, setFee] = useState('0')
  const [riskFree, setRiskFree] = useState('4')
  const [windowSize, setWindowSize] = useState('60')
  const [pairs, setPairs] = useState<string[]>([])
  const [acknowledged, setAcknowledged] = useState(false)
  const [confirmation, setConfirmation] = useState<CompositionIntent | null>(null)
  const submission = useRef<CompositionSubmission | null>(null)
  const submitting = useRef(false)
  const [submissionError, setSubmissionError] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    try {
      const pending = pendingComposition(sessionStorage)
      if (pending) {
        submission.current = pending
        setConfirmation(pending.job)
        setSubmissionError(text('上次提交未收到確認。重試會核對同一次提交，不會自動另建組合。', 'The previous submission was not confirmed. Retry checks the same submission without creating another composition.'))
      }
    } catch (err) { setError(compositionError(err)) }
  }, [])
  useEffect(() => {
    if (confirmation) dialog.current?.showModal()
    else dialog.current?.close()
  }, [confirmation])
  const addBatch = useAppStore(state => state.addBatchId)
  const language = useAppStore(state => state.language)
  const total = allocationTotal(allocations)
  const results = useQuery({ queryKey: ['composition-results', resultPage],
    queryFn: ({ signal }) => api.compositionCatalog('results', '', resultPage, signal), gcTime: 0 })
  const savedSelection = useQuery({ queryKey: ['composition-analysis-selection', savedRun],
    queryFn: ({ signal }) => api.compositionAnalysisSelection(savedRun, signal),
    enabled: operation === 'analyze_saved' && Boolean(savedRun), gcTime: 0 })
  const benchmarkSourceRuns = useQuery({ queryKey: ['composition-benchmark-source-runs', benchmarkSourcePage],
    queryFn: ({ signal }) => api.compositionCatalog('sources', '', benchmarkSourcePage, signal),
    enabled: operation !== 'v1' && benchmarkKind === 'saved_strategy_nav', gcTime: 0 })
  const benchmarkCandidates = useQuery({ queryKey: ['composition-benchmark-candidates', benchmarkSourceRun, benchmarkCandidatePage],
    queryFn: ({ signal }) => api.compositionCandidates(benchmarkSourceRun, '', benchmarkCandidatePage, signal),
    enabled: operation !== 'v1' && benchmarkKind === 'saved_strategy_nav' && Boolean(benchmarkSourceRun), gcTime: 0 })
  const savedBenchmarkSelection = useQuery({ queryKey: ['composition-benchmark-saved-selection', benchmarkSourceRun, benchmarkCandidateId],
    queryFn: ({ signal }) => api.compositionBenchmarkSavedSelection(benchmarkSourceRun, benchmarkCandidateId, signal),
    enabled: operation !== 'v1' && benchmarkKind === 'saved_strategy_nav' && Boolean(benchmarkSourceRun) && Boolean(benchmarkCandidateId), gcTime: 0 })
  const passiveBenchmarkCatalog = useQuery({ queryKey: ['composition-benchmark-catalog'],
    queryFn: ({ signal }) => api.compositionBenchmarkCatalog(signal),
    enabled: operation !== 'v1' && benchmarkKind === 'passive_total_return_price', gcTime: 0 })
  const passiveBenchmarkSelection = useQuery({ queryKey: ['composition-benchmark-selection', passiveBenchmarkId],
    queryFn: ({ signal }) => api.compositionBenchmarkSelection(passiveBenchmarkId, signal),
    enabled: operation !== 'v1' && benchmarkKind === 'passive_total_return_price' && Boolean(passiveBenchmarkId), gcTime: 0 })
  const selectedBenchmarkSelection = benchmarkKind === 'saved_strategy_nav' ? savedBenchmarkSelection.data : passiveBenchmarkSelection.data
  const selectedBenchmark: CompositionBenchmarkRequest | undefined = benchmarkKind === 'none' ? undefined : selectedBenchmarkSelection?.benchmark
  const benchmarkReady = benchmarkKind === 'none' || Boolean(selectedBenchmark)
  useEffect(() => {
    const selected = savedSelection.data
    if (selected?.saved_composition_identity.run_id === savedRun) {
      setStartUtc(new Date(selected.available_window.start_time_ms).toISOString().slice(0, -1))
      setEndUtc(new Date(selected.available_window.end_time_ms).toISOString().slice(0, -1))
    }
  }, [savedSelection.data, savedRun])
  const batchId = search.batchId || ''
  const view = search.view === 'results' ? 'results' : search.view === 'configure' ? 'configure' : search.runId ? 'results' : 'configure'
  function setView(next: 'configure' | 'results') {
    navigate({ to: '/compositions', search: { ...search, view: next } })
  }
  const batch = useQuery({ queryKey: ['composition-batch', batchId], queryFn: () => api.getBatch(batchId), enabled: Boolean(batchId),
    refetchInterval: query => ['queued', 'running'].includes(query.state.data?.status || '') ? 1000 : false, gcTime: 0 })
  const job = batch.data?.jobs?.[0]
  useEffect(() => {
    if (job?.status === 'completed' && job.run_id) {
      navigate({ to: '/compositions', search: { runId: job.run_id, view: 'results' }, replace: true })
      void results.refetch()
    }
  }, [job?.status, job?.run_id, navigate, batchId, analysisBatch])
  const active = ['queued', 'running'].includes(batch.data?.status || '')
  const editable = !busy && !active && !confirmation
  const readiness = compositionReadiness({ operation, editable, name, allocations: allocations.map(row => row.percent), acknowledged, mode, fee, riskFree, windowSize, benchmarkReady,
    savedReady: Boolean(savedRun && !savedSelection.isFetching && !savedSelection.error && savedSelection.data?.saved_composition_identity.run_id === savedRun), start: startUtc, end: endUtc, mar })
  const readinessCopy: Record<string, [string, string]> = {
    busy: ['等待目前工作或確認完成', 'Wait for the current job or confirmation'], name: ['填寫組合名稱', 'Enter a composition name'], sources: ['加入策略', 'Add strategies'], allocations: ['各策略配置須大於 0%，合計 100%', 'Enter positive allocations totaling 100%'], fee: ['填寫有效再平衡成本（可為 0）', 'Enter a valid rebalance cost (zero is allowed)'], risk_free: ['填寫有效無風險利率', 'Enter a valid risk-free rate'], window: ['滾動期數須為 3 至 10000 的整數', 'Enter an integer rolling window from 3 to 10000'], acknowledgement: ['確認組合計算方式', 'Acknowledge how the composition is calculated'], saved_source: ['選擇並核對已保存組合', 'Select and verify a saved composition'], benchmark: ['選擇已核對的基準', 'Select a verified benchmark'], dates: ['填寫有效且有序的 UTC 時間', 'Enter valid ordered UTC times'], mar: ['填寫有效最低可接受報酬', 'Enter a valid minimum acceptable return'],
  }

  function addSources(accepted: Allocation[]) {
    setAllocations(rows => [...rows, ...accepted.filter(item => !rows.some(row => sourceKey(row.identity) === sourceKey(item.identity)))])
    setPairs([]); setError('')
  }
  function equalize() {
    setAllocations(rows => {
      const percents = equalAllocationPercents(rows.length)
      return rows.map((row, i) => ({ ...row, percent: percents[i] }))
    })
  }
  function review() {
    setError('')
    if (readiness.length) { setError(readiness.map(reason => text(...readinessCopy[reason])).join('；')); return }
    if (operation === 'analyze_saved') {
      try {
        if (!acknowledged || savedSelection.isFetching || savedSelection.error
          || savedSelection.data?.saved_composition_identity.run_id !== savedRun) throw new Error(text('請先確認有效的保存來源。', 'Select and verify a saved composition first.'))
          if (!benchmarkReady) throw new Error(text('請先選擇伺服器已核准的基準。', 'Select a server-admitted benchmark first.'))
         setConfirmation(buildCompositionAnalysis({ operation, name, start: startUtc, end: endUtc,
           riskFree, mar, selection: savedSelection.data, benchmark: selectedBenchmark }))
      } catch (err) { setError(compositionError(err)) }
      return
    }
    const parsedFee = mode === 'initial_only' ? 0 : percentBps(fee)
    if (!name.trim() || !allocations.length || total !== 10000 || allocations.some(row => !percentBps(row.percent))
      || parsedFee === null || parsedFee >= 10000 || riskFree.trim() === '' || !Number.isFinite(Number(riskFree)) || Number(riskFree) <= -100
      || !Number.isInteger(Number(windowSize)) || Number(windowSize) < 3 || Number(windowSize) > 10000 || !acknowledged) {
      setError(text('請填寫名稱、有效配置（合計 100%）、費用及統計設定，並確認組合計算方式。', 'Enter a name, valid allocations totaling 100%, fees and metric settings, and acknowledge the research basis.')); return
    }
    const baseJob: CompositionJob = { schema_version: 'strategy_composition_job.v1', name: name.trim(),
      config: { schema_version: 'strategy_composition.v1', mode, rebalance_schedule: mode === 'periodic' ? schedule : null,
        rebalance_fee_bps: parsedFee, risk_free_rate_annual: Number(riskFree) / 100, rolling_window: Number(windowSize),
        rolling_pairs: pairs.map(pair => pair.split(':').map(Number)), valuation_mode: 'unconverted_return_index' },
      sources: allocations.map(row => ({ identity: row.identity, weight_bps: percentBps(row.percent)! })) }
    try {
      if (operation !== 'v1' && !benchmarkReady) throw new Error(text('請先選擇伺服器已核准的基準。', 'Select a server-admitted benchmark first.'))
      setConfirmation(operation === 'v1' ? baseJob : buildCompositionAnalysis({ operation, name,
        start: startUtc, end: endUtc, riskFree, mar, baseJob, benchmark: selectedBenchmark }))
    } catch (err) { setError(compositionError(err)) }
  }
  async function submit() {
    if (!confirmation || submitting.current) return
    submitting.current = true
    setBusy(true); setError(''); setSubmissionError('')
    try {
      const intent = submission.current?.job === confirmation ? submission.current : prepareComposition(confirmation, sessionStorage)
      submission.current = intent
      saveCompositionSubmission(intent, sessionStorage)
      const response = intent.job.schema_version === 'strategy_composition_job.v2'
        ? await api.createCompositionAnalysis(intent.job, intent.key)
        : await api.createComposition(intent.job, intent.key)
      if (typeof response.batch_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(response.batch_id)) {
        throw new Error(text('伺服器未回傳有效批次，請保留原提交重試。', 'The server did not return a valid batch. Keep this submission and retry.'))
      }
      if (intent.job.schema_version === 'strategy_composition_job.v2') {
        sessionStorage.setItem('lo2cin4bt.composition.analysis-batch', response.batch_id)
        setAnalysisBatch(response.batch_id)
      }
      clearCompositionSubmission(intent.key, sessionStorage)
      submission.current = null
      addBatch(response.batch_id)
      navigate({ to: '/compositions', search: { batchId: response.batch_id } })
      setConfirmation(null)
    } catch (err) { setSubmissionError(compositionError(err)) } finally { submitting.current = false; setBusy(false) }
  }

  return <div className="page-stack metrics-cosmos composition-page">
    <SectionCard title={text('策略資金組合', 'Strategy allocation')} subtitle={text('已保存曲線・起點 100・不換匯', 'Saved curves · starts at 100 · no FX')} actions={<nav className="control-row" aria-label={text('組合頁面', 'Composition views')}>
      <button type="button" className={`subnav-link ${view === 'configure' ? 'active' : ''}`} aria-current={view === 'configure' ? 'page' : undefined} onClick={() => setView('configure')}>{text('配置', 'Configuration')}</button>
      <button type="button" className={`subnav-link ${view === 'results' ? 'active' : ''}`} aria-current={view === 'results' ? 'page' : undefined} onClick={() => setView('results')}>{text('回測結果', 'Results')}</button>
    </nav>}>
      {error && <p role="alert" className="composition-error">{error}</p>}
      {active && <p role="status">{text('已有組合工作排隊或執行中。', 'A composition is queued or running.')}</p>}
    </SectionCard>
    {view === 'configure' && <>
    <SectionCard title={text('操作與 UTC 時間範圍', 'Operation and UTC window')}>
      <label>{text('操作', 'Operation')}<select aria-label={text('操作', 'Operation')} value={operation} disabled={!editable} onChange={event => { setOperation(event.target.value as typeof operation); setError('') }}>
        <option value="v1">{text('建立組合（原有完整區間）', 'Create composition (original full window)')}</option>
        <option value="analyze_saved">{text('分析已保存曲線', 'Analyze saved curve')}</option>
        <option value="reconfigure_new">{text('指定區間重新配置', 'Reconfigure in a window')}</option>
      </select></label>
      {operation === 'analyze_saved' && <>
        <label>{text('已保存組合', 'Saved composition')}<select aria-label={text('已保存組合', 'Saved composition')} value={savedRun} disabled={!editable} onChange={event => { setSavedRun(event.target.value); setStartUtc(''); setEndUtc('') }}>
          <option value="">{text('選擇保存結果', 'Select a saved result')}</option>
          {savedRun && !results.data?.rows.some(row => row.run_id === savedRun) && <option value={savedRun}>{savedRun}</option>}
          {results.data?.rows.filter(isSavedCompositionParent).map(row => <option key={row.run_id} value={row.run_id}>{row.label}</option>)}
        </select></label>
        <CompositionPagination data={results.data} page={resultPage} setPage={setResultPage} />
        {savedSelection.isFetching && <p role="status">{text('正在驗證保存身份…', 'Verifying saved identity…')}</p>}
        {savedSelection.error && <p role="alert">{compositionError(savedSelection.error)}</p>}
        {savedSelection.data && <p>{text('可用 UTC 範圍', 'Available UTC window')}：{new Date(savedSelection.data.available_window.start_time_ms).toISOString()} → {new Date(savedSelection.data.available_window.end_time_ms).toISOString()}</p>}
      </>}
      {operation !== 'v1' && <>
        <label>{text('開始時間（UTC）', 'Start time (UTC)')}<input type="datetime-local" step="0.001" value={startUtc} disabled={!editable} onChange={event => setStartUtc(event.target.value)} /></label>
        <label>{text('結束時間（UTC）', 'End time (UTC)')}<input type="datetime-local" step="0.001" value={endUtc} disabled={!editable} onChange={event => setEndUtc(event.target.value)} /></label>
        <label>{text('年化最低可接受報酬 MAR %', 'Annual minimum acceptable return MAR %')}<input value={mar} disabled={!editable} onChange={event => setMar(event.target.value)} /></label>
        <p>{text('以上輸入均為 UTC，可選同一時間點。估值列包含兩端；報酬／成本區間為 (首點,末點]，起始配置不收費。有效範圍由伺服器計算。', 'Inputs are UTC; equal endpoints are allowed. Valuation rows include both endpoints; returns/costs use (first,last], with no initial allocation fee. The server determines the effective window.')}</p>
      </>}
    </SectionCard>
    {operation !== 'v1' && <SectionCard title={text('可選比較基準', 'Optional comparison benchmark')} subtitle={text('選擇可用基準；結果不會自動換匯。', 'Choose an available benchmark; results are not converted between currencies.')}>
      <label>{text('比較類型', 'Comparison type')}<select aria-label={text('比較類型', 'Comparison type')} value={benchmarkKind} disabled={!editable} onChange={event => {
        const value = event.target.value as typeof benchmarkKind
        setBenchmarkKind(value); setBenchmarkSourceRun(''); setBenchmarkCandidateId(''); setPassiveBenchmarkId(''); setError('')
      }}>
        <option value="none">{text('不比較基準', 'No benchmark')}</option>
        <option value="saved_strategy_nav">{text('已保存策略', 'Saved strategy')}</option>
        <option value="passive_total_return_price">{text('基準資料', 'Benchmark data')}</option>
      </select></label>
      {benchmarkKind === 'saved_strategy_nav' && <>
        <label>{text('保存來源', 'Saved source')}<select aria-label={text('保存來源', 'Saved source')} value={benchmarkSourceRun} disabled={!editable} onChange={event => { setBenchmarkSourceRun(event.target.value); setBenchmarkCandidateId(''); setBenchmarkCandidatePage(1) }}>
          <option value="">{text('選擇來源', 'Select source')}</option>
          {benchmarkSourceRuns.data?.rows.map(row => <option key={row.run_id} value={row.run_id}>{row.label}</option>)}
        </select></label>
        <CompositionPagination data={benchmarkSourceRuns.data} page={benchmarkSourcePage} setPage={setBenchmarkSourcePage} />
        {benchmarkCandidates.data && <label>{text('來源參數', 'Source candidate')}<select aria-label={text('來源參數', 'Source candidate')} value={benchmarkCandidateId} disabled={!editable} onChange={event => setBenchmarkCandidateId(event.target.value)}>
          <option value="">{text('選擇參數', 'Select candidate')}</option>
          {benchmarkCandidates.data.rows.map(candidate => <option key={candidate.candidate_id} value={candidate.candidate_id}>{candidate.label || candidate.candidate_id}</option>)}
        </select></label>}
        <CompositionPagination data={benchmarkCandidates.data} page={benchmarkCandidatePage} setPage={setBenchmarkCandidatePage} />
        {savedBenchmarkSelection.error && <p role="alert">{compositionError(savedBenchmarkSelection.error)}</p>}
        <BenchmarkSelectionDetails selection={savedBenchmarkSelection.data} />
      </>}
      {benchmarkKind === 'passive_total_return_price' && <>
        {passiveBenchmarkCatalog.error && <p role="alert">{compositionError(passiveBenchmarkCatalog.error)}</p>}
        {passiveBenchmarkCatalog.data?.unavailable_reason && <p role="alert" data-testid="benchmark-unavailable-reason">{passiveBenchmarkCatalog.data.unavailable_reason}</p>}
        {passiveBenchmarkCatalog.data?.unavailable.map(item => <p key={item.benchmark_id} className="section-subtitle">{item.benchmark_id}：{item.reason}</p>)}
        <label>{text('基準資料', 'Benchmark data')}<select aria-label={text('基準資料', 'Benchmark data')} value={passiveBenchmarkId} disabled={!editable || !passiveBenchmarkCatalog.data?.items.length} onChange={event => setPassiveBenchmarkId(event.target.value)}>
          <option value="">{text('選擇已核准來源', 'Select an admitted source')}</option>
          {passiveBenchmarkCatalog.data?.items.map(item => item.benchmark.kind === 'passive_total_return_price' && <option key={item.benchmark.benchmark_id} value={item.benchmark.benchmark_id}>{item.label}</option>)}
        </select></label>
        {passiveBenchmarkSelection.error && <p role="alert">{compositionError(passiveBenchmarkSelection.error)}</p>}
        <BenchmarkSelectionDetails selection={passiveBenchmarkSelection.data} />
      </>}
    </SectionCard>}
    {Boolean(search.runId) && <p className="section-subtitle">{text('這裡設定新組合；已保存結果請到「回測結果」。', 'Configure a new composition here; saved results are under Results.')}</p>}
    <div className="composition-builder">
      {operation !== 'analyze_saved' && <SectionCard title={text('策略與資金配置', 'Strategies and allocations')} subtitle={text(`已加入 ${allocations.length} / 32 個策略參數組合`, `${allocations.length} / 32 source candidates added`)}
        actions={<button className="primary-button" type="button" disabled={!editable || allocations.length >= 32} onClick={() => setPicking(true)}>{text('＋ 加入策略', '+ Add strategies')}</button>}>
        {!allocations.length && <div className="composition-allocation-empty"><strong>{text('建立你的策略組合', 'Build your strategy mix')}</strong>
          <p>{text('按「加入策略」選擇回測及參數，再填寫資金比例。', 'Choose saved runs and parameters with “Add strategies”, then set their allocations.')}</p>
          <small>{text('可選不同策略，或同一策略的不同參數。', 'Mix different strategies or different parameters of one strategy.')}</small></div>}
        <ol className="composition-allocation-list">{allocations.map((row, i) => <li className="composition-allocation" key={sourceKey(row.identity)}>
          <div className="composition-allocation-source"><strong>{i + 1}. {row.label}</strong>
            <p>{row.parameterLabel}</p>
            <Link to="/metrics/backtests" search={sourceSearch(row.identity)}>{text('查看原回測', 'View source backtest')}</Link>
            <details className="composition-source-identity"><summary>{text('來源識別資料', 'Source identity')}</summary>
              <small>{row.identity.run_id}<br />{row.identity.candidate_id}<br />{row.valuation_currency} · {row.period_seconds}s</small></details>
          </div>
          <label>{text(`策略 ${i + 1} 配置 %`, `Source ${i + 1} allocation %`)}<input inputMode="decimal" value={row.percent} disabled={!editable} placeholder="0.00" maxLength={6}
            onChange={e => setAllocations(rows => rows.map((item, n) => n === i ? { ...item, percent: e.target.value } : item))} /></label>
          <button type="button" aria-label={text(`移除策略 ${i + 1}`, `Remove source ${i + 1}`)} disabled={!editable} onClick={() => { setAllocations(rows => rows.filter((_, n) => n !== i)); setPairs([]) }}>×</button>
        </li>)}</ol>
        {allocations.length > 0 && <button type="button" disabled={!editable} onClick={equalize}>{text('平均分配', 'Allocate equally')}</button>}
      </SectionCard>}
      <SectionCard title={text('組合設定', 'Composition settings')}>
        <label>{text('組合名稱', 'Composition name')}<input value={name} maxLength={120} onChange={e => setName(e.target.value)} disabled={!editable} /></label>
        {operation !== 'analyze_saved' && <>
        <label>{text('配置方式', 'Allocation mode')}<select aria-label={text('配置方式', 'Allocation mode')} value={mode} disabled={!editable} onChange={e => setMode(e.target.value as typeof mode)}>
          <option value="initial_only">{text('僅初始配置（之後自由漂移）', 'Initial only (weights drift)')}</option>
          <option value="periodic">{text('定期再平衡', 'Periodic rebalancing')}</option></select></label>
        {mode === 'periodic' && <>
          <label>{text('再平衡頻率', 'Rebalance schedule')}<select aria-label={text('再平衡頻率', 'Rebalance schedule')} value={schedule} onChange={e => setSchedule(e.target.value)} disabled={!editable}>
            {[['every_observation', '每個組合觀測點', 'Every observation'], ['daily', '每日', 'Daily'], ['monthly', '每月', 'Monthly'], ['quarterly', '每季', 'Quarterly'], ['yearly', '每年', 'Yearly']].map(([value, zh, en]) => <option value={value} key={value}>{text(zh, en)}</option>)}
          </select></label>
        </>}
        <details className="composition-advanced"><summary>{text('進階設定', 'Advanced settings')}<small>{text(`再平衡總成本 ${mode === 'periodic' ? fee : '0'}% · 無風險利率 ${riskFree}% · 滾動 ${windowSize} 期`, `Total rebalance cost ${mode === 'periodic' ? fee : '0'}% · Risk-free ${riskFree}% · Rolling ${windowSize}`)}</small></summary>
        {mode === 'periodic' && <label>{text('策略間再平衡總成本 %', 'Total inter-strategy rebalance cost %')}<input inputMode="decimal" value={fee} onChange={e => setFee(e.target.value)} disabled={!editable} /></label>}
        <p className="section-subtitle">{text('填寫策略間調整的手續費與滑點合計，例如 0.10%＋0.05%＝0.15%。按買入與贖回金額合計收費，原策略費用已包含在曲線內。填 0 或只作初始配置均不另計成本。', 'Enter combined inter-strategy fees and slippage, e.g. 0.10% + 0.05% = 0.15%. The rate applies to purchases and redemptions; source costs are already in the curves. Zero or initial-only adds no cost.')}</p>
        <div className="composition-options">
          <label>{text('年化無風險利率 %', 'Annual risk-free rate %')}<input value={riskFree} onChange={e => setRiskFree(e.target.value)} disabled={!editable} /></label>
          <label>{text('滾動相關觀測期數', 'Rolling correlation periods')}<input type="number" min={3} max={10000} value={windowSize} onChange={e => setWindowSize(e.target.value)} disabled={!editable} /></label>
        </div>
        <fieldset disabled={!editable}><legend>{text('滾動相關配對（最多四對；全期相關涵蓋全部策略）', 'Rolling pairs (up to four; full-period correlation covers all sources)')}</legend>
          {allocations.length < 2 && <small>{text('加入至少兩個策略後可選擇配對。', 'Add at least two sources to choose pairs.')}</small>}
          {allocations.flatMap((_, i) => allocations.slice(i + 1).map((_, j) => { const key = `${i}:${i + j + 1}`; return <label className="composition-check" key={key}>
            <input type="checkbox" checked={pairs.includes(key)} disabled={!pairs.includes(key) && pairs.length >= 4} onChange={e => setPairs(values => e.target.checked ? [...values, key] : values.filter(v => v !== key))} />{i + 1} ↔ {i + j + 2}</label> }))}
        </fieldset>
        </details>
        </>}
        {operation === 'analyze_saved' && <label>{text('年化無風險利率 %', 'Annual risk-free rate %')}<input value={riskFree} disabled={!editable} onChange={event => setRiskFree(event.target.value)} /></label>}
        <label className="composition-check"><input type="checkbox" checked={acknowledged} onChange={e => setAcknowledged(e.target.checked)} disabled={!editable} />
          {text('我已了解：組合以已保存策略曲線計算，起點為 100，沒有模擬共用帳戶下單或換匯。', 'I understand: this combines saved curves from 100; it does not simulate shared-account orders or currency conversion.')}</label>
      </SectionCard>
    </div>
    <div className={allocations.length || operation === 'analyze_saved' ? 'composition-allocation-footer' : ''} data-testid="composition-allocation-footer">
      {operation !== 'analyze_saved' && <div aria-live="polite"><strong className={total === 10000 ? 'composition-valid' : 'composition-error'}>{text('配置合計', 'Total allocation')}：{total === null ? '—' : total / 100}% / 100%</strong>
        <small>{total === null ? text('請填寫每個策略的比例（最多兩位小數）。', 'Enter each allocation with up to two decimal places.')
          : total < 10000 ? text(`尚欠 ${(10000 - total) / 100}%`, `${(10000 - total) / 100}% remaining`)
          : total > 10000 ? text(`超出 ${(total - 10000) / 100}%`, `${(total - 10000) / 100}% over allocated`)
          : text('配置已達 100%，請確認名稱及組合計算方式。', '100% allocated. Check the name and calculation acknowledgement.')}</small></div>}
      {readiness.length > 0 && <p className="section-subtitle" aria-live="polite">{text('尚需', 'Still needed')}：{readiness.map(reason => text(...readinessCopy[reason])).join('；')}</p>}
      <button className="primary-button" type="button" disabled={readiness.length > 0} onClick={review}>{text('檢查並確認配置', 'Review allocation')}</button>
    </div>
    </>}
    {picking && <CompositionSourcePicker allocations={allocations} onAdd={addSources} onClose={() => setPicking(false)} />}
    <dialog ref={dialog} className="composition-modal" aria-label={text('確認策略組合', 'Confirm composition')} onCancel={event => { if (busy) event.preventDefault(); else setConfirmation(null) }}>
    {confirmation && <>
      <div><h2>{confirmation.name}</h2><p>{text('確認後會保存配置，加入現有逐一執行佇列。來源在執行時再次驗證，成功結果會保護其來源免被清除。', 'Confirmation saves the config and submits to the existing sequential queue. Sources are revalidated and protected from deletion after success.')}</p>
        {submissionError && <p role="alert" className="composition-error">{submissionError}<br />{text('重試會沿用同一次提交。亦可到執行中心核對原工作。', 'Retry reuses the same submission. You can also check the original job in the Run Center.')}</p>}
        {'sources' in confirmation && <ul>{confirmation.sources.map((row, i) => <li key={sourceKey(row.identity)}>{i + 1}. {row.identity.candidate_id} — {row.weight_bps / 100}%</li>)}</ul>}
        {'config' in confirmation && <p>{text('配置方式', 'Mode')}：{confirmation.config.mode === 'initial_only' ? text('初始配置', 'Initial only') : `${text('定期再平衡', 'Periodic')} · ${confirmation.config.rebalance_schedule}`}</p>}
        {confirmation.schema_version === 'strategy_composition_job.v2' && <>
          <p>{confirmation.execution_mode === 'analyze_saved' ? text('分析已保存曲線', 'Analyze saved curve') : text('指定區間重新配置', 'Reconfigure in a window')}</p>
          <p>UTC {new Date(confirmation.analysis_window.start_time_ms).toISOString()} → {new Date(confirmation.analysis_window.end_time_ms).toISOString()}</p>
          <p>rf {confirmation.calculation.risk_free_rate_annual} · MAR {confirmation.calculation.minimum_acceptable_return_annual}</p>
          {confirmation.execution_mode === 'analyze_saved' && <p>{confirmation.saved_composition_identity.run_id}<br />{confirmation.saved_composition_identity.manifest_content_hash}</p>}
          {confirmation.schema_version === 'strategy_composition_job.v2' && confirmation.benchmark && <BenchmarkSelectionDetails selection={selectedBenchmarkSelection} />}
        </>}
        <button type="button" disabled={busy} onClick={() => setConfirmation(null)}>{text('返回修改', 'Back')}</button>
        <button type="button" disabled={busy} onClick={() => void submit()}>{busy ? text('提交中…', 'Submitting…') : submissionError ? text('重試同一提交', 'Retry this submission') : text('確定並建立組合', 'Confirm and create')}</button>
        {submissionError && <button type="button" disabled={busy} onClick={() => {
          if (!window.confirm(text('原工作可能已建立，請先到執行中心核對。放棄重試不會停止原工作，之後另建可能產生另一份組合。確定放棄？', 'The original job may already exist. Check the Run Center first. Discarding this retry does not cancel that job; creating again may produce another composition. Discard?'))) return
          try {
            if (submission.current) clearCompositionSubmission(submission.current.key, sessionStorage)
            submission.current = null; setSubmissionError(''); setConfirmation(null)
          } catch (err) { setSubmissionError(compositionError(err)) }
        }}>{text('放棄重試', 'Discard retry')}</button>}
      </div>
    </>}
    </dialog>
    {batchId && <SectionCard title={text('組合執行進度', 'Composition progress')}>
      {batch.error && <p role="alert">{compositionError(batch.error)}</p>}
      <p role="status">{job?.stage_message || text('正在取得工作狀態…', 'Retrieving job status…')}</p>
      {job?.status === 'completed' && batchId === analysisBatch && <p role="status">{text('分析工作已完成，正在開啟已保存結果。', 'Analysis job completed; opening the saved result.')}</p>}
      {job?.error && <p role="alert" className="composition-error">{job.error}</p>}
      <div className="composition-log">{(job?.log_events || []).slice(-8).map((event: unknown, i: number) => <div key={i}>{formatRunLogLine(event, language)}</div>)}</div>
      {active && <button type="button" onClick={() => { void api.cancelBatch(batchId).then(() => batch.refetch()).catch(err => setError(compositionError(err))) }}>{text('停止', 'Stop')}</button>}
    </SectionCard>}
    {view === 'results' && <><SectionCard title={text('回測結果', 'Results')}>
      {results.error && <p role="alert">{compositionError(results.error)}</p>}
      <select aria-label={text('回測結果', 'Results')} value={search.runId || ''} onChange={event => navigate({ to: '/compositions', search: { runId: event.target.value || undefined, view: 'results' } })}>
        <option value="">{text('選擇已保存結果', 'Select a saved result')}</option>
        {search.runId && !results.data?.rows.some(row => row.run_id === search.runId) && <option value={search.runId}>{text('目前結果', 'Current result')}</option>}
        {results.data?.rows.filter(isSavedCompositionParent).map(row => <option key={row.run_id} value={row.run_id}>{row.label}</option>)}
      </select>
      <CompositionPagination data={results.data} page={resultPage} setPage={setResultPage} />
    </SectionCard>
    {search.runId && <CompositionResultView key={search.runId} runId={search.runId} onAnalyze={editable ? () => { setSavedRun(search.runId || ''); setOperation('analyze_saved'); setView('configure') } : undefined} />}
    {!search.runId && <p>{text('請選擇已保存的組合結果。', 'Select a saved composition result.')}</p>}</>}
  </div>
}

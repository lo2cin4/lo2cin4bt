import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, AppApiError } from '../api'
import { SectionCard } from '../components/SectionCard'
import { useNavigate, useRouterState } from '../routing'
import { useAppStore } from '../store'
import { useCopy } from '../i18n'
import { AllocationMeter, CompositionPagination, CompositionSubmitFooter, CompositionChoice, useCompositionCopy } from './CompositionControls'
import { CompositionResultView } from './CompositionResultView'
import { CompositionSelectionCart } from './CompositionSelectionCart'
import { formatRunLogLine } from './runLogs'
import { buildCompositionAnalysis, allocationTotal, compositionReadiness, isSavedCompositionParent, percentBps, sourceKey, sourceSearch } from './compositionModel'
import type { Allocation, CompositionBenchmarkRequest, CompositionBenchmarkSelection, CompositionJob, CompositionIntent, CompositionResult, SourceIdentity } from './compositionModel'
import { pendingComposition, prepareComposition, saveCompositionSubmission, clearCompositionSubmission } from './compositionSubmission'
import type { CompositionSubmission } from './compositionSubmission'

const CompositionSourcePicker = lazy(() =>
  import('./CompositionSourcePicker').then(module => ({ default: module.CompositionSourcePicker })))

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

function sameSource(a: SourceIdentity, b: SourceIdentity) {
  return a.run_id === b.run_id && a.candidate_id === b.candidate_id && a.result_hash === b.result_hash
    && a.parameter_hash === b.parameter_hash && a.data_version === b.data_version
}

function equallyWeighted(rows: Allocation[]) {
  if (!rows.length) return rows
  const last = rows.length - 1
  const share = Math.floor(10000 / rows.length)
  return rows.map((row, i) => ({ ...row, percent: ((i === last ? 10000 - share * last : share) / 100).toFixed(2) }))
}

const draftKey = 'lo2cin4bt.composition.draft.v1'
const draftDefaults = {
  allocations: [] as Allocation[], manualName: null as string | null, manualWeights: false,
  mode: 'initial_only' as CompositionJob['config']['mode'],
  operation: 'v1' as 'v1' | 'analyze_saved' | 'reconfigure_new',
  benchmarkKind: 'none' as 'none' | 'saved_strategy_nav' | 'passive_total_return_price',
  schedule: 'monthly', startUtc: '', endUtc: '', fee: '0', riskFree: '4', mar: '0', windowSize: '60',
  dateSuffix: '', pairs: [] as string[], benchmarkSourceRun: '', benchmarkCandidateId: '', passiveBenchmarkId: '', savedRun: '',
}
type CompositionDraft = typeof draftDefaults
const draftStrings = ['schedule', 'startUtc', 'endUtc', 'fee', 'riskFree', 'mar', 'windowSize',
  'benchmarkSourceRun', 'benchmarkCandidateId', 'passiveBenchmarkId', 'savedRun'] as const

function isDraftAllocation(value: unknown): value is Allocation {
  if (!value || typeof value !== 'object') return false
  const row = value as Partial<Allocation>
  const identity = row.identity
  return !!identity && (['run_id', 'candidate_id', 'result_hash', 'parameter_hash', 'data_version'] as const)
    .every(key => typeof identity[key] === 'string' && identity[key].length > 0 && identity[key].length <= 1024)
    && typeof row.label === 'string' && row.label.length <= 2048
    && (row.parameterLabel === undefined || typeof row.parameterLabel === 'string' && row.parameterLabel.length <= 2048)
    && typeof row.percent === 'string' && row.percent.length <= 6
    && typeof row.daily === 'boolean' && Number.isFinite(row.period_seconds)
    && typeof row.valuation_currency === 'string' && typeof row.calendar_id === 'string'
    && Array.isArray(row.symbols) && row.symbols.every(symbol => typeof symbol === 'string')
}
function readDraft(): CompositionDraft {
  try {
    const raw = sessionStorage.getItem(draftKey)
    if (!raw || raw.length > 250_000) return draftDefaults
    const data = JSON.parse(raw) as Partial<CompositionDraft> | null
    if (!data || !Array.isArray(data.allocations) || data.allocations.length > 32 || !data.allocations.every(isDraftAllocation)
      || new Set(data.allocations.map(row => sourceKey(row.identity))).size !== data.allocations.length) return draftDefaults
    const draft = { ...draftDefaults, allocations: data.allocations }
    for (const key of draftStrings) {
      const value = data[key]
      if (typeof value === 'string' && value.length <= 1024) draft[key] = value
    }
    if (!['every_observation', 'daily', 'monthly', 'quarterly', 'yearly'].includes(draft.schedule)) draft.schedule = draftDefaults.schedule
    if (typeof data.manualName === 'string') draft.manualName = data.manualName.slice(0, 120)
    if (typeof data.dateSuffix === 'string' && /^_Allocation_\d{6}$/.test(data.dateSuffix)) draft.dateSuffix = data.dateSuffix
    draft.manualWeights = data.manualWeights === true
    if (data.mode === 'periodic') draft.mode = data.mode
    if (data.operation === 'analyze_saved' || data.operation === 'reconfigure_new') draft.operation = data.operation
    if (data.benchmarkKind === 'saved_strategy_nav' || data.benchmarkKind === 'passive_total_return_price') draft.benchmarkKind = data.benchmarkKind
    if (Array.isArray(data.pairs)) draft.pairs = [...new Set(data.pairs.filter(pair => {
      if (typeof pair !== 'string' || !/^\d{1,2}:\d{1,2}$/.test(pair)) return false
      const [left, right] = pair.split(':').map(Number)
      return left < right && right < draft.allocations.length
    }))].slice(0, 4)
    return draft
  } catch {
    return draftDefaults
  }
}
function allocationDateSuffix() {
  const date = new Date()
  const two = (value: number) => String(value).padStart(2, '0')
  return '_Allocation_' + two(date.getFullYear() % 100) + two(date.getMonth() + 1) + two(date.getDate())
}

export function CompositionPage() {
  const text = useCompositionCopy()
  const navigate = useNavigate()
  const search = useRouterState({ select: state => state.location.search })
  const [initialDraft] = useState(readDraft)
  const [visitedBuilder, setVisitedBuilder] = useState(false)
  const [admitting, setAdmitting] = useState(false)
  const [resultPage, setResultPage] = useState(1)
  const [allocations, setAllocations] = useState<Allocation[]>(initialDraft.allocations)
  const [manualName, setName] = useState<string | null>(initialDraft.manualName)
  const manualWeights = useRef(initialDraft.manualWeights)
  const draftSuffix = useRef(initialDraft.dateSuffix)
  const restoreRequest = useRef<AbortController | null>(null)
  const [restoring, setRestoring] = useState(false)
  const [operation, setOperation] = useState<'v1' | 'analyze_saved' | 'reconfigure_new'>(initialDraft.operation)
  const [benchmarkKind, setBenchmarkKind] = useState<'none' | 'saved_strategy_nav' | 'passive_total_return_price'>(initialDraft.benchmarkKind)
  const [benchmarkSourcePage, setBenchmarkSourcePage] = useState(1)
  const [benchmarkCandidatePage, setBenchmarkCandidatePage] = useState(1)
  const [benchmarkSourceRun, setBenchmarkSourceRun] = useState(initialDraft.benchmarkSourceRun)
  const [benchmarkCandidateId, setBenchmarkCandidateId] = useState(initialDraft.benchmarkCandidateId)
  const [passiveBenchmarkId, setPassiveBenchmarkId] = useState(initialDraft.passiveBenchmarkId)
  const [savedRun, setSavedRun] = useState(initialDraft.savedRun)
  const [startUtc, setStartUtc] = useState(initialDraft.startUtc)
  const [endUtc, setEndUtc] = useState(initialDraft.endUtc)
  const [mar, setMar] = useState(initialDraft.mar)
  const [analysisBatch, setAnalysisBatch] = useState(() => {
    try { return sessionStorage.getItem('lo2cin4bt.composition.analysis-batch') || '' } catch { return '' }
  })
  const [mode, setMode] = useState<'initial_only' | 'periodic'>(initialDraft.mode)
  const [schedule, setSchedule] = useState(initialDraft.schedule)
  const [fee, setFee] = useState(initialDraft.fee)
  const [riskFree, setRiskFree] = useState(initialDraft.riskFree)
  const [windowSize, setWindowSize] = useState(initialDraft.windowSize)
  const [pairs, setPairs] = useState<string[]>(initialDraft.pairs)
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
    const el = dialog.current
    if (!el) return
    if (confirmation) {
      if (!el.open) el.showModal()
    } else if (el.open) {
      el.close()
    }
    return () => {
      if (el.open) el.close()
    }
  }, [confirmation])
  const addBatch = useAppStore(state => state.addBatchId)
  const language = useAppStore(state => state.language)
  const t = useCopy(language)
  const suggestedName = allocations.slice(0, 2).map(row => row.label.split('|')[0].trim() || row.symbols[0]).join(' + ')
  const suffix = draftSuffix.current || allocationDateSuffix()
  const name = manualName ?? (operation === 'analyze_saved' || !suggestedName ? '' : suggestedName.slice(0, 120 - suffix.length) + suffix)
  const draftJson = JSON.stringify({ allocations, manualName, manualWeights: manualWeights.current, mode, operation,
    benchmarkKind, schedule, startUtc, endUtc, fee, riskFree, mar, windowSize, dateSuffix: draftSuffix.current, pairs,
    benchmarkSourceRun, benchmarkCandidateId, passiveBenchmarkId, savedRun })
  const hasDraft = draftJson !== JSON.stringify(draftDefaults)
  useEffect(() => {
    try {
      if (hasDraft) sessionStorage.setItem(draftKey, draftJson)
      else sessionStorage.removeItem(draftKey)
    } catch { /* Storage is optional. */ }
  }, [hasDraft, draftJson])
  const total = allocationTotal(allocations)
  const weightInputs = allocations.map(row => percentBps(row.percent.trim() || '0'))
  const missingWeights = weightInputs.filter(value => value === 0).length
  const remaining = weightInputs.some(weight => weight === null)
    ? 0 : 10000 - weightInputs.reduce<number>((sum, weight) => sum + (weight ?? 0), 0)
  const canFill = allocations.length > 0 && remaining > 0 && remaining >= missingWeights
  const queryClient = useQueryClient()
  const view = search.view === 'results' ? 'results' : search.view === 'configure' ? 'configure' : search.runId ? 'results' : 'configure'
  const builderVisible = view === 'configure' && operation !== 'analyze_saved'
  useEffect(() => {
    if (builderVisible) setVisitedBuilder(true)
  }, [builderVisible])
  useEffect(() => {
    setRestoring(false)
    return () => {
      restoreRequest.current?.abort()
      restoreRequest.current = null
    }
  }, [search.runId, view])
  const results = useQuery({ queryKey: ['composition-results', resultPage],
    queryFn: ({ signal }) => api.compositionCatalog('results', '', resultPage, signal),
    enabled: view === 'results' || operation === 'analyze_saved', staleTime: 60_000 })
  const savedSelection = useQuery({ queryKey: ['composition-analysis-selection', savedRun],
    queryFn: ({ signal }) => api.compositionAnalysisSelection(savedRun, signal),
    enabled: operation === 'analyze_saved' && Boolean(savedRun), gcTime: 0 })
  const benchmarkSourceRuns = useQuery({ queryKey: ['composition-benchmark-source-runs', benchmarkSourcePage],
    queryFn: ({ signal }) => api.compositionCatalog('sources', '', benchmarkSourcePage, signal),
    enabled: operation !== 'v1' && benchmarkKind === 'saved_strategy_nav', staleTime: 60_000 })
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
      setStartUtc(current => current || new Date(selected.available_window.start_time_ms).toISOString().slice(0, -1))
      setEndUtc(current => current || new Date(selected.available_window.end_time_ms).toISOString().slice(0, -1))
    }
  }, [savedSelection.data, savedRun])
  const batchId = search.batchId || ''
  function setView(next: 'configure' | 'results') {
    navigate({ to: '/compositions', search: { ...search, view: next } })
  }
  const batch = useQuery({ queryKey: ['composition-batch', batchId], queryFn: () => api.getBatch(batchId), enabled: Boolean(batchId),
    refetchInterval: query => ['queued', 'running'].includes(query.state.data?.status || '') ? 1000 : false, gcTime: 0 })
  const job = batch.data?.jobs?.[0]
  useEffect(() => {
    if (job?.status === 'completed' && job.run_id) {
      navigate({ to: '/compositions', search: { runId: job.run_id, view: 'results' }, replace: true })
      void queryClient.invalidateQueries({ queryKey: ['composition-results'] })
    }
  }, [job?.status, job?.run_id, navigate, queryClient])
  const active = ['queued', 'running'].includes(batch.data?.status || '')
  const editable = !busy && !active && !confirmation && !restoring
  const readiness = compositionReadiness({ operation, editable: editable && !admitting, name, allocations: allocations.map(row => row.percent), mode, fee, riskFree, windowSize, benchmarkReady,
    savedReady: Boolean(savedRun && !savedSelection.isFetching && !savedSelection.error && savedSelection.data?.saved_composition_identity.run_id === savedRun), start: startUtc, end: endUtc, mar })
  const readinessCopy: Record<string, [string, string]> = {
    busy: ['等待目前工作或確認完成', 'Wait for the current job or confirmation'], name: ['填寫組合名稱', 'Enter a composition name'], sources: ['加入策略', 'Add strategies'], allocations: ['各策略配置須大於 0%，合計 100%', 'Enter positive allocations totaling 100%'], fee: ['填寫有效再平衡成本（可為 0）', 'Enter a valid rebalance cost (zero is allowed)'], risk_free: ['填寫有效無風險利率', 'Enter a valid risk-free rate'], window: ['滾動期數須為 3 至 10000 的整數', 'Enter an integer rolling window from 3 to 10000'], saved_source: ['選擇並核對已保存組合', 'Select and verify a saved composition'], benchmark: ['選擇已核對的基準', 'Select a verified benchmark'], dates: ['填寫有效且有序的 UTC 時間', 'Enter valid ordered UTC times'], mar: ['填寫有效最低可接受報酬', 'Enter a valid minimum acceptable return'],
  }

  function addSource(accepted: Allocation) {
    if (!draftSuffix.current) draftSuffix.current = allocationDateSuffix()
    setAllocations(rows => {
      if (rows.length >= 32 || rows.some(row => sourceKey(row.identity) === sourceKey(accepted.identity))) return rows
      const next = [...rows, accepted]
      return manualWeights.current ? next : equallyWeighted(next)
    })
    setPairs([]); setError('')
  }
  function clearDraft() {
    manualWeights.current = false
    draftSuffix.current = ''
    setAllocations([]); setName(null); setPairs([])
    setMode(draftDefaults.mode); setSchedule(draftDefaults.schedule); setOperation(draftDefaults.operation)
    setFee(draftDefaults.fee); setRiskFree(draftDefaults.riskFree); setWindowSize(draftDefaults.windowSize)
    setStartUtc(''); setEndUtc(''); setMar(draftDefaults.mar)
    setBenchmarkKind(draftDefaults.benchmarkKind)
    setBenchmarkSourceRun(''); setBenchmarkCandidateId(''); setPassiveBenchmarkId(''); setSavedRun('')
    try { sessionStorage.removeItem(draftKey) } catch { /* Storage is optional. */ }
  }
  function removeSource(key: string) {
    if (allocations.length === 1) { clearDraft(); return }
    setAllocations(rows => {
      const remaining = rows.filter(row => sourceKey(row.identity) !== key)
      return manualWeights.current ? remaining : equallyWeighted(remaining)
    })
    setPairs([])
  }
  function changeWeight(key: string, percent: string) {
    if (percent.trim() && percentBps(percent) !== 0) manualWeights.current = true
    setAllocations(rows => rows.map(row => sourceKey(row.identity) === key ? { ...row, percent } : row))
  }
  function fillRemaining() {
    if (!canFill) return
    manualWeights.current = true
    const indexes = weightInputs.flatMap((weight, i) => weight === 0 ? [i] : [])
    const targets = indexes.length ? indexes : [allocations.length - 1]
    const share = Math.floor(remaining / targets.length)
    const tail = remaining - share * (targets.length - 1)
    setAllocations(allocations.map((row, i) => {
      if (!targets.includes(i)) return row
      const increment = i === targets[targets.length - 1] ? tail : share
      return { ...row, percent: ((weightInputs[i]! + increment) / 100).toFixed(2) }
    }))
  }
  function switchOperation(next: 'v1' | 'analyze_saved') {
    setOperation(next)
    setStartUtc(''); setEndUtc(''); setError('')
  }
  async function restoreComposition(result: CompositionResult) {
    if (!editable || restoreRequest.current) return
    if (submission.current) { setError(t('composition.restorePending')); return }
    const request = new AbortController()
    restoreRequest.current = request
    setRestoring(true)
    setError('')
    try {
      if (!result.sources.length || result.sources.length > 32 || result.sources.length !== result.weights_bps.length
        || result.weights_bps.some(weight => !Number.isSafeInteger(weight) || weight <= 0)
        || result.weights_bps.reduce((sum, weight) => sum + weight, 0) !== 10000
        || new Set(result.sources.map(source => sourceKey(source.identity))).size !== result.sources.length) {
        throw new Error(t('composition.restoreMismatch'))
      }
      const restored = await Promise.all(result.sources.map(async ({ identity, label }, i) => {
        const selection = await api.compositionSelection(identity.run_id, identity.candidate_id, request.signal)
        if (!sameSource(identity, selection.identity)) throw new Error(t('composition.restoreMismatch'))
        return { ...selection, label, percent: (result.weights_bps[i] / 100).toFixed(2) }
      }))
      if (request.signal.aborted) return
      const config = result.config
      const custom = result.execution_mode === 'reconfigure_new' && result.requested_window
      const benchmark = custom ? result.benchmark?.selection : undefined
      const start = custom ? new Date(custom.start_time_ms).toISOString().slice(0, -1) : ''
      const end = custom ? new Date(custom.end_time_ms).toISOString().slice(0, -1) : ''
      const suffix = text(' (調整)', ' (Adjusted)')
      setAllocations(restored)
      manualWeights.current = true
      setName(result.name.slice(0, 120 - suffix.length) + suffix)
      setMode(config?.mode ?? 'initial_only')
      setSchedule(config?.rebalance_schedule ?? 'monthly')
      setFee(String((config?.rebalance_fee_bps ?? 0) / 100))
      setRiskFree(String((result.calculation?.risk_free_rate_annual ?? config?.risk_free_rate_annual ?? .04) * 100))
      setWindowSize(String(config?.rolling_window ?? 60))
      setPairs(config?.rolling_pairs?.map(pair => pair.join(':')) ?? [])
      setOperation(custom ? 'reconfigure_new' : 'v1')
      setStartUtc(start)
      setEndUtc(end)
      setMar(String((result.calculation?.minimum_acceptable_return_annual ?? 0) * 100))
      setBenchmarkKind(benchmark?.kind ?? 'none')
      setBenchmarkSourceRun(benchmark?.kind === 'saved_strategy_nav' ? benchmark.identity.run_id : '')
      setBenchmarkCandidateId(benchmark?.kind === 'saved_strategy_nav' ? benchmark.identity.candidate_id : '')
      setPassiveBenchmarkId(benchmark?.kind === 'passive_total_return_price' ? benchmark.benchmark_id : '')
      setConfirmation(null)
      setSubmissionError('')
      navigate({ to: '/compositions', search: { view: 'configure' } })
    } catch (err) {
      if (!request.signal.aborted) setError(compositionError(err))
    } finally {
      if (restoreRequest.current === request) {
        restoreRequest.current = null
        setRestoring(false)
        request.abort()
      }
    }
  }
  function review() {
    setError('')
    if (readiness.length) { setError(readiness.map(reason => text(...readinessCopy[reason])).join('；')); return }
    if (operation === 'analyze_saved') {
      try {
        if (savedSelection.isFetching || savedSelection.error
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
      || !Number.isInteger(Number(windowSize)) || Number(windowSize) < 3 || Number(windowSize) > 10000) {
      setError(text('請填寫名稱、有效配置（合計 100%）、費用及統計設定。', 'Enter a name, valid allocations totaling 100%, fees and metric settings.')); return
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
      clearDraft()
      addBatch(response.batch_id)
      navigate({ to: '/compositions', search: { batchId: response.batch_id } })
      setConfirmation(null)
    } catch (err) { setSubmissionError(compositionError(err)) } finally { submitting.current = false; setBusy(false) }
  }

  return <div className="page-stack metrics-cosmos composition-page">
    <header className="metrics-header-shell metrics-header-top composition-header">
      <div className="composition-heading"><div className="section-title">{text('策略資金組合', 'Strategy allocation')}</div>
      <nav className="segmented-control composition-tabs" aria-label={text('組合頁面', 'Composition views')}>
      <button type="button" className={`subnav-link ${view === 'configure' ? 'active' : ''}`} aria-current={view === 'configure' ? 'page' : undefined} onClick={() => setView('configure')}>{text('配置', 'Configuration')}</button>
      <button type="button" className={`subnav-link ${view === 'results' ? 'active' : ''}`} aria-current={view === 'results' ? 'page' : undefined} onClick={() => setView('results')}>{text('回測結果', 'Results')}</button>
      </nav></div>
      {view === 'results' && <div className="composition-result-picker">
      {results.error && <p role="alert">{compositionError(results.error)}</p>}
      <select aria-label={text('回測結果', 'Results')} value={search.runId || ''} onChange={event => navigate({ to: '/compositions', search: { runId: event.target.value || undefined, view: 'results' } })}>
        <option value="">{results.isLoading ? text('正在載入已保存結果…', 'Loading saved results…') : text('選擇已保存結果', 'Select a saved result')}</option>
        {search.runId && !results.data?.rows.some(row => row.run_id === search.runId) && <option value={search.runId}>{text('目前結果', 'Current result')}</option>}
        {results.data?.rows.map(row => <option key={row.run_id} value={row.run_id}>{row.label}</option>)}
      </select>
      <CompositionPagination data={results.data} page={resultPage} setPage={setResultPage} />
    </div>}

      {view === 'configure' && <div className="composition-config-tools"><button type="button" className="ghost-button" disabled={!editable}
        onClick={() => switchOperation(operation === 'analyze_saved' ? 'v1' : 'analyze_saved')}>
        {operation === 'analyze_saved' ? text('返回建立策略組合', 'Back to composition builder') : text('分析已保存曲線', 'Analyze saved curve')}
      </button><button type="button" className="ghost-button" disabled={!editable || admitting || !hasDraft}
        onClick={() => { if (window.confirm(t('composition.clearDraftConfirm'))) clearDraft() }}>{t('composition.clearDraft')}</button></div>}
      {restoring && <p role="status" className="inline-loading">{t('composition.restoring')}</p>}
      {error && <p role="alert" className="composition-error">{error}</p>}
      {active && <p role="status">{text('已有組合工作排隊或執行中。', 'A composition is queued or running.')}</p>}
    </header>
    <div className="composition-builder" hidden={view !== 'configure'}>
      {(builderVisible || visitedBuilder) && <section className="composition-pane" hidden={!builderVisible} aria-labelledby="composition-library-title">
        <h2 id="composition-library-title">{text('策略與參數庫', 'Strategy library')}</h2>
        <Suspense fallback={<div className="composition-library-skeleton" aria-busy="true" />}>
          <CompositionSourcePicker allocations={allocations} active={builderVisible} editable={editable}
            onAdd={addSource} onRemove={removeSource} onPending={setAdmitting} />
        </Suspense>
      </section>}
      {view === 'configure' && <section className="composition-pane" aria-labelledby="composition-settings-title">
        <h2 id="composition-settings-title">{operation === 'analyze_saved' ? text('分析已保存曲線', 'Analyze saved curve') : text('配置工作台', 'Allocation workbench')}</h2>
        {operation !== 'analyze_saved' && <>
          <CompositionSelectionCart rows={allocations} editable={editable} onChange={changeWeight} onRemove={removeSource} />
        <AllocationMeter total={total} actions={allocations.length > 0 && <div className="composition-weight-actions">
          {canFill && <button type="button" className="ghost-button" disabled={!editable} onClick={fillRemaining}>
            {t('composition.fillRemaining').replace('{percent}', String(remaining / 100))}
          </button>}
          <button type="button" className="ghost-button" disabled={!editable} onClick={() => {
            manualWeights.current = true
            setAllocations(equallyWeighted)
          }}>{text('平均分配', 'Allocate equally')}</button>
        </div>} />
        </>}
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
        {operation !== 'analyze_saved' && <>
          <CompositionChoice label={text('配置方式', 'Allocation mode')} value={mode} onChange={setMode} disabled={!editable}
            options={[['initial_only', text('自由漂移', 'Let weights drift')], ['periodic', text('定期再平衡', 'Periodic rebalancing')]]} />
          {mode === 'periodic' && <div className="composition-reveal">
            <CompositionChoice label={text('再平衡頻率', 'Rebalance schedule')} value={schedule} onChange={setSchedule} disabled={!editable}
              options={[['daily', text('每日', 'Daily')], ['monthly', text('每月', 'Monthly')], ['quarterly', text('每季', 'Quarterly')], ['yearly', text('每年', 'Yearly')]]} />
            {schedule === 'every_observation' && <small>{text('目前設定：每個組合觀測點', 'Current schedule: Every observation')}</small>}
          </div>}
          <CompositionChoice label={text('組合期間', 'Composition period')} value={operation}
            onChange={value => setOperation(value)} disabled={!editable}
            options={[['v1', text('最長共同區間', 'Full overlapping history')], ['reconfigure_new', text('自訂區間', 'Custom dates')]]} />
        </>}
        {operation !== 'v1' && <div className="composition-reveal">
          <label>{text('開始時間（UTC）', 'Start time (UTC)')}<input type="datetime-local" step="0.001" value={startUtc} disabled={!editable} onChange={event => setStartUtc(event.target.value)} /></label>
          <label>{text('結束時間（UTC）', 'End time (UTC)')}<input type="datetime-local" step="0.001" value={endUtc} disabled={!editable} onChange={event => setEndUtc(event.target.value)} /></label>
          <label>{text('年化最低可接受報酬 MAR %', 'Annual minimum acceptable return MAR %')}<input value={mar} disabled={!editable} onChange={event => setMar(event.target.value)} /></label>
        </div>}
        <label>{text('組合名稱', 'Composition name')}<input value={name} maxLength={120} onChange={e => setName(e.target.value)} disabled={!editable} /></label>
        {operation !== 'analyze_saved' && <>
        <details className="composition-advanced"><summary>{text('進階設定', 'Advanced settings')}<small>{text(`再平衡總成本 ${mode === 'periodic' ? fee : '0'}% · 無風險利率 ${riskFree}% · 滾動 ${windowSize} 期`, `Total rebalance cost ${mode === 'periodic' ? fee : '0'}% · Risk-free ${riskFree}% · Rolling ${windowSize}`)}</small></summary>
        {mode === 'periodic' && <button type="button" className="ghost-button" aria-pressed={schedule === 'every_observation'} disabled={!editable}
          onClick={() => setSchedule(schedule === 'every_observation' ? 'monthly' : 'every_observation')}>{text('每個組合觀測點', 'Every observation')}</button>}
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
        {operation !== 'v1' && <section className="composition-benchmark"><h3>{text('可選比較基準', 'Optional comparison benchmark')}</h3><p className="section-subtitle">{text('選擇可用基準；結果不會自動換匯。', 'Choose an available benchmark; results are not converted between currencies.')}</p>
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
        </section>}
        <CompositionSubmitFooter missing={readiness.map(reason => text(...readinessCopy[reason]))} onReview={review} />
      </section>}
    </div>
    <dialog ref={dialog} className="composition-modal" aria-label={text('確認策略組合', 'Confirm composition')} onCancel={event => { if (busy) event.preventDefault(); else setConfirmation(null) }}>
    {confirmation && <>
      <div><h2>{confirmation.name}</h2><p>{text('確認後加入執行佇列。', 'Confirm to queue this composition.')}</p>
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
    {view === 'results' && <>
    {search.runId && <CompositionResultView key={search.runId} runId={search.runId} onAdjust={editable ? { label: t('composition.adjust'), run: restoreComposition } : undefined} onAnalyze={editable ? () => { setSavedRun(search.runId || ''); setOperation('analyze_saved'); setView('configure') } : undefined} />}
    {!search.runId && <p>{text('請選擇已保存的組合結果。', 'Select a saved composition result.')}</p>}</>}
  </div>
}

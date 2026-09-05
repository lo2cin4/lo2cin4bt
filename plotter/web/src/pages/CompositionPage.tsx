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
import { allocationTotal, equalAllocationPercents, percentBps, sourceKey, sourceSearch } from './compositionModel'
import type { Allocation, CompositionJob } from './compositionModel'
import { pendingComposition, prepareComposition, saveCompositionSubmission, clearCompositionSubmission } from './compositionSubmission'
import type { CompositionSubmission } from './compositionSubmission'

export const compositionError = (error: unknown) => error instanceof AppApiError ? error.detail : String(error instanceof Error ? error.message : error || '')

export function CompositionPage() {
  const text = useCompositionCopy()
  const navigate = useNavigate()
  const search = useRouterState({ select: state => state.location.search })
  const [picking, setPicking] = useState(false)
  const [resultPage, setResultPage] = useState(1)
  const [allocations, setAllocations] = useState<Allocation[]>([])
  const [name, setName] = useState('')
  const [mode, setMode] = useState<'initial_only' | 'periodic'>('initial_only')
  const [schedule, setSchedule] = useState('monthly')
  const [fee, setFee] = useState('0')
  const [riskFree, setRiskFree] = useState('4')
  const [windowSize, setWindowSize] = useState('60')
  const [pairs, setPairs] = useState<string[]>([])
  const [acknowledged, setAcknowledged] = useState(false)
  const [confirmation, setConfirmation] = useState<CompositionJob | null>(null)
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
  const batchId = search.batchId || ''
  const batch = useQuery({ queryKey: ['composition-batch', batchId], queryFn: () => api.getBatch(batchId), enabled: Boolean(batchId),
    refetchInterval: query => ['queued', 'running'].includes(query.state.data?.status || '') ? 1000 : false, gcTime: 0 })
  const job = batch.data?.jobs?.[0]
  useEffect(() => {
    if (job?.status === 'completed' && job.run_id) {
      navigate({ to: '/compositions', search: { runId: job.run_id }, replace: true })
      void results.refetch()
    }
  }, [job?.status, job?.run_id, navigate])
  const active = ['queued', 'running'].includes(batch.data?.status || '')
  const editable = !busy && !active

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
    const parsedFee = mode === 'initial_only' ? 0 : percentBps(fee)
    if (!name.trim() || !allocations.length || total !== 10000 || allocations.some(row => !percentBps(row.percent))
      || parsedFee === null || parsedFee >= 10000 || riskFree.trim() === '' || !Number.isFinite(Number(riskFree)) || Number(riskFree) <= -100
      || !Number.isInteger(Number(windowSize)) || Number(windowSize) < 3 || Number(windowSize) > 10000 || !acknowledged) {
      setError(text('請填寫名稱、有效配置（合計 100%）、費用及統計設定，並確認研究口徑。', 'Enter a name, valid allocations totaling 100%, fees and metric settings, and acknowledge the research basis.')); return
    }
    setConfirmation({ schema_version: 'strategy_composition_job.v1', name: name.trim(),
      config: { schema_version: 'strategy_composition.v1', mode, rebalance_schedule: mode === 'periodic' ? schedule : null,
        rebalance_fee_bps: parsedFee, risk_free_rate_annual: Number(riskFree) / 100, rolling_window: Number(windowSize),
        rolling_pairs: pairs.map(pair => pair.split(':').map(Number)), valuation_mode: 'unconverted_return_index' },
      sources: allocations.map(row => ({ identity: row.identity, weight_bps: percentBps(row.percent)! })) })
  }
  async function submit() {
    if (!confirmation || submitting.current) return
    submitting.current = true
    setBusy(true); setError(''); setSubmissionError('')
    try {
      const intent = submission.current?.job === confirmation ? submission.current : prepareComposition(confirmation, sessionStorage)
      submission.current = intent
      saveCompositionSubmission(intent, sessionStorage)
      const response = await api.createComposition(intent.job, intent.key)
      if (typeof response.batch_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(response.batch_id)) {
        throw new Error(text('伺服器未回傳有效批次，請保留原提交重試。', 'The server did not return a valid batch. Keep this submission and retry.'))
      }
      clearCompositionSubmission(intent.key, sessionStorage)
      submission.current = null
      addBatch(response.batch_id)
      navigate({ to: '/compositions', search: { batchId: response.batch_id } })
      setConfirmation(null)
    } catch (err) { setSubmissionError(compositionError(err)) } finally { submitting.current = false; setBusy(false) }
  }

  return <div className="page-stack composition-page">
    <SectionCard title={text('策略資金組合', 'Strategy allocation')} subtitle={text('選取確切回測及參數，以已扣成本的資金曲線組合；原策略結果保持不變。', 'Combine exact saved candidates using after-cost NAVs. Original results remain unchanged.')}>
      <p>{text('共同日期區間 · 最大來源週期 · 起點 100 · 完整資料重新計算績效', 'Common date range · Coarsest source period · Starts at 100 · Metrics from complete data')}</p>
      {error && <p role="alert" className="composition-error">{error}</p>}
      {active && <p role="status">{text('已有組合工作排隊或執行中。', 'A composition is queued or running.')}</p>}
    </SectionCard>
    <details className="composition-builder-panel" open={!search.runId}>
    <summary>{text('建立新組合／調整配置', 'Create a composition / edit allocations')}</summary>
    <div className="composition-builder">
      <SectionCard title={text('策略與資金配置', 'Strategies and allocations')} subtitle={text(`已加入 ${allocations.length} / 32 個策略參數組合`, `${allocations.length} / 32 source candidates added`)}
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
      </SectionCard>
      <SectionCard title={text('組合設定', 'Composition settings')}>
        <label>{text('組合名稱', 'Composition name')}<input value={name} maxLength={120} onChange={e => setName(e.target.value)} disabled={!editable} /></label>
        <label>{text('配置方式', 'Allocation mode')}<select aria-label={text('配置方式', 'Allocation mode')} value={mode} disabled={!editable} onChange={e => setMode(e.target.value as typeof mode)}>
          <option value="initial_only">{text('僅初始配置（之後自由漂移）', 'Initial only (weights drift)')}</option>
          <option value="periodic">{text('定期再平衡', 'Periodic rebalancing')}</option></select></label>
        {mode === 'periodic' && <>
          <label>{text('再平衡頻率', 'Rebalance schedule')}<select aria-label={text('再平衡頻率', 'Rebalance schedule')} value={schedule} onChange={e => setSchedule(e.target.value)} disabled={!editable}>
            {[['every_observation', '每個組合觀測點', 'Every observation'], ['daily', '每日', 'Daily'], ['monthly', '每月', 'Monthly'], ['quarterly', '每季', 'Quarterly'], ['yearly', '每年', 'Yearly']].map(([value, zh, en]) => <option value={value} key={value}>{text(zh, en)}</option>)}
          </select></label>
        </>}
        <details className="composition-advanced"><summary>{text('進階設定', 'Advanced settings')}<small>{text(`轉移費率 ${mode === 'periodic' ? fee : '0'}% · 無風險利率 ${riskFree}% · 滾動 ${windowSize} 期`, `Transfer fee ${mode === 'periodic' ? fee : '0'}% · Risk-free ${riskFree}% · Rolling ${windowSize}`)}</small></summary>
        {mode === 'periodic' && <label>{text('策略間轉移費率 %', 'Outer transfer fee %')}<input inputMode="decimal" value={fee} onChange={e => setFee(e.target.value)} disabled={!editable} /></label>}
        <p className="section-subtitle">{text('來源成本不重複扣除。外層費用按買入及贖回金額合計計算；再平衡使用當時已知資金，不提前使用下一期回報。', 'Source costs are not charged again. Outer fees apply to purchases plus redemptions using then-available NAVs.')}</p>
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
        <label className="composition-check"><input type="checkbox" checked={acknowledged} onChange={e => setAcknowledged(e.target.checked)} disabled={!editable} />
          {text('此為未換匯收益指數研究，不代表 USD＝USDT，也不是實盤資金或共享保證金模擬。', 'This is unconverted return-index research, not USD=USDT, live cash or shared margin simulation.')}</label>
      </SectionCard>
    </div>
    <div className="composition-allocation-footer" data-testid="composition-allocation-footer">
      <div aria-live="polite"><strong className={total === 10000 ? 'composition-valid' : 'composition-error'}>{text('配置合計', 'Total allocation')}：{total === null ? '—' : total / 100}% / 100%</strong>
        <small>{total === null ? text('請填寫每個策略的比例（最多兩位小數）。', 'Enter each allocation with up to two decimal places.')
          : total < 10000 ? text(`尚欠 ${(10000 - total) / 100}%`, `${(10000 - total) / 100}% remaining`)
          : total > 10000 ? text(`超出 ${(total - 10000) / 100}%`, `${(total - 10000) / 100}% over allocated`)
          : text('配置已達 100%，請確認名稱及研究口徑。', '100% allocated. Check the name and research acknowledgement.')}</small></div>
      <button className="primary-button" type="button" disabled={!editable || total !== 10000 || !allocations.length || !acknowledged} onClick={review}>{text('檢查並確認配置', 'Review allocation')}</button>
    </div>
    </details>
    {picking && <CompositionSourcePicker allocations={allocations} onAdd={addSources} onClose={() => setPicking(false)} />}
    <dialog ref={dialog} className="composition-modal" aria-label={text('確認策略組合', 'Confirm composition')} onCancel={event => { if (busy) event.preventDefault(); else setConfirmation(null) }}>
    {confirmation && <>
      <div><h2>{confirmation.name}</h2><p>{text('確認後會保存配置，加入現有逐一執行佇列。來源在執行時再次驗證，成功結果會保護其來源免被清除。', 'Confirmation saves the config and submits to the existing sequential queue. Sources are revalidated and protected from deletion after success.')}</p>
        {submissionError && <p role="alert" className="composition-error">{submissionError}<br />{text('重試會沿用同一次提交。亦可到執行中心核對原工作。', 'Retry reuses the same submission. You can also check the original job in the Run Center.')}</p>}
        <ul>{confirmation.sources.map((row, i) => <li key={sourceKey(row.identity)}>{i + 1}. {row.identity.candidate_id} — {row.weight_bps / 100}%</li>)}</ul>
        <p>{text('配置方式', 'Mode')}：{confirmation.config.mode === 'initial_only' ? text('初始配置', 'Initial only') : `${text('定期再平衡', 'Periodic')} · ${confirmation.config.rebalance_schedule}`}</p>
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
      {job?.error && <p role="alert" className="composition-error">{job.error}</p>}
      <div className="composition-log">{(job?.log_events || []).slice(-8).map((event: unknown, i: number) => <div key={i}>{formatRunLogLine(event, language)}</div>)}</div>
      {active && <button type="button" onClick={() => { void api.cancelBatch(batchId).then(() => batch.refetch()).catch(err => setError(compositionError(err))) }}>{text('停止', 'Stop')}</button>}
    </SectionCard>}
    <SectionCard title={text('已儲存的策略組合', 'Saved compositions')}>
      {results.error && <p role="alert">{compositionError(results.error)}</p>}
      {!results.data?.total_rows && <p>{text('尚無已完成組合。', 'No completed compositions yet.')}</p>}
      {results.data?.rows.map(row => <div className="composition-candidate" key={row.run_id}><Link to="/compositions" search={{ runId: row.run_id }}>{row.label}</Link><small>{row.created_at}</small></div>)}
      <CompositionPagination data={results.data} page={resultPage} setPage={setResultPage} />
    </SectionCard>
    {search.runId && <CompositionResultView key={search.runId} runId={search.runId} />}
  </div>
}

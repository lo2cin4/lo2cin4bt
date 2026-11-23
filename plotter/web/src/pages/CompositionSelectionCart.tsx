import { useEffect, useRef, useState } from 'react'
import { useCompositionCopy } from './CompositionControls'
import { candidateParameterLabel, sourceKey, type Candidate, type CatalogRun, type Selection } from './compositionModel'

// Only compatibility-checked sources may enter the cart. The server repeats
// the exact identity check when a composition is finally submitted.
export type PendingSource = { run: CatalogRun; candidate: Candidate; selection: Selection; percent: string }
export const pendingKey = ({ run, candidate }: Pick<PendingSource, 'run' | 'candidate'>) => sourceKey({ run_id: run.run_id, candidate_id: candidate.candidate_id })

// The picker owns the one selection list. This panel stores only the temporary
// removal checkmarks; removing a row also unchecks its original candidate card.
export function CompositionSelectionCart({ rows, busy, zh, onRemove, onBack, onPercent }: {
  rows: PendingSource[]; busy: boolean; zh: boolean;
  onPercent: (key: string, percent: string) => void
  onRemove: (keys: Set<string>) => void; onBack: () => void
}) {
  const text = useCompositionCopy()
  const allCheckbox = useRef<HTMLInputElement>(null)
  const [marked, setMarked] = useState<Set<string>>(new Set())
  const keys = new Set(rows.map(pendingKey))
  const selectedKeys = new Set([...marked].filter(key => keys.has(key)))
  const allMarked = rows.length > 0 && selectedKeys.size === rows.length
  useEffect(() => {
    const current = new Set(rows.map(pendingKey))
    setMarked(previous => new Set([...previous].filter(key => current.has(key))))
  }, [rows])
  useEffect(() => {
    if (allCheckbox.current) allCheckbox.current.indeterminate = selectedKeys.size > 0 && !allMarked
  }, [selectedKeys.size, allMarked])

  function remove(keysToRemove: Set<string>) {
    if (busy) return
    onRemove(keysToRemove)
    setMarked(previous => new Set([...previous].filter(key => !keysToRemove.has(key))))
  }

  return <section className="composition-picker-pane composition-picker-cart" aria-label={text('已選參數清單', 'Selected parameter list')}>
    <div className="composition-picker-pane-heading">
      <button type="button" className="composition-cart-back" onClick={onBack}>{text('← 繼續選擇', '← Continue choosing')}</button>
      <h3 id="composition-cart-title" tabIndex={-1}>{text(`3. 已選清單（${rows.length}）`, `3. Selected (${rows.length})`)}</h3>
      <p className="composition-cart-hint">{text('勾選清單項目可批量移除；只取消本次選擇，不會刪除回測。', 'Check items to remove them from this selection. Saved backtests are not deleted.')}</p>
      <div className="composition-cart-toolbar">
        <label className="composition-cart-select-all"><input ref={allCheckbox} type="checkbox" checked={allMarked} disabled={busy || !rows.length}
          onChange={event => setMarked(event.target.checked ? keys : new Set())} />{text('全選待移除項目', 'Select all for removal')}</label>
        <button type="button" disabled={busy || !selectedKeys.size} onClick={() => remove(selectedKeys)}>{text(`移除勾選（${selectedKeys.size}）`, `Remove checked (${selectedKeys.size})`)}</button>
      </div>
    </div>
    <div className="composition-picker-scroll">
      {!rows.length && <p className="composition-picker-empty">{text('尚未選擇參數。勾選後會集中顯示於此，切換策略或分頁亦會保留。', 'No parameters selected. Checked candidates stay here across runs and pages.')}</p>}
      <ol className="composition-cart-list">{rows.map((item, index) => {
        const key = pendingKey(item)
        const label = candidateParameterLabel(item.candidate, zh)
        return <li key={key} className="composition-cart-item" data-marked={selectedKeys.has(key)}>
          <label className="composition-cart-choice"><input type="checkbox" checked={selectedKeys.has(key)} disabled={busy}
            aria-label={text(`勾選移除 ${index + 1}：${item.run.label} · ${label} · ${item.run.run_id}`, `Mark item ${index + 1} for removal: ${item.run.label} · ${label} · ${item.run.run_id}`)}
            onChange={event => setMarked(previous => {
              const next = new Set(previous)
              if (event.target.checked) next.add(key); else next.delete(key)
              return next
            })} />
            <span><strong>{item.run.label}</strong><span className="composition-cart-parameters">{label}</span>
              <small>{text('批次', 'Run')} {item.run.run_id}</small>
              {!Object.keys(item.candidate.parameters).length && <small>{item.candidate.candidate_id}</small>}
            </span>
          </label>
          <label>{text('配置 %', 'Weight %')}<input aria-label={text(`策略 ${index + 1} 配置 %`, `Source ${index + 1} weight %`)} inputMode="decimal" maxLength={6} placeholder="0" value={item.percent} disabled={busy} onChange={e => onPercent(key, e.target.value)} /></label>
          <button type="button" className="composition-cart-remove" disabled={busy} aria-label={text(`移除此參數 ${index + 1}`, `Remove parameter ${index + 1}`)}
            onClick={() => remove(new Set([key]))}>×</button>
        </li>
      })}</ol>
    </div>
  </section>
}

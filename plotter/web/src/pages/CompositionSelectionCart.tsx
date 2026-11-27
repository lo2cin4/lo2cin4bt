import { Link } from '../routing'
import { sourceKey, sourceSearch, type Allocation } from './compositionModel'
import { useCompositionCopy } from './CompositionControls'

export function CompositionSelectionCart({ rows, editable, onChange, onRemove }: {
  rows: Allocation[]; editable: boolean; onChange: (key: string, percent: string) => void; onRemove: (key: string) => void
}) {
  const text = useCompositionCopy()
  if (!rows.length) return <p className="muted">{text('從左欄加入策略，系統會先平均分配。', 'Add strategies on the left to start with equal weights.')}</p>
  return <ol className="composition-allocation-list">{rows.map((row, index) => {
    const key = sourceKey(row.identity)
    const name = row.label.split('|')[0].trim() || row.label
    const label = (index + 1) + '. ' + name
    const identity = row.identity.run_id + ' / ' + row.identity.candidate_id
    return <li className="composition-allocation" key={key}>
      <div className="composition-allocation-source" title={row.label + '\n' + (row.parameterLabel ?? '') + '\n' + identity}>
        <strong>{label}</strong>{row.parameterLabel && <small>{row.parameterLabel}</small>}
      </div>
      <label><input aria-label={text('策略 ' + (index + 1) + ' 配置 %', 'Source ' + (index + 1) + ' allocation %')}
        inputMode="decimal" value={row.percent} disabled={!editable} placeholder="0.00" maxLength={6}
        onChange={event => onChange(key, event.target.value)} />%</label>
      <Link to="/metrics/backtests" search={sourceSearch(row.identity)} title={identity} aria-label={text('查看原回測', 'View source backtest')}>↗</Link>
      <button className="ghost-button" type="button" aria-label={text('移除策略 ' + (index + 1), 'Remove source ' + (index + 1))}
        disabled={!editable} onClick={() => onRemove(key)}>×</button>
    </li>
  })}</ol>
}

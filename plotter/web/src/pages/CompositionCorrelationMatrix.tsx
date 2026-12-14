import { useState } from 'react'
import { SectionCard } from '../components/SectionCard'
import { useCompositionCopy } from './CompositionControls'
import type { CompositionCharts, CompositionPublicResult, CorrelationMatrix } from './compositionModel'

const correlations = ['pearson', 'spearman', 'drawdown'] as const
const frequencies = ['joint_loss_frequency', 'joint_drawdown_frequency'] as const
type Mode = typeof correlations[number] | typeof frequencies[number]
type Sources = CompositionPublicResult['sources']

const colors = ['#10594c', '#184e44', '#21463d', '#293c35', '#34302d', '#584327', '#754723', '#80392b', '#922f36']
const clipped = { whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' } as const
const decimal = (value: number | null) => value == null ? '—' : value.toFixed(2)

function Diversification({ matrix, sources }: { matrix: CorrelationMatrix; sources: Sources }) {
  const text = useCompositionCopy()
  function card(label: string, value: number | null, note: string, count = false) {
    return <div style={{ minWidth: 0, padding: 10, display: 'flex', flexDirection: 'column' }}>
      <span className="section-subtitle" style={{ flex: 1, fontSize: 13 }}>{label}</span>
      <strong style={clipped} title={value == null ? undefined : String(value)}>{count ? value : decimal(value)}</strong>
      <small style={clipped} title={note}>{note}</small>
    </div>
  }
  function pairCard(label: string, pair: CorrelationMatrix['max_pairwise_correlation']) {
    return card(label, pair?.value ?? null, pair
      ? `${pair.left + 1} ↔ ${pair.right + 1} · ${sources[pair.left].label} / ${sources[pair.right].label}`
      : text('沒有有效配對', 'No valid pairs'))
  }
  return <div className="composition-metrics" style={{ gridTemplateColumns: 'repeat(auto-fit,minmax(min(100%,150px),1fr))', gap: 8 }}>
    {card(text('平均兩兩相關係數', 'Average Pearson'), matrix.average_pairwise_correlation,
      text(`有效配對數 ${matrix.valid_pair_count}`, `Valid pairs · ${matrix.valid_pair_count}`))}
    {pairCard(text('最高相關配對', 'Highest Pearson'), matrix.max_pairwise_correlation)}
    {pairCard(text('最低相關配對', 'Lowest Pearson'), matrix.min_pairwise_correlation)}
    {card(text('分散比率', 'Diversification ratio'), matrix.diversification_ratio, text('按目標權重計算', 'Target weights'))}
    {card(text('有效策略數（權重）', 'Effective N (weights)'), matrix.effective_strategy_count, matrix.effective_strategy_count_method)}
    {card(text('重疊樣本數', 'Overlapping returns'), matrix.overlap_return_count, text('每日報酬（UTC）', 'Daily returns · UTC'), true)}
  </div>
}

// Older correlations and interval frequencies arrive as the saved upper triangle.
function savedIntervals(size: number, pairs: CompositionCharts['correlations'], mode: Mode) {
  const cells = Array.from({ length: size }, () => Array<number | null>(size).fill(null))
  for (const pair of pairs) {
    const { left, right } = pair
    // Saved analyses retain Metric objects, while Parquet chart rows are flat.
    const field = pair[mode]
    const value = typeof field === 'object' ? field?.value : field
    if (typeof left === 'number' && typeof right === 'number' && cells[left] && cells[right] && typeof value === 'number') {
      cells[left][right] = cells[right][left] = value
    }
  }
  return cells
}

export function CompositionCorrelationMatrix({ result, pairs = [] }: {
  result: CompositionPublicResult; pairs?: CompositionCharts['correlations']
}) {
  const text = useCompositionCopy()
  const [selected, setMode] = useState<Mode>('pearson')
  const { sources, correlation_matrix: matrix } = result
  const title = text('策略相關性矩陣', 'Strategy Correlation Matrix')
  const missing = text('這份結果未保存每日相關性矩陣。', 'This result has no saved daily correlation matrix.')
  if (sources.length < 2 || (!matrix && !pairs.length)) {
    return <SectionCard title={title}><p className="section-subtitle">{sources.length < 2
      ? text('至少需要兩個策略才能比較相關性。', 'At least two strategies are needed to compare correlations.')
      : missing}</p></SectionCard>
  }

  const labels = {
    pearson: text('報酬 Pearson', 'Pearson returns'), spearman: text('報酬 Spearman', 'Spearman returns'),
    drawdown: text('回撤相關性', 'Drawdown'), joint_loss_frequency: text('同時虧損比例', 'Joint loss frequency'),
    joint_drawdown_frequency: text('同時回撤比例', 'Joint drawdown frequency'),
  }
  const modes = [...(matrix ? correlations : correlations.slice(0, 2)), ...(pairs.length ? frequencies : [])]
  const mode = modes.includes(selected) ? selected : 'pearson'
  const frequency = mode === 'joint_loss_frequency' || mode === 'joint_drawdown_frequency'
  const cells = matrix && !frequency ? matrix[mode] : savedIntervals(sources.length, pairs, mode)
  const names = sources.map(({ label, identity }, i) => `${i + 1}. ${label} (${identity.candidate_id} · ${identity.run_id})`)
  const basis = frequency || !matrix ? text('共同估值區間', 'Aligned valuation intervals')
    : mode === 'drawdown' ? text('每日回撤的 Pearson 相關性（UTC）', 'Pearson of daily drawdowns · UTC')
      : text('每日報酬（UTC）', 'Daily returns · UTC')
  const undefinedText = frequency ? text('沒有資料', 'Unavailable') : text('變異數為零或樣本不足', 'Zero variance or too few observations')
  const column = { textAlign: 'center', minWidth: 64, padding: '10px 6px' } as const
  return <SectionCard title={title} subtitle={matrix
    ? text('配對摘要以每日報酬的 Pearson 相關係數計算。', 'Pair summaries use daily Pearson return correlations.')
    : missing}>
    {matrix && <Diversification matrix={matrix} sources={sources} />}
    <div className="composition-choice" role="group" aria-label={text('相關性種類', 'Correlation measure')}>
      {modes.map(key => <button type="button" className="ghost-button" key={key} aria-pressed={mode === key} onClick={() => setMode(key)}>{labels[key]}</button>)}
    </div>
    <div className="composition-inline" style={{ flexWrap: 'wrap', marginBottom: 8 }}>
      <span className="section-subtitle">{basis}</span>
      <span className="composition-inline" style={{ marginInlineStart: 'auto', gap: 8, whiteSpace: 'nowrap' }}>
        {frequency ? '0%' : text('反向 −1', 'Opposite −1')}
        <span aria-hidden="true" style={{ width: 105, fontSize: 12, textAlign: 'center', borderRadius: 3, background: `linear-gradient(90deg,${colors.join(',')})` }}>{frequency ? '50%' : '0'}</span>
        {frequency ? '100%' : text('+1 同向', '+1 Together')}
      </span>
    </div>
    <div className="composition-table-scroll">
      <table className="composition-matrix" aria-label={`${title} · ${labels[mode]} · ${basis}`} style={{ borderCollapse: 'separate', borderSpacing: 3, fontVariantNumeric: 'tabular-nums' }}>
        <thead><tr>
          <th scope="col" style={{ left: 0, zIndex: 2, padding: 8, width: 'min(30vw,260px)' }}>{text('策略', 'Strategy')}</th>
          {names.map((name, i) => <th scope="col" key={i} title={name} aria-label={name} style={{ ...column, zIndex: 1 }}>{i + 1}</th>)}
        </tr></thead>
        <tbody>{cells.map((row, i) => <tr key={i}>
          <th scope="row" title={names[i]} style={{ left: 0, top: 'auto', padding: 8 }}>
            <div style={{ ...clipped, maxWidth: 'min(30vw,240px)' }}>{i + 1}. {sources[i].label}</div>
          </th>
          {row.map((value, j) => {
            const color = value == null ? 'var(--soft-card)' : colors[Math.round((frequency ? value : (value + 1) / 2) * (colors.length - 1))]
            const tooltip = [names[i], names[j], labels[mode] + ' · ' + basis, value ?? undefinedText].join('\n')
            return <td key={j} title={tooltip} style={{ ...column, color: 'var(--white)', background: color, borderRadius: 4 }}>
              {frequency && value != null ? (100 * value).toFixed(2) + '%' : decimal(value)}
            </td>
          })}
        </tr>)}</tbody>
      </table>
    </div>
    {!frequency && <small>— {undefinedText}</small>}
  </SectionCard>
}

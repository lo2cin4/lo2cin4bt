import type { ReactNode } from 'react'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Plot } from '../components/LazyPlot'
import { SectionCard } from '../components/SectionCard'
import { formatTwoDecimals, safeUtcString } from '../frontendTruth.js'
import type { FactorCopy } from '../i18n/factorResearch'
import { holdoutUsed, modelLabel, type Study } from './factorResearch'

type Props = { study: Study; t: FactorCopy }

// MSE and permutation effects are often smaller than a two-decimal display can show.
function value(n?: number | null) {
  return n != null && Number.isFinite(n) ? n.toLocaleString(undefined, { maximumSignificantDigits: 4 }) : '—'
}

export function ResearchTable({ label, columns, rows }: {
  label: string; columns: string[]; rows: ReactNode[][]
}) {
  return <div className="data-table-wrap paged-table-wrap">
    <table className="data-table" style={{ minWidth: 'max-content' }} aria-label={label}>
      <thead><tr>{columns.map(column => <th key={column} scope="col">{column}</th>)}</tr></thead>
      <tbody>{rows.map((cells, index) => <tr key={index}>
        {cells.map((cell, i) => <td key={columns[i]}>{cell}</td>)}
      </tr>)}</tbody>
    </table>
  </div>
}

function Metrics({ items }: { items: [string, ReactNode, string?][] }) {
  return <div className="metric-grid result-summary-grid" style={{ alignItems: 'stretch' }}>
    {items.map(([label, entry, hint]) => <div className="metric-card compact" key={label}>
      <div className="metric-label">{label}</div>
      <strong className="metric-value">{entry}</strong>
      {hint && <div className="muted">{hint}</div>}
    </div>)}
  </div>
}

function FactorEvaluation({ study, t }: Props) {
  const { factor_ids: ids, factor_eval: evaluations, diagnostics } = study
  const cluster = (i: number) => ids[i] ?? t.cluster + ' ' + (i - ids.length + 1)
  return <SectionCard title={t.evaluation} subtitle={t.icHint}>
    <ResearchTable label={t.evaluation}
      columns={[t.factor, t.horizon, t.n, 'IC', 'ICIR', t.rank, t.monotonicity, t.spread]}
      rows={evaluations.flatMap((factor, i) => factor.decay.map(row => [
        ids[i], row.horizon, row.pearson.count, value(row.pearson.mean), value(row.pearson.icir),
        value(row.spearman.mean), value(row.quantiles?.monotonicity), formatTwoDecimals(row.quantiles?.spread, true),
      ]))} />
    <p className="muted">{t.quantileHint}</p>
    <div className="section-subheading">{t.diagnostics}</div>
    <ResearchTable label={t.diagnostics}
      columns={[t.asset, t.factor, 'ADF t', 'KPSS', 'VIF', 'Granger F', t.weight]}
      rows={Object.entries(diagnostics).flatMap(([symbol, group]) => ids.map((id, i) => {
        const test = evaluations[i].stationarity[symbol]
        const vif = group.vif?.[i]
        return [symbol, id, value(test?.adf_t), value(test?.kpss_level),
          vif === 'collinear' ? t.collinear : value(vif?.finite),
          value(group.granger[i]?.f_statistic), formatTwoDecimals(group.hrp?.weights[i], true)]
      }))} />
    <p className="muted">{t.diagnosticHint}</p>
    <details className="matrix-rule-editor">
      <summary>{t.clusters}</summary>
      <p className="muted">{t.clusterHint}</p>
      <ResearchTable label={t.clusters} columns={[t.asset, t.cluster, t.merge, t.distance]}
        rows={Object.entries(diagnostics).flatMap(([symbol, group]) => group.hrp?.merges.length
          ? group.hrp.merges.map(({ left, right, distance }, i) =>
            [symbol, cluster(ids.length + i), cluster(left) + ' + ' + cluster(right), value(distance)])
          : [[symbol, '—', '—', '—']])} />
    </details>
  </SectionCard>
}

function ModelResults({ study, t }: Props) {
  const { manifest, importance, oos, anti_overfitting: risk } = study
  const used = holdoutUsed(study)
  return <>
    <SectionCard title={t.ml} subtitle={t.oosHint}
      actions={<span className={used ? 'mini-badge' : 'status-badge warn'}>{used ? t.receipt : t.missingReceipt}</span>}>
      <div className="control-row-wrap">
        <strong>{modelLabel(manifest.model_kind)}</strong>
        {manifest.model_kind.includes('+') && <span className="mini-badge">{t.meta}</span>}
        <span>{t.trials} · {manifest.trial_count}</span>
        {used && <span>{t.holdout} · {safeUtcString(study.receipt.seal.holdout_start_ts / 1e6)}</span>}
      </div>
      {manifest.model_kind.includes('+') && <p className="muted">{t.metaHint}</p>}
      <ResearchTable label={t.ml} columns={[t.period, t.examples, 'IC', 'MSE', t.hit]}
        rows={(['development', 'holdout'] as const).map(period => {
          const row = oos[period]
          return [t[period], row.count, value(row.ic), value(row.mse), formatTwoDecimals(row.hit_rate, true)]
        })} />
    </SectionCard>
    <SectionCard title={t.importance} subtitle={t.importanceHint}>
      <ResearchTable label={t.importance} columns={[t.factor, 'MDI', 'MDA', 'SFI']}
        rows={study.factor_ids.map((id, i) => [
          id, value(importance?.mdi[i]), value(importance?.mda[i]), value(importance?.sfi[i]),
        ])} />
    </SectionCard>
    <SectionCard title={t.risk} subtitle={t.riskHint}
      actions={<span className="mini-badge">{t.comparisons} · {risk.comparison_count}</span>}>
      <div className="control-row-wrap">
        <span>{t.sessions} · {risk.sessions}</span>
        <span>{t.dsrTrials} · {risk.trial_count}</span>
        <span>PBO {t.sessions} · {risk.pbo_sessions}</span>
      </div>
      <Metrics items={[
        ['PSR', formatTwoDecimals(risk.psr, true), t.psr],
        ['DSR', formatTwoDecimals(risk.dsr, true), t.dsr],
        ['PBO', formatTwoDecimals(risk.pbo, true), t.pbo],
        ['FDR', value(risk.fdr), t.fdr],
      ]} />
    </SectionCard>
  </>
}

export function FactorStudy({ study, t }: Props) {
  const { backtest: result } = study
  return <>
    <FactorEvaluation study={study} t={t} />
    <ModelResults study={study} t={t} />
    <SectionCard title={t.backtest} subtitle={t.backtestHint}>
      <Metrics items={[
        [t.initial, formatTwoDecimals(result.start_equity)],
        [t.final, formatTwoDecimals(result.final_equity)],
        [t.total, formatTwoDecimals(result.total_return, true)],
        [t.drawdown, formatTwoDecimals(result.intraday_max_drawdown, true)],
        [t.turnover, formatTwoDecimals(result.average_turnover, true)],
        [t.exposure, formatTwoDecimals(result.average_gross_exposure, true)],
        [t.rebalances, result.active_rebalances],
      ]} />
      <Plot defer className="plot-card" useResizeHandler config={plotConfig} style={{ width: '100%' }}
        data={[{
          type: 'scatter', mode: 'lines', name: t.equity, line: { color: '#e8b97d', width: 2 },
          x: result.daily_events.map(row => row.date),
          y: result.daily_events.map(row => row.equity_after_trade),
          hovertemplate: '%{x|%Y-%m-%d} · %{y:,.2f}<extra></extra>',
        }]}
        layout={makeChartLayout({ yTitle: t.equity, xaxis: { type: 'date' }, yaxis: { tickformat: ',.2f' } })} />
    </SectionCard>
  </>
}

use super::{
    bet_size, execute, fit_meta, hash_json, read_signal, sample_uniqueness, seal_signal,
    Allocation, AlphaResult, Clock, Execution, FoldPolicy, HoldoutReceipt, HoldoutSeal,
    HoldoutVault, Market, MetaSample, Model, ModelSpec, SignalManifest, SignalRow, SignalSource,
    Span,
};
use crate::{
    computed_fields::returns::simple_return,
    factor_eval::{self, Asset, EvalConfig, FactorEvaluation, Mode},
    factor_store::{read_factor, FactorTable},
    TimelineAccountingSummary,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResearchRequest {
    pub signal_id: String,
    pub market: Market,
    /// One verified store per feature, in identical factor order per symbol.
    pub factors: BTreeMap<String, Vec<PathBuf>>,
    pub model: ModelSpec,
    pub meta: Option<ModelSpec>,
    pub bet_steps: Option<u32>,
    pub fold_policy: FoldPolicy,
    pub trial_count: usize,
    pub vault_dir: PathBuf,
    pub execution: Execution,
}

#[derive(Debug, Serialize)]
pub struct Study {
    /// Diagnostics on the initial training prefix only. Never a global filter.
    pub factor_eval: Vec<FactorEvaluation>,
    pub manifest: SignalManifest,
    pub receipt: HoldoutReceipt,
    pub backtest: TimelineAccountingSummary,
}

type Panel = BTreeMap<String, Vec<FactorTable>>;

fn load_panel(req: &ResearchRequest, clock: &Clock) -> AlphaResult<Panel> {
    if !req.factors.keys().eq(req.market.bars.keys()) {
        return Err("factor and price universes differ".into());
    }
    let mut panel = Panel::new();
    for (symbol, dirs) in &req.factors {
        let tables = dirs
            .iter()
            .map(|path| read_factor(path))
            .collect::<Result<Vec<_>, _>>()?;
        if tables.is_empty()
            || tables.iter().any(|t| {
                !t.rows
                    .iter()
                    .map(|r| r.decision_ts)
                    .eq(clock.closes.iter().copied())
            })
        {
            return Err(format!("missing factor or misaligned decision grid for {symbol}").into());
        }
        panel.insert(symbol.clone(), tables);
    }
    let base = panel.first_key_value().ok_or("empty factor panel")?.1;
    let mut ids = std::collections::BTreeSet::new();
    if base.iter().any(|f| !ids.insert(&f.manifest.spec.factor_id)) {
        return Err("duplicate feature identity".into());
    }
    let first = &base[0].manifest;
    for tables in panel.values() {
        for (t, b) in tables.iter().zip(base) {
            if hash_json(&t.manifest.spec.expression_or_template)?
                != hash_json(&b.manifest.spec.expression_or_template)?
            {
                return Err("factor definition differs across symbols".into());
            }
        }
        if tables.len() != base.len()
            || tables.iter().zip(base.iter()).any(|(t, b)| {
                let m = &t.manifest;
                m.spec.clock != first.spec.clock
                    || m.input_fingerprints.pit_data_sha256
                        != first.input_fingerprints.pit_data_sha256
                    || m.spec.factor_id != b.manifest.spec.factor_id
                    || m.spec.version != b.manifest.spec.version
                    || m.spec.unit != b.manifest.spec.unit
            })
        {
            return Err("incompatible factor identity, PIT snapshot or clock".into());
        }
    }
    Ok(panel)
}

fn evaluate_prefix(
    panel: &Panel,
    market: &Market,
    clock: &Clock,
    end: usize,
    horizon: usize,
) -> AlphaResult<Vec<FactorEvaluation>> {
    let cfg = EvalConfig {
        mode: if panel.len() == 1 {
            Mode::TimeSeries { block_size: end }
        } else {
            Mode::CrossSectional
        },
        horizons: vec![horizon],
        quantiles: 2,
        min_samples: 2,
        adf_lags: 0,
        kpss_lags: 1,
    };
    let closes: Vec<Vec<_>> = market
        .bars
        .values()
        .map(|bars| {
            bars[..end]
                .iter()
                .zip(&clock.closes)
                .map(|(b, &ts)| (ts, Some(b.close)))
                .collect()
        })
        .collect();
    let mut results = Vec::new();
    for col in 0..panel.first_key_value().ok_or("missing factors")?.1.len() {
        let assets: Vec<_> = panel
            .iter()
            .zip(&closes)
            .map(|((symbol, tables), prices)| Asset {
                symbol,
                factor: &tables[col].rows[..end],
                closes: prices,
            })
            .collect();
        results.push(factor_eval::evaluate(&assets, &cfg, None)?);
    }
    Ok(results)
}

struct Example<'a> {
    symbol: &'a str,
    features: Vec<f64>,
    span: Span,
    // Written only by the prediction loop, never inferred from a label.
    direction: Option<(i8, usize)>,
}

impl Example<'_> {
    fn outcome(&self, market: &Market) -> f64 {
        let bars = &market.bars[self.symbol];
        simple_return(bars[self.span.t1].close, bars[self.span.t0 + 1].open)
    }
}

fn examples<'a>(
    panel: &'a Panel,
    origins: std::ops::Range<usize>,
    p: &FoldPolicy,
) -> AlphaResult<Vec<Example<'a>>> {
    let mut samples = Vec::new();
    for t0 in origins {
        for (symbol, tables) in panel {
            let Some(features) = tables
                .iter()
                .map(|t| t.rows[t0].value)
                .collect::<Option<_>>()
            else {
                if t0 < p.warmup_bars {
                    continue;
                }
                return Err(format!("missing OOS factor for {symbol} at bar {t0}").into());
            };
            samples.push(Example {
                symbol,
                features,
                span: Span {
                    t0,
                    t1: t0 + p.horizon_bars,
                },
                direction: None,
            });
        }
    }
    Ok(samples)
}

fn model_kind(spec: &ModelSpec) -> &'static str {
    match spec {
        ModelSpec::Ridge { .. } => "ridge",
        ModelSpec::Lasso { .. } => "lasso",
        ModelSpec::Logistic { .. } => "logistic",
        ModelSpec::Gbdt(_) => "gbdt",
    }
}

/// Expanding primary fits. The first prediction block seeds the secondary
/// training set. Every subsequent block reuses only earlier OOF directions.
/// Once the reserved boundary is reached both fits stay frozen.
pub fn discover_and_backtest(req: &ResearchRequest, output: &Path) -> AlphaResult<Study> {
    let p = &req.fold_policy;
    let clock = req.market.clock()?;
    let n = clock.closes.len();
    let boundary = clock
        .closes
        .binary_search(&p.holdout_start_ts)
        .map_err(|_| "holdout must start at an official decision close")?;
    if req.signal_id.is_empty()
        || req.signal_id.trim() != req.signal_id
        || req.trial_count == 0
        || p.warmup_bars
            <= p.horizon_bars
                .saturating_add(p.embargo_bars)
                .saturating_add(1)
        || p.fold_bars == 0
        || p.horizon_bars == 0
        || p.warmup_bars >= boundary
        || boundary >= n.saturating_sub(p.horizon_bars)
        || req.model.is_classifier()
        || req.meta.as_ref().is_some_and(|s| !s.is_classifier())
        || req.bet_steps == Some(0)
        || (req.meta.is_none()
            && (req.bet_steps.is_some()
                || matches!(req.execution.allocation, Allocation::LongBets)))
    {
        return Err("invalid study identity, fold policy or primary/meta workflow".into());
    }
    req.execution.config(req.market.calendar)?;
    if output.join("signal_manifest.json").try_exists()? {
        return Err("alpha signal already sealed".into());
    }
    let dataset_sha256 = hash_json(&req.market)?;
    let vault = HoldoutVault::seal(
        &req.vault_dir,
        HoldoutSeal {
            dataset_sha256: dataset_sha256.clone(),
            holdout_start_ts: p.holdout_start_ts,
        },
    )?;
    let panel = load_panel(req, &clock)?;
    let factor_eval = evaluate_prefix(
        &panel,
        &req.market,
        &clock,
        p.warmup_bars - p.embargo_bars,
        p.horizon_bars,
    )?;
    let factor_hashes = panel
        .iter()
        .map(|(s, t)| {
            (
                s.clone(),
                t.iter().map(|f| f.manifest.content_hash.clone()).collect(),
            )
        })
        .collect();
    let mut samples = examples(&panel, 0..boundary, p)?;
    let mut rows = Vec::new();
    let mut fits = Vec::new();
    let mut receipt = None;
    let mut start = p.warmup_bars;
    while start < n - p.horizon_bars {
        let final_fold = start == boundary;
        let end = if final_fold {
            n - p.horizon_bars
        } else {
            start.saturating_add(p.fold_bars).min(boundary)
        };
        let train_end =
            samples.partition_point(|s| s.span.t1.saturating_add(p.embargo_bars) < start);
        let train = &samples[..train_end];
        let through = train.last().ok_or("empty purged training fold")?.span.t1;
        let x: Vec<_> = train.iter().map(|s| s.features.clone()).collect();
        let y: Vec<_> = train.iter().map(|s| s.outcome(&req.market)).collect();
        let spans: Vec<_> = train.iter().map(|s| s.span).collect();
        let weights = sample_uniqueness(&spans)?.average;
        let primary = Model::fit(&req.model, &x, &y, Some(&weights))?;
        let meta = if let Some(spec) = req.meta.as_ref().filter(|_| start > p.warmup_bars) {
            let history: Vec<_> = train
                .iter()
                .zip(&y)
                .filter_map(|(s, &realized_return)| {
                    let (side, trained_through) = s.direction?;
                    Some(MetaSample {
                        features: &s.features,
                        span: s.span,
                        trained_through,
                        side,
                        realized_return,
                    })
                })
                .collect();
            Some(fit_meta(spec, &history, start, p.embargo_bars)?)
        } else {
            None
        };
        let fold_id = u32::try_from(fits.len())?;
        fits.push(hash_json(&(start, end, through, &primary, &meta))?);
        if final_fold {
            let hash = hash_json(&(&req.model, &req.meta, req.bet_steps, p, &fits))?;
            receipt = Some(vault.open_once(hash, req.trial_count)?);
            samples.extend(examples(&panel, start..end, p)?);
        }
        let from = samples.partition_point(|s| s.span.t0 < start);
        let to = samples.partition_point(|s| s.span.t0 < end);
        for s in &mut samples[from..to] {
            let score = primary.predict(&s.features)?;
            let side = if score >= 0. { 1 } else { -1 };
            s.direction = Some((side, through));
            if req.meta.is_some() && meta.is_none() {
                continue;
            }
            let meta_prob = meta
                .as_ref()
                .map(|m| m.predict(&s.features, side, s.span.t0))
                .transpose()?;
            let bet_size = meta_prob
                .map(|prob| bet_size(side, prob, req.bet_steps))
                .transpose()?;
            let decision_ts = clock.closes[s.span.t0];
            rows.push(SignalRow {
                symbol: s.symbol.to_owned(),
                decision_ts,
                available_ts: decision_ts,
                horizon_end_ts: clock.closes[s.span.t1],
                score,
                meta_prob,
                bet_size,
                fold_id,
            });
        }
        start = end;
    }
    let receipt = receipt.ok_or("holdout was not scored")?;
    let mut kind = model_kind(&req.model).to_owned();
    if let Some(spec) = &req.meta {
        kind.push('+');
        kind.push_str(model_kind(spec));
    }
    let source = SignalSource {
        signal_id: req.signal_id.clone(),
        model_kind: kind,
        model_hash: receipt.model_hash.clone(),
        dataset_sha256,
        factor_hashes,
        fold_policy: p.clone(),
        trial_count: req.trial_count,
        holdout_sealed: true,
    };
    let sealed = seal_signal(output, source, &rows)?;
    let table = read_signal(output)?;
    if sealed.content_hash != table.manifest.content_hash {
        return Err("alpha changed between publication and execution".into());
    }
    let backtest = execute(&table, &req.market, &req.execution)?;
    Ok(Study {
        factor_eval,
        manifest: table.manifest,
        receipt,
        backtest,
    })
}

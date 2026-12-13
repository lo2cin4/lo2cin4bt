//! Long-only daily weight schedules. Index closes participate in the
//! decision clock only. Only the spot leg can enter the weight account.
use super::first_breakout::{evaluate, Observation};
use super::fixed_expiry::{Action, Phase, Rule, Scheduler, Signal, Tick};
use super::*;
use crate::timeline::TimelineActionInput;
use serde_json::json;

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
enum Allocation {
    FixedExpiryBreakout {
        version: u8,
        reference: String,
        asset: String,
        lookback_sessions: usize,
        research_delay_bars: usize,
        wait_bars: u64,
        hold_bars: u64,
    },
    PeriodicWeights {
        version: u8,
        period: String,
        weights: BTreeMap<String, f64>,
    },
}

fn policy(request: &EngineRequestV2) -> Result<Allocation, String> {
    let plan = &request.strategy.decision_plan;
    let data = &request.data_requirements;
    let fill = &request.simulation.fill_model;
    let raw = &data.provider_config["daily_inputs"];
    let series = &raw["series"];
    let symbols = &data.symbols;
    if request.simulation.account.balance_mode
        != crate::engine_request::BalanceMode::PortfolioWeightsV1
        || data.provider != "csv"
        || raw["version"] != 1
        || raw["availability"] != "research_assumption"
        || data
            .evaluation_policy
            .as_ref()
            .is_none_or(|p| p.start_mode != EvaluationStartModeV1::ColdStart)
        || plan.rebalance != json!({"trigger":{"op":"calendar.every_session"}})
        || plan.signals != json!({})
        || plan.selection != json!({})
        || !plan.computed_fields.is_empty()
        || !data.external_features.is_empty()
        || fill["timing"] != "timeline"
        || fill["actions"]
            != json!([{"action":"set_target_weights","signal":"rebalance","price":"open","offset_bars":1}])
    {
        return Err("Expected pinned research inputs, cold start, a daily decision and one next-open action".into());
    }
    let allocation: Allocation =
        serde_json::from_value(plan.allocation.clone()).map_err(|e| e.to_string())?;
    match &allocation {
        Allocation::FixedExpiryBreakout {
            version: 1,
            reference,
            asset,
            lookback_sessions,
            research_delay_bars,
            hold_bars,
            ..
        } if symbols.len() == 2
            && asset != reference
            && symbols.contains(reference)
            && symbols.contains(asset)
            && series[reference]["kind"] == "index_candles"
            && series[asset]["kind"] == "spot_klines"
            && (1..=65536).contains(lookback_sessions)
            && *research_delay_bars <= 65536
            && *hold_bars > 0 => {}
        Allocation::PeriodicWeights {
            version: 1,
            period,
            weights,
        } if matches!(period.as_str(), "year" | "month")
            && !symbols.is_empty()
            && weights.len() == symbols.len()
            && symbols.iter().all(|s| {
                matches!(
                    series[s]["kind"].as_str(),
                    Some("adjusted_stock" | "simple_yield")
                ) && weights.get(s).is_some_and(|w| w.is_finite() && *w > 0.)
            })
            && (weights.values().sum::<f64>() - 1.).abs() <= 1e-12 => {}
        _ => return Err("Unsupported schedule, raw signal binding or target vector".into()),
    }
    Ok(allocation)
}

pub(crate) fn validate(request: &EngineRequestV2) -> Result<(), String> {
    policy(request).map(|_| ())
}
pub(super) struct Schedule {
    pub assets: Vec<String>,
    pub anchor: String,
    pub audit: Vec<Value>,
    pub actions: Vec<[Vec<TimelineActionInput>; 2]>,
}
fn invalid(e: impl ToString) -> EngineRuntimeError {
    EngineRuntimeError::InvalidAllocation(e.to_string())
}
fn target(weights: BTreeMap<String, f64>, reason: &str) -> TimelineActionInput {
    TimelineActionInput {
        action: "set_target_weights".into(),
        target_weights: weights,
        reason: Some(reason.into()),
    }
}
pub(super) fn compile(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    labels: &[String],
    close: &BTreeMap<String, Vec<f64>>,
) -> Result<Schedule, EngineRuntimeError> {
    let policy = policy(request).map_err(invalid)?;
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
        .map_err(invalid)?;
    let calendar = calendars
        .first()
        .ok_or_else(|| invalid("missing schedule calendar"))?;
    if calendars.iter().any(|c| c != calendar) {
        return Err(invalid("expected common schedule calendar"));
    }
    super::cash_runtime_v230::portfolio::cash_sources::event_window::check_session_sequence(
        labels, calendar,
    )?;
    let first = labels.first().ok_or_else(|| invalid("empty schedule"))?;
    let mut prior = crate::exchange_calendar::parse_strict_iso_date(first).map_err(invalid)?;
    loop {
        prior = prior
            .pred_opt()
            .ok_or_else(|| invalid("invalid prior day"))?;
        if calendar.is_trading_day(prior) {
            break;
        }
    }
    let mut plan = Schedule {
        anchor: prior.to_string(),
        assets: bundle.symbols.clone(),
        audit: Vec::new(),
        actions: (0..labels.len()).map(|_| [vec![], vec![]]).collect(),
    };
    match policy {
        Allocation::PeriodicWeights {
            period, weights, ..
        } => {
            let prefix = if period == "year" { 4 } else { 7 };
            for (i, date) in labels.iter().enumerate() {
                if i == 0 || labels[i - 1][..prefix] != date[..prefix] {
                    plan.actions[i][0].push(target(weights.clone(), "periodic_allocation"));
                    plan.audit.push(json!({"execution":date,"phase":"open","reason":if i==0{"initial"}else{"period_start"},"weights":weights}));
                }
            }
        }
        Allocation::FixedExpiryBreakout {
            reference,
            asset,
            lookback_sessions,
            research_delay_bars: delay,
            wait_bars,
            hold_bars,
            ..
        } => {
            plan.assets = vec![asset.clone()];
            let windows: BTreeMap<_, _> = bundle
                .session_windows
                .iter()
                .map(|s| (s.session_label.as_str(), s))
                .collect();
            let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
            let times = timeline
                .column(&format!("available_ns:{reference}"))
                .map_err(invalid)?
                .i64()
                .map_err(invalid)?;
            let sessions = timeline
                .column("session_label")
                .map_err(invalid)?
                .str()
                .map_err(invalid)?;
            let mut clock = Scheduler::new(Rule {
                research_delay_bars: delay as u64,
                wait_bars,
                hold_bars,
                exit_phase: Phase::Open,
            })
            .map_err(invalid)?;
            let mut history = vec![];
            for (i, date) in labels.iter().enumerate() {
                let session = windows
                    .get(date.as_str())
                    .ok_or_else(|| invalid("missing UTC candle session"))?;
                let open = parse_utc_nanos(&session.open_timestamp).map_err(invalid)?;
                let cutoff = parse_utc_nanos(&session.close_timestamp).map_err(invalid)?;
                let bar = i as u64;
                let entry = clock
                    .step(Tick {
                        bar,
                        phase: Phase::Open,
                        at_ns: open,
                        signal: None,
                    })
                    .map_err(invalid)?;
                if let Some(action) = entry.action {
                    let (weight, reason) = match action {
                        Action::Enter(_) => (1., "entry"),
                        Action::Exit(_) => (0., "expiry"),
                    };
                    plan.actions[i][0]
                        .push(target(BTreeMap::from([(asset.clone(), weight)]), reason));
                    // Zero is an instruction to flatten. The position snapshot
                    // has the same sparse semantics as the daily ledger.
                    let weights = if weight == 0.0 { json!({}) } else { json!({(asset.clone()):weight}) };
                    plan.audit.push(json!({"execution":date,"phase":"open","action":reason,"time_ns":open,
                        "asset":asset,"weight":weight,"weights":weights}));
                }
                if let Some(j) = i.checked_sub(delay) {
                    let observed = windows
                        .get(labels[j].as_str())
                        .ok_or_else(|| invalid("missing observation clock"))?;
                    let observed_ns =
                        parse_utc_nanos(&observed.close_timestamp).map_err(invalid)?;
                    let available_ns = times
                        .get(j)
                        .ok_or_else(|| invalid("missing signal availability"))?;
                    if sessions.get(j) != Some(labels[j].as_str())
                        || available_ns > cutoff
                        || available_ns < observed_ns
                    {
                        return Err(invalid("misaligned or unpublished signal candle"));
                    }
                    let value = close.get(&reference).and_then(|c| c.get(j)).copied();
                    history.push(Observation {
                        bar: j as u64,
                        observed_ns,
                        available_ns,
                        value,
                    });
                }
                let hit = evaluate(&history, lookback_sessions, cutoff)
                    .map_err(invalid)?
                    .filter(|h| h.first);
                let signal = hit.map(|_| {
                    let obs = history.last().unwrap();
                    Signal {
                        id: obs.bar,
                        observed_bar: obs.bar,
                        observed_ns: obs.observed_ns,
                        available_ns: obs.available_ns,
                    }
                });
                let decision = clock
                    .step(Tick {
                        bar,
                        phase: Phase::Close,
                        at_ns: cutoff,
                        signal,
                    })
                    .map_err(invalid)?;
                if let Some(hit) = hit {
                    let obs = history.last().unwrap();
                    plan.audit.push(json!({"observed":labels[obs.bar as usize],"observation_ns":obs.observed_ns,
                        "source_assumed_available_ns":obs.available_ns,"decision_ns":cutoff,"research_delay_bars":delay,
                        "decision_session":date,"value":obs.value,"previous_high":hit.previous_high,"status":format!("{:?}",decision.signal)}));
                }
                if labels.get(i + 1).is_none_or(|next| next[..4] != date[..4]) {
                    let bytes = clock.checkpoint().map_err(invalid)?;
                    let state: Value = serde_json::from_slice(&bytes).map_err(invalid)?;
                    plan.audit.push(json!({"checkpoint":date,"state":state}));
                    clock = Scheduler::restore(&bytes).map_err(invalid)?;
                }
            }
        }
    }
    Ok(plan)
}

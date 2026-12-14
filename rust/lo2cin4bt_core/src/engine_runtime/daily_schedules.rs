//! Lower the daily JSON shorthands. Signal observations, expiry times and
//! target exposure stay separate until they meet on the sealed session grid.
use super::first_breakout::{FirstBreakout, Observation};
use super::fixed_expiry::{Action, FixedExpiry, Phase, Scheduler, Signal, Tick};
use super::weight_schedule::{next_open, session_error, target, AllocationSchedule, Period};
use super::*;
use crate::signal_timeline::ScheduledCandidate;
use serde_json::json;

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
enum Allocation {
    FixedExpiryBreakout {
        version: u8,
        reference: String,
        #[serde(default = "default_signal")]
        signal_field: String,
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

struct SignalFormula {
    spec: DailyRankFeatureSpec,
    inputs: BTreeSet<&'static str>,
}

impl SignalFormula {
    fn evaluate(
        &self,
        bundle: &RuntimeMarketDataBundle,
        reference: &str,
        labels: &[String],
    ) -> Result<(usize, crate::computed_fields::NumericHistory), EngineRuntimeError> {
        use crate::computed_fields::{NumericHistory, StoredField};
        let expression = self
            .spec
            .expression
            .as_deref()
            .ok_or_else(|| invalid("missing signal formula"))?;
        let params = &self.spec.formula_parameters;
        let warmup = crate::formula_indicator::lookback(expression, |key| params.get(key).copied())
            .ok_or_else(|| invalid("invalid formula warmup"))?;
        let mut fields = BTreeMap::new();
        for &input in &self.inputs {
            let frame = read_bundle_table(bundle, input)?;
            let dates =
                official_session_labels(bundle, &frame, &bundle_time_strings(bundle, &frame)?)?;
            if dates != labels {
                return Err(invalid("misaligned formula input"));
            }
            let values = table_numeric_column(&frame, reference)?;
            if values.len() != labels.len() || values.iter().any(|v| !v.is_finite()) {
                return Err(invalid("missing or nonfinite formula observation"));
            }
            fields.insert(
                input.to_owned(),
                StoredField::new(NumericHistory::from_slice(&values).map_err(invalid)?),
            );
        }
        let values =
            crate::formula_indicator::evaluate(expression, params, &fields, labels.len(), 1)
                .map_err(invalid)?;
        Ok((warmup, values))
    }
}

fn default_signal() -> String {
    "close".into()
}

pub(crate) struct Triggered {
    pub(super) raw_prices: bool,
    formula: Option<SignalFormula>,
    reference: String,
    trigger: FirstBreakout,
    expiry: FixedExpiry,
    allocation: SingleAssetTarget,
}

struct SingleAssetTarget {
    asset: String,
    entry_weight: f64,
}

impl SingleAssetTarget {
    fn apply(&self, action: Action, tick: Tick, date: &str, plan: &mut ScheduledCandidate) {
        let (weight, reason) = match action {
            Action::Enter(_) => (self.entry_weight, "entry"),
            Action::Exit(_) => (0., "expiry"),
        };
        let asset = &self.asset;
        let phase = usize::from(tick.phase == Phase::Close);
        plan.actions[tick.bar as usize][phase]
            .push(target(BTreeMap::from([(asset.clone(), weight)]), reason));
        // Zero is an explicit flatten instruction. Audit snapshots remain sparse.
        let weights = if weight == 0.0 {
            json!({})
        } else {
            json!({(asset.clone()):weight})
        };
        plan.audit.push(
            json!({"execution":date,"phase":tick.phase,"action":reason,"time_ns":tick.at_ns,
            "asset":asset,"weight":weight,"weights":weights}),
        );
    }
}

pub(super) fn lower(request: &EngineRequestV2) -> Result<AllocationSchedule, String> {
    let plan = &request.strategy.decision_plan;
    let data = &request.data_requirements;
    let raw = &data.provider_config["daily_inputs"];
    let series = &raw["series"];
    let symbols = &data.symbols;
    if !next_open(request)
        || data.provider != "csv"
        || raw["version"] != 1
        || raw["availability"] != "research_assumption"
        || data
            .evaluation_policy
            .as_ref()
            .is_none_or(|p| p.start_mode != EvaluationStartModeV1::ColdStart)
        || plan.rebalance != json!({"trigger":{"op":"calendar.every_session"}})
    {
        return Err("Expected pinned research inputs, cold start, a daily decision and one next-open action".into());
    }
    let allocation: Allocation =
        serde_json::from_value(plan.allocation.clone()).map_err(|e| e.to_string())?;
    match allocation {
        Allocation::FixedExpiryBreakout {
            version: 1,
            reference,
            signal_field,
            asset,
            lookback_sessions,
            research_delay_bars,
            hold_bars,
            wait_bars,
        } if symbols.len() == 1 + usize::from(asset != reference)
            && symbols.contains(&reference)
            && symbols.contains(&asset)
            && (1..=65536).contains(&lookback_sessions)
            && research_delay_bars <= 65536 =>
        {
            let raw_prices = match (
                series[&reference]["kind"].as_str(),
                series[&asset]["kind"].as_str(),
            ) {
                (Some("spot_klines" | "index_candles"), Some("spot_klines"))
                    if data.bar_time.session_model.calendar_id == "CRYPTO_24_7" =>
                {
                    true
                }
                (
                    Some("adjusted_stock" | "simple_yield"),
                    Some("adjusted_stock" | "simple_yield"),
                ) => false,
                _ => {
                    return Err(
                        "Breakout requires compatible daily inputs and a tradable target".into(),
                    )
                }
            };
            let mut fields = feature_specs(request).map_err(|e| e.to_string())?;
            let formula =
                match (plan.computed_fields.len(), fields.pop()) {
                    (0, None) if signal_field == "close" => None,
                    (1, Some(spec))
                        if spec.op == "indicator.formula"
                            && spec.name == signal_field
                            && !signal_field.trim().is_empty()
                            && !matches!(
                                signal_field.to_ascii_lowercase().as_str(),
                                "open" | "high" | "low" | "close" | "volume"
                            ) =>
                    {
                        let inputs = crate::formula_indicator::validate(
                            spec.expression.as_deref().ok_or("Missing signal formula")?,
                            |key| {
                                spec.formula_parameters
                                    .get(key)
                                    .map(|v| vec![*v])
                                    .ok_or_else(|| format!("Missing formula parameter {key}"))
                            },
                        )?;
                        if inputs.is_empty()
                            || (inputs.contains("volume")
                                && matches!(
                                    series[&reference]["kind"].as_str(),
                                    Some("index_candles" | "simple_yield")
                                ))
                        {
                            return Err(
                                "Breakout formula requires observed inputs on the reference series"
                                    .into(),
                            );
                        }
                        Some(SignalFormula { spec, inputs })
                    }
                    _ => return Err(
                        "allocation.signal_field must bind close or one named indicator.formula"
                            .into(),
                    ),
                };
            let expiry = FixedExpiry {
                research_delay_bars: research_delay_bars as u64,
                wait_bars,
                hold_bars,
                exit_phase: Phase::Open,
            };
            expiry.validate()?;
            Ok(AllocationSchedule::Triggered(Box::new(Triggered {
                raw_prices,
                formula,
                reference,
                trigger: FirstBreakout::new(lookback_sessions)?,
                expiry,
                allocation: SingleAssetTarget {
                    asset,
                    entry_weight: 1.,
                },
            })))
        }
        Allocation::PeriodicWeights {
            version: 1,
            period,
            weights,
        } if !symbols.is_empty()
            && weights.len() == symbols.len()
            && symbols.iter().all(|s| {
                matches!(
                    series[s]["kind"].as_str(),
                    Some("adjusted_stock" | "simple_yield")
                ) && weights.get(s).is_some_and(|w| w.is_finite() && *w > 0.)
            })
            && (weights.values().sum::<f64>() - 1.).abs() <= 1e-12 =>
        {
            Ok(AllocationSchedule::Periodic {
                period: Period::try_from(period.as_str())?,
                weights,
            })
        }
        _ => Err("Unsupported schedule, raw signal binding or target vector".into()),
    }
}

fn invalid(e: impl ToString) -> EngineRuntimeError {
    EngineRuntimeError::InvalidAllocation(e.to_string())
}

pub(super) fn anchor(
    request: &EngineRequestV2,
    labels: &[String],
) -> Result<String, EngineRuntimeError> {
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
        .map_err(invalid)?;
    let calendar = calendars
        .first()
        .ok_or_else(|| invalid("missing schedule calendar"))?;
    if calendars.iter().any(|c| c != calendar) {
        return Err(invalid("expected common schedule calendar"));
    }
    calendar
        .check_session_sequence(labels)
        .map_err(session_error)?;
    let first = labels.first().ok_or_else(|| invalid("empty schedule"))?;
    let date = crate::exchange_calendar::parse_strict_iso_date(first).map_err(invalid)?;
    let prior = calendar
        .previous_session(date)
        .ok_or_else(|| invalid("invalid prior day"))?;
    Ok(prior.to_string())
}

impl Triggered {
    pub(super) fn compile(
        self,
        bundle: &RuntimeMarketDataBundle,
        labels: &[String],
        close: &BTreeMap<String, Vec<f64>>,
        plan: &mut ScheduledCandidate,
    ) -> Result<(), EngineRuntimeError> {
        let Self {
            reference,
            raw_prices: _,
            formula,
            trigger,
            expiry,
            allocation,
        } = self;
        plan.assets = vec![allocation.asset.clone()];
        let windows: BTreeMap<_, _> = bundle
            .session_windows
            .iter()
            .map(|s| (s.session_label.as_str(), s))
            .collect();
        let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
        let source = close
            .get(&reference)
            .ok_or_else(|| invalid("missing breakout reference"))?;
        let derived = formula
            .as_ref()
            .map(|spec| spec.evaluate(bundle, &reference, labels))
            .transpose()?;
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
        let mut history = Vec::new();
        let mut latest_available = i64::MIN;
        let delay = expiry.research_delay_bars as usize;
        schedule_events(
            labels,
            expiry,
            &allocation,
            plan,
            |i| {
                let session = windows
                    .get(labels[i].as_str())
                    .ok_or_else(|| invalid("missing daily session"))?;
                let open = parse_utc_nanos(&session.open_timestamp).map_err(invalid)?;
                let cutoff = parse_utc_nanos(&session.close_timestamp).map_err(invalid)?;
                Ok((open, cutoff))
            },
            |i, cutoff| {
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
                    latest_available = latest_available.max(available_ns);
                    // Check every source clock, including the formula seed. A later
                    // decision must never make an earlier unavailable bar admissible.
                    let value = if let Some((warmup, values)) = &derived {
                        if j + 1 < *warmup {
                            return Ok(None);
                        }
                        values.as_slice().get(j).copied()
                    } else {
                        source.get(j).copied()
                    };
                    history.push(Observation {
                        bar: j as u64,
                        observed_ns,
                        available_ns: if derived.is_some() {
                            latest_available
                        } else {
                            available_ns
                        },
                        value,
                    });
                }
                let event = trigger.event(&history, cutoff).map_err(invalid)?;
                Ok(event.map(|hit| {
                    let obs = hit.source;
                    let signal = Signal {
                        id: obs.bar,
                        observed_bar: obs.bar,
                        observed_ns: obs.observed_ns,
                        available_ns: obs.available_ns,
                    };
                    let mut evidence = json!({"observed":labels[obs.bar as usize],"observation_ns":obs.observed_ns,
                        "source_assumed_available_ns":obs.available_ns,"decision_ns":cutoff,"research_delay_bars":delay,
                        "decision_session":labels[i],"value":obs.value,"previous_high":hit.previous_high});
                    if let Some(formula) = &formula {
                        evidence["signal_field"] = json!(formula.spec.name);
                    }
                    (signal, evidence)
                }))
            },
        )
    }
}

/// A trigger supplies an availability-qualified event and its evidence.
/// Position timing consumes only the event. No source or price logic lives here.
fn schedule_events(
    labels: &[String],
    expiry: FixedExpiry,
    allocation: &SingleAssetTarget,
    plan: &mut ScheduledCandidate,
    session: impl Fn(usize) -> Result<(i64, i64), EngineRuntimeError>,
    mut event: impl FnMut(usize, i64) -> Result<Option<(Signal, Value)>, EngineRuntimeError>,
) -> Result<(), EngineRuntimeError> {
    let mut clock = Scheduler::new(expiry).map_err(invalid)?;
    for (i, date) in labels.iter().enumerate() {
        let (open, cutoff) = session(i)?;
        let bar = i as u64;
        let opening = Tick {
            bar,
            phase: Phase::Open,
            at_ns: open,
            signal: None,
        };
        if let Some(action) = clock.step(opening).map_err(invalid)?.action {
            allocation.apply(action, opening, date, plan);
        }
        let hit = event(i, cutoff)?;
        let closing = Tick {
            bar,
            phase: Phase::Close,
            at_ns: cutoff,
            signal: hit.as_ref().map(|(signal, _)| *signal),
        };
        let decision = clock.step(closing).map_err(invalid)?;
        if let Some(action) = decision.action {
            allocation.apply(action, closing, date, plan);
        }
        if let Some((_, mut evidence)) = hit {
            evidence["status"] = json!(format!("{:?}", decision.signal));
            plan.audit.push(evidence);
        }
        if labels
            .get(i + 1)
            .is_none_or(|next| Period::Year.starts_at(date, next))
        {
            let bytes = clock.checkpoint().map_err(invalid)?;
            let state: Value = serde_json::from_slice(&bytes).map_err(invalid)?;
            plan.audit.push(json!({"checkpoint":date,"state":state}));
            clock = Scheduler::restore(&bytes).map_err(invalid)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timing_and_sizing_can_consume_an_independent_event_across_restart() {
        let labels = ["2023-12-29", "2024-01-02", "2024-01-03"].map(String::from);
        let expiry = FixedExpiry {
            research_delay_bars: 0,
            wait_bars: 0,
            hold_bars: 2,
            exit_phase: Phase::Close,
        };
        let allocation = SingleAssetTarget {
            asset: "AAA".into(),
            entry_weight: 0.4,
        };
        let mut plan = ScheduledCandidate {
            id: "test".into(),
            parameters: BTreeMap::new(),
            assets: vec![allocation.asset.clone()],
            actions: labels.iter().map(|_| [vec![], vec![]]).collect(),
            anchor: None,
            audit: vec![],
        };
        schedule_events(
            &labels,
            expiry,
            &allocation,
            &mut plan,
            |i| Ok((2 * i as i64, 2 * i as i64 + 1)),
            |i, at| {
                Ok((i == 0).then(|| {
                    (
                        Signal {
                            id: 1,
                            observed_bar: 0,
                            observed_ns: at,
                            available_ns: at,
                        },
                        json!({"source":"test"}),
                    )
                }))
            },
        )
        .unwrap();
        assert_eq!(plan.audit[0]["status"], "Scheduled");
        assert_eq!(plan.audit[1]["checkpoint"], labels[0]);
        assert!(plan.actions[0].iter().all(Vec::is_empty));
        assert_eq!(plan.actions[1][0][0].target_weights["AAA"], 0.4);
        assert!(plan.actions[2][0].is_empty());
        assert_eq!(plan.actions[2][1][0].target_weights["AAA"], 0.);
        let exit = plan
            .audit
            .iter()
            .find(|row| row["action"] == "expiry")
            .unwrap();
        assert_eq!(exit["weights"], json!({}));
        assert_eq!(plan.audit.last().unwrap()["checkpoint"], labels[2]);
    }
}

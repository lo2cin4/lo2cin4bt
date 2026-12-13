//! Materialize all allocation schedules into the same ordered phase actions.
//! The accounting adapter accepts one candidate type regardless of trigger.
use super::*;
use crate::engine_runtime::{resolved_params, RuntimeMarketDataBundle};
use crate::signal_timeline::ScheduledCandidate;
use crate::unified_target_intent::ExecutionPhase;

pub(in crate::engine_runtime) fn compile(
    request: &EngineRequestV2,
    history: &RuntimeMarketDataBundle,
    bundle: &RuntimeMarketDataBundle,
    labels: &[String],
    close: &BTreeMap<String, Vec<f64>>,
) -> Result<ScheduledCandidate, EngineRuntimeError> {
    let bound = bind(request, false).map_err(EngineRuntimeError::InvalidRequest)?;
    let request = bound.as_ref();
    let schedule = lower(request).map_err(|error| match error {
        ScheduleError::EventWindow(error) => error,
        other => EngineRuntimeError::InvalidAllocation(other.to_string()),
    })?;
    let mut plan = ScheduledCandidate {
        assets: bundle.symbols.clone(),
        actions: (0..labels.len()).map(|_| [vec![], vec![]]).collect(),
        anchor: None,
        audit: Vec::new(),
        id: request.strategy.strategy_id.clone(),
        parameters: resolved_params(request),
    };
    match schedule {
        AllocationSchedule::Triggered(rule) => {
            plan.anchor = Some(daily_schedules::anchor(request, labels)?);
            rule.compile(bundle, labels, close, &mut plan)?;
        }
        AllocationSchedule::Periodic { period, weights } => {
            plan.anchor = Some(daily_schedules::anchor(request, labels)?);
            for (i, date) in labels.iter().enumerate() {
                if i == 0 || period.starts_at(&labels[i - 1], date) {
                    plan.actions[i][0].push(target(weights.clone(), "periodic_allocation"));
                    plan.audit.push(json!({"execution":date,"phase":"open","reason":if i==0{"initial"}else{"period_start"},"weights":weights}));
                }
            }
        }
        AllocationSchedule::MonthlyInverseVolatility { lookback_sessions } => {
            monthly_allocation::compile(request, history, labels, lookback_sessions, &mut plan)?;
        }
        AllocationSchedule::CalendarEventOverlay(contract) => {
            overlay(*contract, request, history, labels, &mut plan)?;
        }
    }
    Ok(plan)
}

fn overlay(
    contract: event_window::WindowContract,
    request: &EngineRequestV2,
    history: &RuntimeMarketDataBundle,
    labels: &[String],
    plan: &mut ScheduledCandidate,
) -> Result<(), EngineRuntimeError> {
    let targets =
        event_window::compile_window(contract, request, history, labels, &mut plan.audit)?;
    if request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1 {
        for decision in &mut plan.audit {
            for key in ["target_weights", "exit_target_weights"] {
                if let Some(weights) = decision.get_mut(key).and_then(Value::as_object_mut) {
                    weights.retain(|_, v| v.as_f64().is_none_or(|w| w.abs() > 1e-12));
                }
            }
        }
    }
    if targets.len() != plan.actions.len() {
        return Err(EngineRuntimeError::InvalidAllocation(
            "misaligned event schedule".into(),
        ));
    }
    for (row, intents) in plan.actions.iter_mut().zip(targets) {
        for intent in intents {
            let weights = intent
                .weights
                .into_iter()
                .map(|(symbol, value)| {
                    value
                        .as_f64()
                        .map(|number| (symbol, number))
                        .ok_or_else(|| {
                            EngineRuntimeError::InvalidAllocation("invalid scheduled weight".into())
                        })
                })
                .collect::<Result<_, _>>()?;
            let phase = usize::from(intent.phase == ExecutionPhase::Close);
            row[phase].push(target(weights, intent.schedule.selection.to_string()));
        }
    }
    plan.anchor = event_window::opening_anchor(request, labels)?;
    Ok(())
}

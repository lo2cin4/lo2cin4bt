//! Bind only schedule inputs. The hashed request retains its original template,
//! resolved parameters and hash. Data pins, account terms and costs cannot vary.
use super::cash_spot_runtime::portfolio::cash_sources::event_window;
use super::{daily_schedules, monthly_allocation, EngineRuntimeError};
use crate::config::WorkflowId;
use crate::engine_request::{
    BalanceMode, BarPriceBasisV1, CorporateActionPolicyV1, EngineRequestV2,
};
use crate::timeline::TimelineActionInput;
use serde::Deserialize;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

mod execution;
pub(super) use execution::compile;

/// JSON shorthands. Matrix binding and lowering admit exactly the same methods.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Method {
    FixedExpiryBreakout,
    PeriodicWeights,
    InverseVolatility,
    CalendarEventOverlay,
}

fn method(request: &EngineRequestV2) -> Result<Method, String> {
    let raw = &request.strategy.decision_plan.allocation["method"];
    if !raw.is_string() {
        return Err("Unsupported weight schedule".into());
    }
    Method::deserialize(raw).map_err(|_| "Unsupported weight schedule".into())
}

#[derive(Clone, Copy)]
pub(crate) enum Period {
    Month,
    Year,
}

impl TryFrom<&str> for Period {
    type Error = &'static str;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "month" => Ok(Self::Month),
            "year" => Ok(Self::Year),
            _ => Err("Expected month or year"),
        }
    }
}

impl Period {
    pub(super) fn starts_at(self, prior: &str, current: &str) -> bool {
        let length = match self {
            Self::Month => 7,
            Self::Year => 4,
        };
        prior.get(..length) != current.get(..length)
    }
}

/// A bound schedule contains no unresolved parameters. Preflight and the
/// accounting adapter both use this lowering, including the event-window rule.
pub(crate) enum AllocationSchedule {
    Triggered(Box<daily_schedules::Triggered>),
    Periodic {
        period: Period,
        weights: BTreeMap<String, f64>,
    },
    MonthlyInverseVolatility {
        lookback_sessions: usize,
    },
    CalendarEventOverlay(Box<event_window::WindowContract>),
}

impl AllocationSchedule {
    pub(crate) fn price_model(&self) -> (BarPriceBasisV1, CorporateActionPolicyV1) {
        match self {
            Self::Triggered(rule) if rule.raw_prices => {
                (BarPriceBasisV1::Raw, CorporateActionPolicyV1::NotAvailable)
            }
            Self::Triggered(_)
            | Self::Periodic { .. }
            | Self::MonthlyInverseVolatility { .. }
            | Self::CalendarEventOverlay(_) => (
                BarPriceBasisV1::SplitDividendAdjusted,
                CorporateActionPolicyV1::ProviderApplied,
            ),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ScheduleError {
    #[error("{0}")]
    Unsupported(String),
    #[error("{0}")]
    Daily(String),
    #[error("Daily signal and synthetic inputs require a declared schedule")]
    InputBinding,
    #[error("{0}")]
    InverseVolatility(String),
    #[error("A versioned opening allocation is required")]
    OpeningAllocation,
    #[error("{0}")]
    EventWindow(EngineRuntimeError),
}

pub(crate) fn lower(request: &EngineRequestV2) -> Result<AllocationSchedule, ScheduleError> {
    let plan = &request.strategy.decision_plan;
    let weights = request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1;
    match method(request).map_err(ScheduleError::Unsupported)? {
        Method::FixedExpiryBreakout | Method::PeriodicWeights => {
            daily_schedules::lower(request).map_err(ScheduleError::Daily)
        }
        _ if weights
            && request
                .data_requirements
                .provider_config
                .get("daily_inputs")
                .is_some() =>
        {
            Err(ScheduleError::InputBinding)
        }
        Method::InverseVolatility => {
            let lookback_sessions =
                monthly_allocation::contract(request).map_err(ScheduleError::InverseVolatility)?;
            Ok(AllocationSchedule::MonthlyInverseVolatility { lookback_sessions })
        }
        Method::CalendarEventOverlay => {
            if weights && plan.rebalance["event_window"]["restore"]["version"] != 1 {
                return Err(ScheduleError::OpeningAllocation);
            }
            let contract =
                event_window::window_contract(request).map_err(ScheduleError::EventWindow)?;
            Ok(AllocationSchedule::CalendarEventOverlay(Box::new(contract)))
        }
    }
}

pub(super) fn next_open(request: &EngineRequestV2) -> bool {
    let plan = &request.strategy.decision_plan;
    let fill = &request.simulation.fill_model;
    request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1
        && plan.signals == json!({})
        && plan.selection == json!({})
        && (plan.computed_fields.is_empty() || plan.allocation["method"] == "fixed_expiry_breakout")
        && request.data_requirements.external_features.is_empty()
        && fill["timing"] == "timeline"
        && fill["actions"]
            == json!([{"action":"set_target_weights","signal":"rebalance","price":"open","offset_bars":1}])
}

pub(super) fn target(
    weights: BTreeMap<String, f64>,
    reason: impl Into<String>,
) -> TimelineActionInput {
    TimelineActionInput {
        action: "set_target_weights".into(),
        target_weights: weights,
        reason: Some(reason.into()),
    }
}

// Preserve the published runtime diagnostic for gaps in official sessions.
pub(super) fn session_error(message: String) -> EngineRuntimeError {
    EngineRuntimeError::Accounting(format!("{message:?}"))
}

pub(crate) fn bind(
    request: &EngineRequestV2,
    allow_template: bool,
) -> Result<Cow<'_, EngineRequestV2>, String> {
    if request.workflow.workflow_id != WorkflowId::ParameterMatrix {
        return Ok(Cow::Borrowed(request));
    }
    let workflow = &request.workflow;
    let template = allow_template && workflow.resolved_parameters.is_empty();
    let mut bound = request.clone();
    let plan = &mut bound.strategy.decision_plan;
    let mut used = BTreeSet::new();
    let mut resolve = |field: &mut Value, kind: &str| -> Result<(), String> {
        let Some(reference) = field.get("param_ref") else {
            return Ok(());
        };
        let name = reference
            .as_str()
            .filter(|name| !name.is_empty())
            .ok_or("Invalid schedule parameter reference")?;
        if field.as_object().is_none_or(|fields| fields.len() != 1) {
            return Err(format!("Invalid parameter reference for {kind}"));
        }
        let spec = workflow
            .parameter_domains
            .get(name)
            .ok_or_else(|| format!("Undeclared weight schedule parameter {name}"))?;
        let (_, values) = crate::strategy_compiler::axis(spec).map_err(|e| e.to_string())?;
        let valid = |v: &Value| match kind {
            "period" => v.as_str().is_some_and(|s| Period::try_from(s).is_ok()),
            "ordinal" => v
                .as_u64()
                .is_some_and(|n| (1..=u32::MAX as u64).contains(&n)),
            "lookback_sessions" => v.as_u64().is_some_and(|n| (1..=65536).contains(&n)),
            "inverse_lookback" => v.as_u64().is_some_and(|n| n >= 2),
            "research_delay_bars" => v.as_u64().is_some_and(|n| n <= 65536),
            "hold_bars" => v.as_u64().is_some_and(|n| n > 0),
            "wait_bars" => v.is_u64(),
            _ => false,
        };
        let value = if template {
            if !values.iter().all(valid) {
                return Err(format!("Invalid domain for {kind}"));
            }
            values.first()
        } else {
            workflow
                .resolved_parameters
                .get(name)
                .filter(|v| valid(v) && values.contains(v))
        }
        .ok_or_else(|| format!("Missing or invalid weight schedule parameter {name}"))?;
        used.insert(name.to_owned());
        *field = value.clone();
        Ok(())
    };
    match method(request)? {
        Method::FixedExpiryBreakout => {
            for key in [
                "lookback_sessions",
                "research_delay_bars",
                "wait_bars",
                "hold_bars",
            ] {
                resolve(&mut plan.allocation[key], key)?;
            }
        }
        Method::PeriodicWeights => resolve(&mut plan.allocation["period"], "period")?,
        Method::InverseVolatility => resolve(
            &mut plan.allocation["lookback_sessions"],
            "inverse_lookback",
        )?,
        Method::CalendarEventOverlay
            if plan.rebalance["trigger"]["op"] == "calendar.month_nth_trading_day" =>
        {
            resolve(&mut plan.rebalance["trigger"]["ordinal"], "ordinal")?;
        }
        _ => return Err("Unsupported weight schedule".into()),
    }
    if let [field] = plan.computed_fields.as_slice() {
        if field["op"] == "indicator.formula"
            && plan.allocation["method"] == "fixed_expiry_breakout"
        {
            // Bind only identifiers actually consumed by the expression.
            let axes = std::cell::RefCell::new(BTreeMap::new());
            crate::formula_indicator::validate(
                field["expression"]
                    .as_str()
                    .ok_or("Missing signal formula")?,
                |name| {
                    if let Some(domain) = workflow.parameter_domains.get(name) {
                        let (_, values) =
                            crate::strategy_compiler::axis(domain).map_err(|e| e.to_string())?;
                        let value = if template {
                            values.first()
                        } else {
                            workflow
                                .resolved_parameters
                                .get(name)
                                .filter(|v| values.contains(v))
                        }
                        .ok_or_else(|| format!("Missing or invalid formula parameter {name}"))?;
                        axes.borrow_mut().insert(name.to_owned(), value.clone());
                        values
                            .iter()
                            .map(|v| crate::formula_indicator::parameter(v, name))
                            .collect()
                    } else {
                        crate::formula_indicator::parameter(&field["params"][name], name)
                            .map(|v| vec![v])
                    }
                },
            )?;
            for (name, value) in axes.into_inner() {
                bound
                    .workflow
                    .resolved_parameters
                    .insert(name.clone(), value);
                used.insert(name);
            }
        }
    }
    if used.len() != workflow.parameter_domains.len() {
        return Err("Weight matrix domains must bind executable schedule parameters".into());
    }
    Ok(Cow::Owned(bound))
}

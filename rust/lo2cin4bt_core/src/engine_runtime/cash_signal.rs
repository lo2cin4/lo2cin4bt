//! Closed-bar decisions for the single-instrument next-open cash matcher.
//! Time advances in execution sessions, even with sparse weekly observations.
use super::*;
use crate::cash_execution_matcher::ExactWeight;
use crate::computed_fields::StoredField;
use crate::daily_rank::{evaluate_condition_at, ConditionTruth};
use crate::engine_request::{
    AccountType, BalanceMode, BarAvailabilityPolicyV1, BarPriceTypeV1, OperationId,
};
use serde_json::json;
use std::num::NonZeroU32;

#[derive(Default)]
pub(crate) struct Policy {
    pub(super) stateful: bool,
    pub(super) exposure: Option<ExactWeight>,
    min_hold: Option<NonZeroU32>,
    pub(crate) hold_sessions: Option<NonZeroU32>,
    extend: bool,
}

// Check both roots even if a position never opens. No observations are
// evaluated during admission and each child uses the shared condition parser.
fn validate_predicate(rule: &DailyRankConditionInput, plan: &DecisionPlanV1) -> Result<(), String> {
    let known = |name: &str| {
        let name = name.trim().to_lowercase();
        matches!(name.as_str(), "open" | "high" | "low" | "close" | "volume")
            || plan.computed_fields.iter().any(|field| {
                field["name"]
                    .as_str()
                    .is_some_and(|s| s.trim().to_lowercase() == name)
            })
    };
    let branches = usize::from(!rule.all.is_empty())
        + usize::from(!rule.any.is_empty())
        + usize::from(rule.not.is_some());
    if branches == 1 && rule.field.is_none() && rule.left.is_none() {
        for child in rule.all.iter().chain(&rule.any).chain(rule.not.as_deref()) {
            validate_predicate(child, plan)?;
        }
        return Ok(());
    }
    if branches != 0
        || !rule
            .field
            .as_deref()
            .xor(rule.left.as_deref())
            .is_some_and(known)
        || !(rule.right_field.as_deref().is_some_and(known)
            && rule.right.is_none()
            && rule.value.is_none()
            || rule.right_field.is_none() && rule.right.xor(rule.value).is_some())
        || !matches!(
            rule.op.as_deref(),
            Some(
                "gt" | "ge"
                    | "lt"
                    | "le"
                    | "eq"
                    | "ne"
                    | ">"
                    | ">="
                    | "<"
                    | "<="
                    | "=="
                    | "!="
                    | "crosses_above"
                    | "crosses_below"
                    | "cross_up"
                    | "cross_down"
            )
        )
    {
        return Err("cash predicate requires a supported comparison and declared operands".into());
    }
    Ok(())
}

// Resolve thresholds from the same domain used by matrix and WFA expansion.
// Templates validate every choice before a provider is opened.
pub(super) fn portfolio_rule(request: &EngineRequestV2, key: &str) -> Result<DailyRankConditionInput, String> {
    fn resolve(node: &mut Value, request: &EngineRequestV2) -> Result<(), String> {
        match node {
            Value::Object(map) if map.contains_key("param_ref") => {
                let name = map["param_ref"].as_str().filter(|_| map.len() == 1)
                    .ok_or("invalid signal parameter reference")?;
                let workflow = &request.workflow;
                let domain = workflow.parameter_domains.get(name)
                    .ok_or_else(|| format!("unknown signal parameter {name}"))?;
                let (_, values) = crate::strategy_compiler::axis(domain).map_err(|e| e.to_string())?;
                if values.is_empty() || !values.iter().all(Value::is_number) {
                    return Err(format!("signal threshold {name} requires numeric values"));
                }
                *node = match workflow.resolved_parameters.get(name) {
                    Some(v) if v.is_number() => v.clone(),
                    None if workflow.resolved_parameters.is_empty()
                        && workflow.run_scope != crate::engine_request::RunScopeId::Single => values[0].clone(),
                    _ => return Err(format!("missing numeric signal parameter {name}")),
                };
            }
            Value::Object(map) => {
                for child in map.values_mut() { resolve(child, request)?; }
            }
            Value::Array(items) => {
                for child in items { resolve(child, request)?; }
            }
            _ => {}
        }
        Ok(())
    }
    let plan = &request.strategy.decision_plan;
    let mut node = plan.signals[key].clone();
    resolve(&mut node, request)?;
    let condition = condition_from_value(&node);
    validate_predicate(&condition, plan)?;
    Ok(condition)
}

fn sessions(value: &Value, name: &str) -> Result<NonZeroU32, String> {
    serde_json::from_value(value.clone())
        .map_err(|_| format!("{name} requires a positive integer session count"))
}

fn has_timer(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            value["op"] == "position.hold_sessions" || map.values().any(has_timer)
        }
        Value::Array(items) => items.iter().any(has_timer),
        _ => false,
    }
}

impl Policy {
    // Called by EngineRequest validation for both static preparation and execution.
    pub(crate) fn parse(request: &EngineRequestV2) -> Result<Self, String> {
        Self::for_route(request, CompiledRoutePlan::compile(request).ok())
    }

    pub(crate) fn for_route(request: &EngineRequestV2, compiled: Option<CompiledRoutePlan>) -> Result<Self, String> {
        let plan = &request.strategy.decision_plan;
        let signals = &plan.signals;
        let fill = &request.simulation.fill_model;
        let policy = &fill["position_policy"];
        let stateful = signals
            .get("conflict_policy")
            .is_some_and(|v| v == "stateful");
        let timer = signals["exit"]["op"] == "position.hold_sessions";
        let extend = policy["on_entry_signal_while_holding"] == "extend_hold";
        let cap = request.simulation.cash_quantity_capability.as_ref();
        let signal_route = compiled.is_some_and(|p| p.route == RuntimeRoute::SingleAssetSignal);
        let v3 = compiled.is_some_and(CompiledRoutePlan::next_open_signal);
        let portfolio = signal_route && compiled.is_some_and(|p| p.cash == Some(CashSchema::Scheduled));
        let binding = &request.strategy.stream_binding;
        let clock = &request.data_requirements.bar_time;
        let decision = clock
            .streams
            .iter()
            .find(|s| s.stream_id == binding.decision_stream_id);
        let weekly = v3 && decision.is_some_and(|s| s.bar_spec.unit == ContractBarUnitV1::Week);
        let explicit = plan.allocation.get("target_exposure");
        let min_hold = policy.get("min_hold_sessions");
        if signals.get("target_exposure").is_some()
            || signals.get("min_hold_sessions").is_some()
            || policy.get("target_exposure").is_some()
            || policy.get("conflict_policy").is_some()
        {
            return Err("use allocation.target_exposure, signals.conflict_policy and fill_model.position_policy.min_hold_sessions".into());
        }
        if !timer
            && (plan
                .required_operations
                .contains(&OperationId::HoldSessions)
                || has_timer(signals)
                || has_timer(&plan.selection))
        {
            return Err("position.hold_sessions must be a direct exit".into());
        }
        if portfolio {
            if !cap.is_some_and(|c| c["execution_timing"]["reference_policy"] == "previous_completed_close") {
                return Err("cash portfolio signals require previous_completed_close sizing".into());
            }
            let symbol = plan.allocation["symbol"].as_str().ok_or("cash portfolio signals require allocation.symbol")?;
            if !request.data_requirements.symbols.iter().any(|s| s == symbol)
                || plan.selection != json!({}) || plan.rebalance != json!({})
                || plan.allocation["target_weight"] != signals["target_weight"]
                || signals["target_weight"].as_f64() != Some(1.0)
                || timer || extend || explicit.is_some() || min_hold.is_some()
                || signals.get("conflict_policy").is_some()
                || policy.get("simultaneous_signal_policy").is_some()
            {
                return Err("cash portfolio signals require a universe allocation.symbol, target_weight 1 and plain entry/exit predicates".into());
            }
        } else if plan.allocation.get("symbol").is_some() && plan.allocation["method"] == "position_state" {
            return Err("allocation.symbol requires cash v4 position_state entry and exit".into());
        }
        if !portfolio && !weekly
            && !timer
            && !extend
            && explicit.is_none()
            && min_hold.is_none()
            && !stateful
            && !(signal_route
                && signals.get("conflict_policy").is_some())
        {
            return Ok(Self::default());
        }
        if !(portfolio || v3 && request.data_requirements.symbols.len() == 1)
            || request.simulation.account.account_type != AccountType::Cash
            || request.simulation.account.balance_mode != BalanceMode::Cash
            || !signal_route
            || request.strategy.strategy_profile_id
                != crate::config::StrategyProfileId::SelectionTimingPortfolio
        {
            return Err(
                "cash next-open policy requires a cash v3 single instrument or v4 portfolio position_state signal".into(),
            );
        }
        if signals.get("conflict_policy").is_some() && !stateful
            || stateful && policy.get("simultaneous_signal_policy").is_some()
            || !matches!(
                policy["on_entry_signal_while_holding"].as_str(),
                Some("ignore_new_signal" | "extend_hold")
            )
            || extend && !timer
            || timer && !stateful
        {
            return Err("invalid cash conflict or holding policy. Timed exits require stateful and only timed exits support extend_hold".into());
        }
        if fill["timing"] != "timeline"
            || !fill["actions"].as_array().is_some_and(|a| {
                a.len()==2 && [("entry","enter"),("exit","exit")].iter().all(|(key,action)|
                a.contains(&json!({"signal":key,"action":action,"price":"open","offset_bars":1})))
            })
        {
            return Err("cash signals require one entry and one exit at the next open".into());
        }
        validate_next_open_signal_actions(request).map_err(|e| e.to_string())?;
        let execution = clock
            .streams
            .iter()
            .find(|s| s.stream_id == binding.execution_stream_id)
            .ok_or("missing daily execution stream")?;
        let decision = decision.ok_or("missing decision stream")?;
        if execution.bar_spec.unit != ContractBarUnitV1::Day
            || execution.bar_spec.step != 1
            || execution.bar_spec.alignment != ContractBarAlignmentV1::SessionOpen
            || [execution, decision].iter().any(|s| {
                s.bar_spec.price_type != BarPriceTypeV1::Last
                    || s.timestamp_semantics.availability_policy
                        != BarAvailabilityPolicyV1::BarClose
                    || s.timestamp_semantics.timestamp_convention
                        != BarTimestampConventionV1::BarClose
            })
            || (decision != execution
                && !(weekly
                    && decision.bar_spec.step == 1
                    && matches!(&decision.source,
                BarStreamSourceV1::Derived{parent_stream_id, partial_first_bar_policy:PartialBarPolicyV1::Omit,
                    partial_final_bar_policy:FinalPartialBarPolicyV1::Omit,..} if parent_stream_id == &execution.stream_id)))
        {
            return Err("cash session policies require daily closes or complete derived weeks over daily execution with partial bars omitted".into());
        }
        use crate::static_exchange_calendars::StaticCalendarId;
        let calendar = StaticCalendarId::parse_strict(&clock.session_model.calendar_id)
            .map_err(|e| e.to_string())?;
        if calendar == StaticCalendarId::Crypto247
            || clock.session_model.timezone != calendar.timezone()
        {
            return Err(
                "cash next-open sessions require the exchange timezone and a strict overnight gap"
                    .into(),
            );
        }
        if portfolio {
            portfolio_rule(request, "entry")?;
            portfolio_rule(request, "exit")?;
        } else {
            validate_predicate(&condition_from_value(&signals["entry"]), plan)?;
            if !timer {
                validate_predicate(&condition_from_value(&signals["exit"]), plan)?;
            }
        }
        let min_hold = min_hold
            .map(|v| sessions(v, "min_hold_sessions"))
            .transpose()?;
        let hold_sessions = if timer {
            if !plan
                .required_operations
                .contains(&OperationId::HoldSessions)
                || signals["exit"]
                    .as_object()
                    .is_none_or(|exit| exit.len() != 2)
                || has_timer(&signals["entry"])
                || has_timer(&plan.selection)
            {
                return Err(
                    "position.hold_sessions requires only sessions and direct exit usage".into(),
                );
            }
            let count = sessions(&signals["exit"]["sessions"], "position.hold_sessions")?;
            if min_hold.is_some_and(|min| min > count) {
                return Err("min_hold_sessions exceeds timed holding period".into());
            }
            Some(count)
        } else {
            None
        };
        let exposure = if let Some(value) = explicit {
            if signals.get("target_weight").is_some()
                || plan.allocation.get("target_weight").is_some()
            {
                return Err("target_exposure and target_weight are mutually exclusive".into());
            }
            let weight = ExactWeight::from_json(value)?;
            if weight.numerator <= 0 || weight.numerator > weight.denominator {
                return Err("target_exposure must be in (0, 1]".into());
            }
            Some(weight)
        } else {
            if !matches!(signals["target_weight"].as_f64(), Some(0.0 | 1.0)) {
                return Err("use allocation.target_exposure for fractional cash sizing".into());
            }
            None
        };
        let limit = ExactWeight::from_json(&request.simulation.risk["max_gross_exposure"])?;
        let target = match &exposure {
            Some(weight) => weight.clone(),
            None => ExactWeight::from_json(&signals["target_weight"])?,
        };
        if i128::from(target.numerator) * i128::from(limit.denominator)
            > i128::from(limit.numerator) * i128::from(target.denominator)
        {
            return Err("cash target exceeds risk.max_gross_exposure".into());
        }
        Ok(Self {
            stateful,
            exposure,
            min_hold,
            hold_sessions,
            extend,
        })
    }
}

/// Only actual buys start a clock. A repeat moves the next-open anchor
/// forward without changing the entry fill or the number of shares.
pub(super) struct Holding {
    fill: usize,
    anchor: usize,
}

impl Holding {
    pub(super) fn filled(index: usize) -> Self {
        Self {
            fill: index,
            anchor: index,
        }
    }

    pub(super) fn eligible(&self, policy: &Policy, index: usize) -> bool {
        policy
            .min_hold
            .is_none_or(|n| index - self.fill >= n.get() as usize - 1)
    }
}

pub(super) struct Conditions {
    fields: BTreeMap<String, StoredField>,
    entry: DailyRankConditionInput,
    exit: DailyRankConditionInput,
    rows: BTreeMap<u64, usize>,
}

impl Conditions {
    pub(super) fn new(
        request: &EngineRequestV2,
        fields: BTreeMap<String, StoredField>,
        bars: &[PreparedDecisionBar],
    ) -> Self {
        let signals = &request.strategy.decision_plan.signals;
        Self {
            fields,
            entry: condition_from_value(&signals["entry"]),
            exit: condition_from_value(&signals["exit"]),
            rows: bars
                .iter()
                .enumerate()
                .map(|(i, b)| (b.source_execution_sequence, i))
                .collect(),
        }
    }

    fn test(&self, rule: &DailyRankConditionInput, row: usize) -> Result<bool, EngineRuntimeError> {
        evaluate_condition_at(rule, &self.fields, row, 1, 0)
            .map(|value| value == ConditionTruth::True)
            .map_err(|e| EngineRuntimeError::UnsupportedProfile(e.to_string()))
    }

    pub(super) fn flat_entry(&self, row: usize) -> Result<bool, EngineRuntimeError> {
        self.test(&self.entry, row)
    }

    // Returns true only for the transition appropriate to the actual account.
    pub(super) fn transition(
        &self,
        policy: &Policy,
        holding: &mut Holding,
        held: bool,
        index: usize,
        sequence: u64,
    ) -> Result<bool, EngineRuntimeError> {
        let row = self.rows.get(&sequence).copied();
        if !held {
            return row.map_or(Ok(false), |i| self.test(&self.entry, i));
        }
        if let Some(n) = policy.hold_sessions {
            if policy.extend && row.map_or(Ok(false), |i| self.test(&self.entry, i))? {
                holding.anchor = index + 1;
                return Ok(false);
            }
            return Ok(index - holding.anchor >= n.get() as usize - 1);
        }
        if !holding.eligible(policy, index) {
            return Ok(false);
        }
        row.map_or(Ok(false), |i| self.test(&self.exit, i))
    }
}

//! Bind only schedule inputs. The hashed request retains its original template,
//! resolved parameters and hash. Data pins, account terms and costs cannot vary.
use crate::config::WorkflowId;
use crate::engine_request::EngineRequestV2;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::BTreeSet;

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
            "period" => matches!(v.as_str(), Some("month" | "year")),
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
    match plan.allocation["method"].as_str() {
        Some("fixed_expiry_breakout") => {
            for key in [
                "lookback_sessions",
                "research_delay_bars",
                "wait_bars",
                "hold_bars",
            ] {
                resolve(&mut plan.allocation[key], key)?;
            }
        }
        Some("periodic_weights") => resolve(&mut plan.allocation["period"], "period")?,
        Some("inverse_volatility") => resolve(
            &mut plan.allocation["lookback_sessions"],
            "inverse_lookback",
        )?,
        Some("calendar_event_overlay")
            if plan.rebalance["trigger"]["op"] == "calendar.month_nth_trading_day" =>
        {
            resolve(&mut plan.rebalance["trigger"]["ordinal"], "ordinal")?;
        }
        _ => return Err("Unsupported weight schedule".into()),
    }
    if used.len() != workflow.parameter_domains.len() {
        return Err("Weight matrix domains must bind executable schedule parameters".into());
    }
    Ok(Cow::Owned(bound))
}

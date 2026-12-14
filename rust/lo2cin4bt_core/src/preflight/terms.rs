use super::Diagnostic;
use crate::cash_execution_matcher::ExactWeight;
use serde_json::Value;

fn ratio(v: &Value, path: &str) -> Result<ExactWeight, Diagnostic> {
    ExactWeight::from_json(v).map_err(|e| Diagnostic::new("invalid_exposure", path, e))
}

fn gross(
    weights: &serde_json::Map<String, Value>,
    path: &str,
    allow_short: bool,
    limit: &ExactWeight,
) -> Result<(), Diagnostic> {
    // Compare the exact decimal ratios before rounding a single fill or money atom.
    let mut numerator = 0_i128;
    let mut denominator = 1_i128;
    for (symbol, v) in weights {
        let weight = ratio(v, &format!("{path}.{symbol}"))?;
        if weight.numerator < 0 && !allow_short {
            return Err(Diagnostic::new(
                "negative_target_short_forbidden",
                &format!("{path}.{symbol}"),
                "declared negative weight requires short permission",
            ));
        }
        let d = i128::from(weight.denominator);
        let (mut a, mut b) = (denominator, d);
        while b != 0 {
            (a, b) = (b, a % b);
        }
        let overflow = || {
            Diagnostic::new(
                "invalid_exposure",
                path,
                "exposure exceeds exact ratio capacity",
            )
        };
        numerator = numerator
            .checked_mul(d / a)
            .and_then(|n| {
                i128::from(weight.numerator)
                    .abs()
                    .checked_mul(denominator / a)
                    .and_then(|w| n.checked_add(w))
            })
            .ok_or_else(overflow)?;
        denominator = denominator.checked_mul(d / a).ok_or_else(overflow)?;
        if numerator
            .checked_mul(limit.denominator.into())
            .ok_or_else(overflow)?
            > denominator
                .checked_mul(limit.numerator.into())
                .ok_or_else(overflow)?
        {
            return Err(Diagnostic::new(
                "gross_exposure_exceeded",
                path,
                "declared gross weight exceeds max_gross_exposure",
            ));
        }
    }
    Ok(())
}

fn validate_data_contract(raw: &Value) -> Result<(), Diagnostic> {
    let factors = &raw["strategy"]["decision_plan"]["factor_pipeline"];
    if !factors.is_null() && !factors.as_object().is_some_and(|m| m.is_empty()) {
        return Err(Diagnostic::new(
            "retired_factor_pipeline",
            "strategy.decision_plan.factor_pipeline",
            "factor_pipeline is retired; use computed_fields",
        ));
    }
    let data = &raw["data_requirements"];
    validate_calendar_window_start(
        data["bar_time"]["session_model"]["calendar_id"]
            .as_str()
            .unwrap_or(""),
        data["start_date"].as_str().unwrap_or(""),
        "data_requirements.start_date",
    )?;
    if let Some(features) = data["external_features"].as_array() {
        for (index, feature) in features.iter().enumerate() {
            let source = &feature["source"];
            if source["kind"] == "provider_bars" {
                validate_calendar_window_start(
                    feature["calendar_id"].as_str().unwrap_or(""),
                    source["window"]["start"].as_str().unwrap_or(""),
                    &format!("data_requirements.external_features[{index}].source.window.start"),
                )?;
            }
        }
    }

    for name in ["bar_time", "stream_binding"] {
        if data["provider_config"].get(name).is_some() {
            return Err(Diagnostic::new(
                "duplicate_provider_time_contract",
                &format!("data_requirements.provider_config.{name}"),
                format!("provider_config must not duplicate {name}"),
            ));
        }
    }
    if crate::provider_authority::is_external_provider(data["provider"].as_str().unwrap_or("")) {
        for name in ["start_date", "end_date"] {
            if data[name]
                .as_str()
                .is_none_or(|date| date.trim().is_empty())
            {
                return Err(Diagnostic::new(
                    "missing_provider_window",
                    &format!("data_requirements.{name}"),
                    format!("external provider requires explicit {name}"),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn validate(raw: &Value) -> Result<(), Diagnostic> {
    validate_actions(raw)?;
    let sim = &raw["simulation"];
    let risk = &sim["risk"];
    validate_data_contract(raw)?;
    if sim.get("perpetual_execution_spec").is_none() {
        crate::fill_terms::validate(&sim["fill_model"]).map_err(|e| {
            Diagnostic::new(
                "invalid_fill_terms",
                &format!("simulation.fill_model.{}", e.field),
                e,
            )
        })?;
        if !risk["allow_short"].is_boolean() {
            return Err(Diagnostic::new(
                "invalid_risk_terms",
                "simulation.risk.allow_short",
                "allow_short must be boolean",
            ));
        }
    }

    let policy = sim["account"].get("idle_cash_interest_policy");
    if let Some(p) = policy {
        if !matches!(p["day_count"].as_str(), Some("ACT/360" | "ACT/365")) {
            return Err(Diagnostic::new(
                "invalid_idle_cash_interest_policy",
                "simulation.account.idle_cash_interest_policy.day_count",
                "unsupported idle cash day count",
            ));
        }
        let id = p["rate_feature_id"].as_str();
        let curve = raw["data_requirements"]["external_features"]
            .as_array()
            .and_then(|fs| {
                fs.iter()
                    .find(|f| id.is_some() && f["feature_id"].as_str() == id)
            });
        if !curve.is_some_and(|f| f["availability"]["model"] == "explicit_column") {
            return Err(Diagnostic::new(
                "invalid_idle_cash_interest_policy",
                "simulation.account.idle_cash_interest_policy.rate_feature_id",
                "idle cash rate requires an explicit publication clock",
            ));
        }
        if sim["venue"]["settlement_days"] != 0 {
            return Err(Diagnostic::new(
                "invalid_idle_cash_interest_policy",
                "simulation.venue.settlement_days",
                "settled principal requires T+0",
            ));
        }
    }
    if let Some(perp) = sim.get("perpetual_execution_spec") {
        if perp["schema_version"] != "perpetual_execution_request.v2" {
            return Err(Diagnostic::new(
                "unsupported_perpetual_version",
                "simulation.perpetual_execution_spec.schema_version",
                "perpetual V2 required",
            ));
        }
    }
    let config = &raw["data_requirements"]["provider_config"];
    let source_market = &config["provider_options"]["market_type"];
    let declared_market = &config["market_type"];
    let has_perpetual_model = sim.get("perpetual_execution_spec").is_some();
    if !has_perpetual_model
        && (source_market == "usdt_perpetual" || declared_market == "usdt_perpetual")
    {
        return Err(Diagnostic::new(
            "perpetual_account_not_supported",
            "simulation.perpetual_execution_spec",
            "a perpetual data source requires the explicit perpetual account model",
        ));
    }
    if has_perpetual_model
        && (config.get("provider").is_some() || config.get("provider_options").is_some())
    {
        if config["provider_options"]["market_type"] != config["market_type"] {
            return Err(Diagnostic::new(
                "perpetual_market_identity_mismatch",
                "data_requirements.provider_config.provider_options.market_type",
                "perpetual acquisition and execution market identities must agree",
            ));
        }
        let inputs = &config["provider_options"]["account_inputs"];
        if raw["data_requirements"]["provider"] != "binance"
            || inputs["schema_version"] != "perpetual_account_inputs.v1"
            || !matches!(inputs["mark_interval"].as_str(), Some("1m" | "1h"))
        {
            return Err(Diagnostic::new(
                "unsupported_perpetual_account_inputs",
                "data_requirements.provider_config.provider_options.account_inputs",
                "perpetual config requires declared supported account inputs",
            ));
        }
    }
    if let Some(cap) = sim.get("cash_quantity_capability") {
        if sim["account"]["dividend_reinvestment_policy"].is_null() {
            return Err(Diagnostic::new(
                "invalid_dividend_reinvestment_policy",
                "simulation.account.dividend_reinvestment_policy",
                "cash quantity requires an explicit dividend reinvestment policy",
            ));
        }
        if cap["instrument_policies"]
            .as_object()
            .is_some_and(|policies| {
                policies.keys().any(|symbol| {
                    !raw["data_requirements"]["symbols"]
                        .as_array()
                        .is_some_and(|symbols| symbols.iter().any(|s| s == symbol))
                })
            })
        {
            return Err(Diagnostic::new(
                "unknown_instrument_policy",
                "simulation.cash_quantity_capability.instrument_policies",
                "instrument policy must name a requested symbol",
            ));
        }
    }
    let limit = ratio(
        &risk["max_gross_exposure"],
        "simulation.risk.max_gross_exposure",
    )?;
    let leverage = ratio(
        &sim["account"]["leverage_limit"],
        "simulation.account.leverage_limit",
    )?;
    if limit.numerator <= 0
        || leverage.numerator <= 0
        || i128::from(limit.numerator) * i128::from(leverage.denominator)
            > i128::from(leverage.numerator) * i128::from(limit.denominator)
    {
        return Err(Diagnostic::new(
            "leverage_limit_exceeded",
            "simulation.risk.max_gross_exposure",
            "gross exposure must be positive and within account leverage",
        ));
    }
    let allow_short = risk["allow_short"].as_bool().unwrap_or(false);
    let decision = &raw["strategy"]["decision_plan"];
    let allocation = &decision["allocation"];
    if let Some(weights) = allocation["weights"].as_object() {
        gross(
            weights,
            "strategy.decision_plan.allocation.weights",
            allow_short,
            &limit,
        )?;
    }
    if let Some(actions) = sim["fill_model"]["actions"].as_array() {
        for (i, action) in actions.iter().enumerate() {
            if let Some(weights) = action["weights"].as_object() {
                gross(
                    weights,
                    &format!("simulation.fill_model.actions[{i}].weights"),
                    allow_short,
                    &limit,
                )?;
            }
        }
    }
    if let Some(target) = decision["rebalance"]["event_window"].get("target") {
        for key in ["weights", "weights_if_true", "weights_if_false"] {
            if let Some(weights) = target[key].as_object() {
                gross(
                    weights,
                    &format!("strategy.decision_plan.rebalance.event_window.target.{key}"),
                    allow_short,
                    &limit,
                )?;
            }
        }
    }
    if allow_short && sim["account"]["account_type"] == "cash" {
        return Err(Diagnostic::new(
            "short_account_not_supported",
            "simulation.account.account_type",
            "short permission requires a margin or perpetual account",
        ));
    }
    Ok(())
}
// Explicit schedules and event windows admit only the declared phase and target source.
fn validate_actions(raw: &Value) -> Result<(), Diagnostic> {
    let decision = &raw["strategy"]["decision_plan"];
    let simulation = &raw["simulation"];
    let window = decision["rebalance"].get("event_window");
    let op = decision["required_operations"]
        .as_array()
        .is_some_and(|v| v.contains(&serde_json::json!("target.event_window")));
    if window.is_some() && !op {
        return Err(Diagnostic::new(
            "invalid_event_window",
            "strategy.decision_plan.required_operations",
            "required_operations must contain target.event_window",
        ));
    }
    if window.is_none() && op {
        return Err(Diagnostic::new(
            "invalid_event_window",
            "strategy.decision_plan.rebalance.event_window",
            "event_window is required for the declared operation",
        ));
    }
    let explicit = simulation["cash_quantity_capability"]["schema_version"]
        == "cash_quantity_execution.v4"
        && ["entry", "exit"]
            .iter()
            .all(|k| decision["signals"][*k]["op"] == "calendar.event_date");
    if window.is_none() && !explicit {
        return Ok(());
    }
    if window.is_some() && decision["allocation"]["method"] != "calendar_event_overlay" {
        return Err(Diagnostic::new(
            "invalid_event_window",
            "strategy.decision_plan.allocation.method",
            "allocation.method must be calendar_event_overlay",
        ));
    }
    let code = |cash_code| {
        if window.is_some() {
            "invalid_event_window"
        } else {
            cash_code
        }
    };
    let root = "simulation.fill_model.actions";
    let actions = simulation["fill_model"]["actions"]
        .as_array()
        .filter(|a| a.len() == 2)
        .ok_or_else(|| {
            Diagnostic::new(
                code("invalid_calendar_actions"),
                root,
                "one entry and one exit required",
            )
        })?;
    let mut seen = std::collections::BTreeSet::new();
    for (index, action) in actions.iter().enumerate() {
        let path = |key: &str| format!("{root}[{index}].{key}");
        let signal = action["signal"].as_str().unwrap_or_default();
        if !matches!(signal, "entry" | "exit") || !seen.insert(signal) {
            return Err(Diagnostic::new(
                code("invalid_calendar_actions"),
                &path("signal"),
                "signal must uniquely identify entry or exit",
            ));
        }
        if !matches!(action["price"].as_str(), Some("open" | "close")) {
            return Err(Diagnostic::new(
                code("invalid_calendar_phase"),
                &path("price"),
                "price must be open or close",
            ));
        }
        let zero = window.is_none()
            || signal == "exit"
                && window.is_some_and(|w| {
                    matches!(
                        w["exit_anchor"].as_str(),
                        Some("announced_end" | "month_end")
                    )
                });
        if action["offset_bars"]
            .as_u64()
            .is_none_or(|offset| (offset == 0) != zero)
        {
            return Err(Diagnostic::new(
                code("invalid_calendar_offset"),
                &path("offset_bars"),
                "offset_bars conflicts with anchor",
            ));
        }
        let expected = if window.is_some_and(|w| w.get("restore").is_none()) && signal == "exit" {
            "flatten"
        } else {
            "set_target_weights"
        };
        if action["action"] != expected
            || if window.is_some() {
                action.get("weights").is_some()
            } else {
                !action["weights"].is_object()
            }
        {
            return Err(Diagnostic::new(
                code("invalid_calendar_target"),
                &path("action"),
                "action or weight source conflicts with schedule",
            ));
        }
    }
    Ok(())
}

fn validate_calendar_window_start(
    calendar: &str,
    raw: &str,
    field: &str,
) -> Result<(), Diagnostic> {
    use chrono::{DateTime, Datelike, Utc};
    let start = raw.trim();
    if start.is_empty() || !matches!(calendar, "XNYS" | "XKRX" | "XBSP" | "CRYPTO_24_7") {
        return Ok(());
    }
    let invalid = || {
        Diagnostic::new(
            "invalid_calendar_window",
            field,
            "calendar start requires an explicit supported one-day UTC nanosecond window",
        )
    };
    let instant = if start.len() == 10 {
        crate::exchange_calendar::parse_strict_iso_date(start)
            .ok()
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .map(|v| v.and_utc())
    } else {
        // chrono also accepts lowercase separators and sub-nanosecond precision.
        // These do not identify a timestamp in the public calendar contract.
        let bytes = start.as_bytes();
        let zone = if start.ends_with('Z') {
            start.len() - 1
        } else {
            start.len().saturating_sub(6)
        };
        let fraction = bytes.get(19..zone);
        let canonical = bytes.get(10) == Some(&b'T')
            && bytes.get(16) == Some(&b':')
            && bytes
                .get(17..19)
                .is_some_and(|s| s.iter().all(u8::is_ascii_digit) && s < &b"60"[..])
            && fraction.is_some_and(|s| {
                s.is_empty()
                    || ((2..=10).contains(&s.len())
                        && s[0] == b'.'
                        && s[1..].iter().all(u8::is_ascii_digit))
            })
            && (start.ends_with('Z')
                || matches!(bytes.get(zone), Some(b'+' | b'-'))
                    && bytes.get(zone + 3) == Some(&b':'));
        if !canonical {
            return Err(invalid());
        }
        DateTime::parse_from_rfc3339(start)
            .ok()
            .map(|v| v.with_timezone(&Utc))
    }
    .ok_or_else(invalid)?;
    let first_ns = instant
        .timestamp_nanos_opt()
        .filter(|v| *v != i64::MIN)
        .ok_or_else(invalid)?;
    let end_ns = first_ns
        .checked_add(86_400_000_000_000)
        .ok_or_else(invalid)?;
    // The installed XKRX package supports session labels 1956-01-01 through
    // 2050-12-31 inclusive. The upper label is evaluated at end_exclusive - 1 ns.
    if calendar == "XKRX"
        && (instant.year() < 1956 || DateTime::from_timestamp_nanos(end_ns - 1).year() > 2050)
    {
        return Err(invalid());
    }
    Ok(())
}

//! Rank selectors and sizing policies share a single decision clock and universe.
use crate::engine_request::{AccountType, ContractBarUnitV1, DecisionPlanV1, EngineRequestV2};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeSet;

mod decisions;
pub(crate) mod optimization;
pub(crate) use decisions::{prepare, OpeningDecision};

const METHODS: [(&str, &str); 4] = [
    ("market_cap", "allocation.market_cap"),
    ("score_proportional", "allocation.score_proportional"),
    (
        "capped_inverse_volatility",
        "allocation.capped_inverse_volatility",
    ),
    (
        "ledoit_wolf_max_sharpe",
        "allocation.ledoit_wolf_max_sharpe",
    ),
];

pub(crate) fn new_method(method: &str) -> bool {
    METHODS.iter().any(|(name, _)| *name == method)
}

/// Wire fields imply operation identities, so a second author-supplied op cannot
/// contradict the method. The compiler and capability admission use this same list.
pub(crate) fn operations(
    selection: &Value,
    allocation: &Value,
) -> Vec<(&'static str, &'static str)> {
    let mut result = Vec::new();
    for (key, op) in [
        ("reference_subset", "selection.reference_subset"),
        ("second_rank", "selection.second_rank"),
    ] {
        if selection.get(key).is_some() {
            result.push(("multi_asset.selection", op));
        }
    }
    if let Some((_, op)) = METHODS
        .iter()
        .find(|(name, _)| allocation["method"] == *name)
    {
        result.push(("multi_asset.allocation", *op));
    }
    result
}

pub(crate) fn signed(selection: &Value, method: &str) -> bool {
    method == "equal_weight_long_short"
        || (method == "market_cap"
            && (selection.get("short_bottom_n").is_some()
                || selection.get("short_bottom_pct").is_some()
                || selection["reference_subset"].get("short_bucket").is_some()))
}

pub(crate) fn active(plan: &DecisionPlanV1) -> bool {
    plan.required_operations.contains(&crate::OperationId::PanelPit)
        || (plan.selection.get("rank_by").is_some() && plan.required_operations.iter()
            .any(|op|matches!(op,crate::OperationId::PartialAdjustmentRate | crate::OperationId::LiquidityImpact)))
        || new_method(plan.allocation["method"].as_str().unwrap_or_default())
        || plan.selection.get("second_rank").is_some()
        || plan.selection.get("reference_subset").is_some()
        || plan
            .rebalance
            .get("force_rebalance_on_unchanged_membership")
            .is_some()
        || (plan.rebalance["trigger"]["op"] == "calendar.quarter_start"
            && plan.selection.get("rank_by").is_some())
        || (plan.rebalance["trigger"]["op"] != "target.change"
            && ["long_top_pct", "short_bottom_pct", "top_pct"]
                .iter()
                .any(|key| plan.selection.get(key).is_some()))
}

pub(crate) fn roots(plan: &DecisionPlanV1) -> Vec<(&'static str, &str)> {
    let mut result = Vec::new();
    for (path, value) in [
        (
            "selection.second_rank.rank_by",
            &plan.selection["second_rank"]["rank_by"],
        ),
        (
            "selection.reference_subset.field",
            &plan.selection["reference_subset"]["field"],
        ),
        (
            "allocation.market_cap_field",
            &plan.allocation["market_cap_field"],
        ),
        (
            "allocation.risk_free_field",
            &plan.allocation["risk_free_field"],
        ),
    ] {
        if let Some(field) = value.as_str() {
            result.push((path, field));
        }
    }
    if let Some(fields) = plan.allocation["market_cap_fields"].as_object() {
        for field in fields.values().filter_map(Value::as_str) {
            result.push(("allocation.market_cap_fields", field));
        }
    }
    result
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    field: Option<String>,
    symbols: Option<Vec<String>>,
    quantiles: usize,
    long_bucket: usize,
    short_bucket: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SecondRank {
    rank_by: String,
    rank_order: String,
    top_n: usize,
    share: f64,
}

enum Allocation {
    Equal,
    MarketCap {
        fields: Vec<String>,
        lag: usize,
    },
    Score,
    Volatility {
        lookback: usize,
        cap: f64,
        optimizer: Option<Sharpe>,
    },
}

struct Sharpe {
    min_assets: usize,
    min_observations: usize,
    rate: String,
    annualization: usize,
}

struct Policy {
    reference: Option<Reference>,
    second: Option<SecondRank>,
    allocation: Allocation,
    force: Option<bool>,
}

fn check(ok: bool, reason: &str) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(reason.into())
    }
}

fn integer(obj: &Value, key: &str, min: usize) -> Result<usize, String> {
    obj[key]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n >= min)
        .ok_or_else(|| format!("{key} must be an integer >= {min}"))
}

pub(crate) fn validate(request: &EngineRequestV2) -> Result<(), String> {
    let plan = &request.strategy.decision_plan;
    let a = &plan.allocation;
    let method = a["method"].as_str().unwrap_or_default();
    for (owner, keys) in [
        (
            "market_cap",
            &["market_cap_field", "market_cap_fields", "lag_sessions"][..],
        ),
        (
            "ledoit_wolf_max_sharpe",
            &[
                "min_assets",
                "min_observations",
                "risk_free_field",
                "annualization_days",
            ][..],
        ),
    ] {
        if method != owner && keys.iter().any(|k| a.get(k).is_some()) {
            return Err(format!("allocation parameters require {owner}"));
        }
    }
    if matches!(method, "equal_weight" | "equal_weight_long_short") {
        check(
            a.get("max_weight").is_none() && a.get("lookback_days").is_none(),
            "max_weight and lookback_days require a capped method",
        )?;
    }
    if !active(plan) {
        return Ok(());
    }
    for (_, field) in roots(plan) {
        check(
            !field.trim().is_empty() && field == field.trim().to_lowercase(),
            "rank input fields must be nonempty lowercase names",
        )?;
    }
    let binding = &request.strategy.stream_binding;
    check(
        binding.execution_stream_id == binding.decision_stream_id
            && request.data_requirements.bar_time.streams.iter().any(|s| {
                s.stream_id == binding.execution_stream_id
                    && s.bar_spec.unit == ContractBarUnitV1::Day
                    && s.bar_spec.step == 1
            }),
        "cross-sectional policies require a shared daily execution and decision stream",
    )?;
    check(
        matches!(
            crate::runtime_route::classify_runtime_route(request),
            Ok(crate::runtime_route::RuntimeRoute::DailyRank)
        ) && request.simulation.perpetual_execution_spec.is_none()
            && plan.signals == serde_json::json!({}),
        "cross-sectional policies require daily rank",
    )?;
    let fill = &request.simulation.fill_model;
    check(
        fill["timing"] == "signal_close_for_next_bar"
            && matches!(fill["price"].as_str(), Some("next_open" | "close_to_close")),
        "rank sizing requires a completed close and next-bar timing",
    )?;
    for (_, op) in operations(&plan.selection, a) {
        let id: crate::OperationId =
            serde_json::from_value(Value::from(op)).map_err(|e| e.to_string())?;
        check(
            plan.required_operations.contains(&id),
            "rank policy missing required operation",
        )?;
    }
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)?;
    check(
        calendars.iter().all(|c| Some(c) == calendars.first()),
        "rank policies require a common calendar",
    )?;
    Policy::parse(request)?;
    crate::runtime_input_roles::validate_projection_roles(request)
}

impl Policy {
    fn parse(request: &EngineRequestV2) -> Result<Self, String> {
        let plan = &request.strategy.decision_plan;
        let s = &plan.selection;
        let a = &plan.allocation;
        let symbols = &request.data_requirements.symbols;
        let method = a["method"].as_str().ok_or("allocation.method required")?;
        let signed = signed(s, method);
        let risk = &request.simulation.risk;
        let long = a["long_gross_exposure"]
            .as_f64()
            .ok_or("long_gross_exposure required")?;
        let short = a["short_gross_exposure"]
            .as_f64()
            .ok_or("short_gross_exposure required")?;
        check(
            long > 0.0
                && (if signed { short > 0.0 } else { short == 0.0 })
                && long + short <= risk["max_gross_exposure"].as_f64().unwrap_or(0.0) + 1e-12,
            "rank exposures conflict with selected sides or risk.max_gross_exposure",
        )?;
        check(
            !signed
                || (request.simulation.account.account_type == AccountType::Margin
                    && risk["allow_short"] == true
                    && request
                        .simulation
                        .cash_quantity_capability
                        .as_ref()
                        .is_none_or(|c| c["schema_version"] == "cash_quantity_execution.v5")),
            "signed ranks require a short-enabled margin account",
        )?;
        check(
            s["rank_by"]
                .as_str()
                .is_some_and(|name| !name.trim().is_empty())
                && s.get("rank_order")
                    .is_none_or(|v| v == "asc" || v == "desc")
                && s.get("tie_breaker").is_none_or(|v|v=="symbol"),
            "rank_by required, rank_order must be asc or desc, tie_breaker must be symbol when supplied",
        )?;
        check(
            a["position_limit"]
                .as_f64()
                .is_some_and(|limit| limit > 0.0),
            "positive position_limit required",
        )?;
        let limit = risk
            .get("max_positions")
            .map(|_| integer(risk, "max_positions", 1))
            .transpose()?
            .unwrap_or(usize::MAX);
        let trigger = plan.rebalance["trigger"]["op"].as_str().unwrap_or_default();
        check(
            matches!(
                trigger,
                "calendar.every_session"
                    | "calendar.first_session"
                    | "calendar.month_start"
                    | "calendar.month_end"
                    | "calendar.quarter_start"
                    | "calendar.quarter_end"
                    | "calendar.year_start"
                    | "calendar.year_end"
                    | "calendar.weekday"
                    | "calendar.month_nth_trading_day"
            ),
            "rank policy requires a scheduled calendar trigger",
        )?;
        check(
            !matches!(trigger, "calendar.quarter_start" | "calendar.month_start")
                || request.simulation.fill_model["price"] == "next_open",
            "start-of-period ranks require next_open",
        )?;
        if trigger == "calendar.quarter_start" {
            check(
                plan.required_operations
                    .contains(&crate::OperationId::CalendarQuarterStart),
                "quarter_start must be a required operation",
            )?;
        }
        let force = plan
            .rebalance
            .get("force_rebalance_on_unchanged_membership")
            .map(|v| {
                v.as_bool()
                    .ok_or("force_rebalance_on_unchanged_membership must be boolean")
            })
            .transpose()?;
        check(
            force != Some(true)
                || plan
                    .rebalance
                    .get("adjustment_fraction").or_else(||plan.rebalance.get("partial_adjustment_rate"))
                    .is_none_or(|v| v.as_f64() == Some(1.0)),
            "forced restore requires a full adjustment",
        )?;
        let reference: Option<Reference> = s
            .get("reference_subset")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| e.to_string())?;
        let second: Option<SecondRank> = s
            .get("second_rank")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| e.to_string())?;
        if let Some(r) = &reference {
            check(
                second.is_none()
                    && [
                        "top_n",
                        "top_pct",
                        "long_top_n",
                        "long_top_pct",
                        "short_bottom_n",
                        "short_bottom_pct",
                        "rounding",
                        "rank_order",
                    ]
                    .iter()
                    .all(|k| s.get(k).is_none()),
                "reference_subset replaces ordered tail selection",
            )?;
            check(
                r.field.is_some() != r.symbols.is_some()
                    && r.symbols.as_ref().is_none_or(|list| {
                        !list.is_empty()
                            && list.iter().all(|name| symbols.contains(name))
                            && list.iter().collect::<BTreeSet<_>>().len() == list.len()
                    }),
                "reference_subset requires one field or unique declared symbols",
            )?;
            check(
                (2..=1000).contains(&r.quantiles)
                    && (1..=r.quantiles).contains(&r.long_bucket)
                    && signed == r.short_bucket.is_some()
                    && r.short_bucket
                        .is_none_or(|b| (1..=r.quantiles).contains(&b) && b != r.long_bucket),
                "invalid or overlapping reference buckets",
            )?;
        } else {
            let sizing = crate::selection::RankSizing::from_contract(s, method, None)
                .map_err(|e| e.to_string())?;
            check(
                if signed {
                    s.get("top_n").is_none() && s.get("top_pct").is_none()
                } else {
                    [
                        "long_top_n",
                        "long_top_pct",
                        "short_bottom_n",
                        "short_bottom_pct",
                    ]
                    .iter()
                    .all(|key| s.get(key).is_none())
                },
                "rank counts do not match allocation sides",
            )?;
            let top = if sizing.long_pct.is_none() {
                integer(s, if signed { "long_top_n" } else { "top_n" }, 1)?
            } else {
                0
            };
            let bottom = if signed && sizing.short_pct.is_none() {
                integer(s, "short_bottom_n", 1)?
            } else {
                0
            };
            if let Some(leg) = &second {
                check(
                    method == "equal_weight"
                        && top > 0
                        && leg.top_n > 0
                        && leg.share > 0.0
                        && leg.share < 1.0
                        && matches!(leg.rank_order.as_str(), "asc" | "desc"),
                    "second_rank requires top_n, equal_weight and share in (0,1)",
                )?;
            }
            check(
                top.saturating_add(bottom)
                    .saturating_add(second.as_ref().map_or(0, |v| v.top_n))
                    .min(symbols.len())
                    <= limit,
                "maximum selection exceeds risk.max_positions",
            )?;
        }
        if new_method(method) || second.is_some() {
            check(
                a["position_limit"]
                    .as_f64()
                    .is_some_and(|p| p >= long.max(short)),
                "position_limit would truncate sizing; use max_weight for capped methods",
            )?;
            check(
                a.get("target_weight").is_none() && a.get("target_exposure").is_none(),
                "rank allocations use long_gross_exposure and short_gross_exposure",
            )?;
        }
        let volatility = matches!(
            method,
            "capped_inverse_volatility" | "ledoit_wolf_max_sharpe"
        );
        check(
            volatility || (a.get("max_weight").is_none() && a.get("lookback_days").is_none()),
            "max_weight and lookback_days require a capped method",
        )?;
        let allocation = match method {
            "equal_weight" | "equal_weight_long_short" => Allocation::Equal,
            "score_proportional" => Allocation::Score,
            "market_cap" => {
                let lag = integer(a, "lag_sessions", 0)?;
                let fields = match (a.get("market_cap_field"), a.get("market_cap_fields")) {
                    (Some(Value::String(field)), None) => vec![field.to_lowercase(); symbols.len()],
                    (None, Some(Value::Object(fields))) if fields.len() == symbols.len() => symbols
                        .iter()
                        .map(|symbol| {
                            let id = fields
                                .get(symbol)
                                .and_then(Value::as_str)
                                .ok_or("missing market cap binding")?;
                            check(
                                request
                                    .data_requirements
                                    .external_features
                                    .iter()
                                    .any(|f| f.feature_id == id),
                                "market_cap_fields must reference sealed features",
                            )?;
                            Ok::<_, String>(id.to_owned())
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    _ => {
                        return Err(
                            "declare one market_cap_field or market_cap_fields by symbol".into(),
                        )
                    }
                };
                Allocation::MarketCap { fields, lag }
            }
            "capped_inverse_volatility" | "ledoit_wolf_max_sharpe" => {
                let lookback = integer(a, "lookback_days", 2)?;
                let cap = a["max_weight"]
                    .as_f64()
                    .filter(|v| *v > 0.0 && *v <= 1.0)
                    .ok_or("max_weight must be in (0,1]")?;
                let optimizer = if method == "ledoit_wolf_max_sharpe" {
                    let min_observations = integer(a, "min_observations", 2)?;
                    check(
                        min_observations <= lookback,
                        "min_observations exceeds lookback_days",
                    )?;
                    Some(Sharpe {
                        min_assets: integer(a, "min_assets", 2)?,
                        min_observations,
                        rate: a["risk_free_field"]
                            .as_str()
                            .ok_or("risk_free_field required")?
                            .to_lowercase(),
                        annualization: integer(a, "annualization_days", 1)?,
                    })
                } else {
                    None
                };
                Allocation::Volatility {
                    lookback,
                    cap,
                    optimizer,
                }
            }
            _ => return Err("unsupported rank sizing".into()),
        };
        Ok(Self {
            reference,
            second,
            allocation,
            force,
        })
    }
}

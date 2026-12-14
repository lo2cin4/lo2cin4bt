use regex::Regex;
use serde_json::{json, Map, Value};
use std::sync::LazyLock;

use super::{fits_ascii_json, ANALYSIS, COMPOSITION};
use crate::read_side::ordered_json::{compact, fields, object};

const METRICS: &str = "total_return cagr annualized_std annualized_downside_risk max_drawdown
    average_drawdown recovery_factor sharpe sortino calmar periods_per_year elapsed_years
    var_95 var_99 cvar_95 cvar_99 skewness kurtosis max_drawdown_duration_days
    max_drawdown_duration_periods best_month worst_month positive_month_ratio bah_total_return
    bah_cagr bah_sharpe benchmark_correlation excess_return alpha beta average_long_exposure
    average_short_exposure average_cash_weight avg_holdings return_sample_count profitable_period_ratio
    downside_risk_mar_zero annualized_downside_risk_mar_zero sortino_mar_zero sharpe_effective_rf
    average_underwater_drawdown average_episode_drawdown scheduled_rebalances rebalance_count
    total_turnover avg_turnover avg_scheduled_turnover time_weighted_long_exposure
    time_weighted_short_exposure time_weighted_cash_weight time_weighted_gross_exposure
    time_weighted_net_exposure time_weighted_gross_holdings";
const CASH: &str = "closed_net_pnl boundary_closed_net_pnl open_cycle_net_pnl gross_profit
    gross_loss win_rate average_profit average_loss profit_factor reconciled_net_pnl
    winning_closed_count losing_closed_count flat_closed_count average_net_pnl payoff_ratio
    source_trade_cost_total source_borrow_cost_total";
const TRADES: &str = "win_rate average_trade_return average_winning_trade_return
    average_losing_trade_return capital_weighted_profit_factor";
const DEFINITION: &str = "formula_id unit basis definition cost_scope sample_basis producer";
const ROOT: &str = "schema_version status run_id validation config identities weights_bps
    source_currencies aligned_period start_time_ms end_time_ms observation_count metrics
    metric_contract_version metric_definitions cumulative_sleeve_pnl total_rebalance_fees
    variance_contributions correlation_matrix trade_statistics cash_attribution source_file_hashes artifacts";
const V2: &str = "analysis_cash_attribution analysis_trade_statistics analysis_metric_namespaces
    boundary_trade_policy calculation consumed_parent_roles correlations effective_window
    excluded_first_row_rebalance_fee execution_mode initial_allocation_fee_policy interval_boundary
    monthly_returns normalization parent parent_manifest parent_package requested_window
    return_interval_count rolling_correlations yearly_returns period_ledger_contract
    benchmark_contract_version benchmark";
const IDENTITIES: &str = "run_id candidate_id result_hash parameter_hash data_version";

pub(super) fn ordered_export(manifest: &Value, raw: &[u8], hash: &str) -> Option<String> {
    let mut validated = project(manifest, hash)?;
    validated["surface"] = json!("export");
    let source = fields(std::str::from_utf8(raw).ok()?)?;
    let get = |key| {
        source.iter().find(|(name, _)| name == key).map(|(_, value)| value.get())
    };
    let copy = |key| compact(get(key)?);
    let legacy = manifest["schema_version"] == COMPOSITION;
    let analysis = manifest["schema_version"] == ANALYSIS;
    let cash = if legacy { "cash_attribution" } else { "analysis_cash_attribution" };
    let trades = if legacy { "trade_statistics" } else { "analysis_trade_statistics" };
    let mut metrics = Vec::new();
    for (namespace, keys) in [("metrics", METRICS), (cash, CASH), (trades, TRADES)] {
        let section = fields(get(namespace)?)?;
        let by_name: std::collections::HashMap<_, _> = section.into_iter().collect();
        let mut names: Vec<_> = keys.split_ascii_whitespace().collect();
        if !legacy && namespace == "metrics" {
            names.extend(["downside_risk_mar_configured", "annualized_downside_risk_mar_configured", "sortino_mar_configured"]);
        }
        if namespace == cash && by_name.contains_key("source_funding_pnl_total") {
            names.extend(["source_funding_pnl_total", "account_dividend_net_income_total"]);
        }
        for name in names {
            metrics.push((format!("{namespace}.{name}"), compact(by_name.get(name)?.get())?));
        }
    }
    let mut output = Vec::new();
    for key in ["schema_version", "surface", "run_id", "source_schema_version", "manifest_content_hash", "metric_contract_version"] {
        output.push((key, validated[key].to_string()));
    }
    for key in if analysis {
        &["parent", "normalization", "return_interval_count"][..]
    } else {
        &["identities", "config", "weights_bps", "source_currencies"][..]
    } {
        output.push((key, copy(key)?));
    }
    let window = if legacy {
        object(["start_time_ms", "end_time_ms", "observation_count", "aligned_period"]
            .into_iter().map(|key| Some((key, copy(key)?))).collect::<Option<Vec<_>>>()?)?
    } else {
        copy("effective_window")?
    };
    output.extend([
        ("effective_window", window),
        ("metric_values", object(metrics.iter().map(|(key, value)| (key.as_str(), value.clone())))?),
        ("metric_definitions", copy("metric_definitions")?),
        ("interpretation", object(["authority", "nulls", "scope"].into_iter()
            .map(|key| (key, validated["interpretation"][key].to_string())))?),
    ]);
    if !legacy {
        for key in "execution_mode requested_window calculation boundary_trade_policy initial_allocation_fee_policy interval_boundary analysis_metric_namespaces excluded_first_row_rebalance_fee period_ledger_contract aligned_period observation_count benchmark_contract_version".split_ascii_whitespace() {
            if validated.get(key).is_some() {
                output.push((key, copy(key)?));
            }
        }
        if validated.get("benchmark").is_some() {
            let raw_benchmark = fields(get("benchmark")?)?;
            let fields = ["selection", "comparison", "legacy_slot_applicability"];
            output.push(("benchmark", object(fields.into_iter().map(|key| {
                let (_, raw) = raw_benchmark.iter().find(|(name, _)| name == key)?;
                Some((key, compact(raw.get())?))
            }).collect::<Option<Vec<_>>>()?)?));
        }
    }
    let body = object(output)?;
    // Guard against future divergence between validation and wire projection.
    (serde_json::from_str::<Value>(&body).ok()? == validated).then_some(body)
}

pub(super) fn project(manifest: &Value, hash: &str) -> Option<Value> {
    let legacy = manifest["schema_version"] == COMPOSITION;
    let analysis = manifest["schema_version"] == ANALYSIS;
    let version = if legacy {
        "composition_metrics.v2"
    } else {
        "composition_metrics.v2+analysis_mar.v1"
    };
    if manifest["metric_contract_version"] != version
        || manifest
            .as_object()?
            .keys()
            .any(|key| !has(ROOT, key) && (legacy || !has(V2, key)))
        || (!analysis && manifest["config"]["schema_version"] != "strategy_composition.v1")
    {
        return None;
    }
    if !legacy {
        if manifest.get("cash_attribution").is_some()
            || manifest.get("trade_statistics").is_some()
            || manifest["boundary_trade_policy"]
                != "entry_time_strictly_after_first_effective_row.v1"
            || manifest["calculation"]["schema_version"] != "strategy_composition_analysis.v2"
        {
            return None;
        }
        for window in ["requested_window", "effective_window"] {
            let window = &manifest[window];
            if !keys(window, "start_time_ms end_time_ms")
                || window["start_time_ms"].as_i64()? > window["end_time_ms"].as_i64()?
            {
                return None;
            }
        }
    }
    let cash = if legacy {
        "cash_attribution"
    } else {
        "analysis_cash_attribution"
    };
    let trades = if legacy {
        "trade_statistics"
    } else {
        "analysis_trade_statistics"
    };
    let definitions = manifest["metric_definitions"].as_object()?;
    let mut values = Map::new();
    for (namespace, allowed) in [("metrics", METRICS), (cash, CASH), (trades, TRADES)] {
        let section = manifest[namespace].as_object()?;
        let mut names: Vec<_> = allowed.split_ascii_whitespace().collect();
        if !legacy && namespace == "metrics" {
            names.extend([
                "downside_risk_mar_configured",
                "annualized_downside_risk_mar_configured",
                "sortino_mar_configured",
            ]);
        }
        let extras = [
            "source_funding_pnl_total",
            "account_dividend_net_income_total",
        ];
        if namespace == cash && extras.iter().any(|key| section.contains_key(*key)) {
            names.extend(extras);
        }
        if section.values().filter(|item| item.is_object()).count() != names.len() {
            return None;
        }
        for name in names {
            let key = format!("{namespace}.{name}");
            let value = section.get(name)?;
            let definition = definitions.get(&key)?;
            if !valid_metric(value)
                || definition.as_object()?.len() != 9
                || !DEFINITION
                    .split_ascii_whitespace()
                    .all(|key| nonempty(&definition[key]))
                || definition["sample_count"].as_u64().is_none()
                || !definition["source_roles"].as_array()?.iter().all(nonempty)
            {
                return None;
            }
            values.insert(key, value.clone());
        }
    }
    if definitions.len() != values.len() {
        return None;
    }
    if !analysis {
        let identities = manifest["identities"].as_array()?;
        if manifest["start_time_ms"].as_i64()? > manifest["end_time_ms"].as_i64()?
            || manifest["observation_count"].as_u64()? == 0
            || identities.is_empty()
            || identities.iter().any(|identity| {
                !keys(identity, IDENTITIES)
                    || !identity
                        .as_object()
                        .is_some_and(|item| item.values().all(nonempty))
            })
        {
            return None;
        }
    }
    let mut output = json!({
        "schema_version":"composition_metric_export.v1",
        "surface":"ai-readable",
        "run_id":manifest["run_id"],
        "source_schema_version":manifest["schema_version"],
        "manifest_content_hash":hash,
        "metric_contract_version":version,
        "metric_values":values,
        "metric_definitions":definitions,
        "interpretation":{
            "authority":"verified_committed_composition_manifest",
            "nulls":"Unavailable values retain their saved reasons; never zero-filled.",
            "scope":"Local structured research data; no external AI request or financial recalculation.",
        },
    });
    let mut effective = manifest["effective_window"].clone();
    if legacy {
        effective = json!({});
        copy(
            manifest,
            &mut effective,
            "start_time_ms end_time_ms observation_count aligned_period",
        )?;
    } else {
        copy(manifest, &mut output, "execution_mode requested_window calculation boundary_trade_policy initial_allocation_fee_policy")?;
        for key in "interval_boundary analysis_metric_namespaces excluded_first_row_rebalance_fee period_ledger_contract aligned_period observation_count".split_ascii_whitespace() {
            if let Some(value) = manifest.get(key) {
                output[key] = value.clone();
            }
        }
        if manifest.get("benchmark").is_some()
            || manifest.get("benchmark_contract_version").is_some()
        {
            output["benchmark_contract_version"] = manifest["benchmark_contract_version"].clone();
            output["benchmark"] = benchmark(manifest)?;
        }
    }
    output["effective_window"] = effective;
    copy(
        manifest,
        &mut output,
        if analysis {
            "parent normalization return_interval_count"
        } else {
            "identities config weights_bps source_currencies"
        },
    )?;
    (public_strings(&output) && fits_ascii_json(&output, 256 * 1024)).then_some(output)
}

fn has(fields: &str, key: &str) -> bool {
    fields.split_ascii_whitespace().any(|field| field == key)
}

fn keys(value: &Value, required: &str) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.len() == required.split_ascii_whitespace().count()
            && fields.keys().all(|key| has(required, key))
    })
}

fn nonempty(value: &Value) -> bool {
    value.as_str().is_some_and(|value| !value.is_empty())
}

fn valid_metric(value: &Value) -> bool {
    keys(value, "value unavailable_reason")
        && if value["value"].is_null() {
            nonempty(&value["unavailable_reason"])
        } else {
            value["value"].as_f64().is_some_and(f64::is_finite)
                && value["unavailable_reason"].is_null()
        }
}

fn copy(source: &Value, target: &mut Value, keys: &str) -> Option<()> {
    for key in keys.split_ascii_whitespace() {
        target[key] = source.get(key)?.clone();
    }
    Some(())
}

fn public_strings(value: &Value) -> bool {
    static PATH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?:[A-Za-z]:[\\/]|\\\\|file://|(?:^|\s)/(?:[^\s/]+/))").unwrap()
    });
    match value {
        Value::String(value) => !PATH.is_match(value),
        Value::Object(value) => value
            .iter()
            .all(|(key, value)| !PATH.is_match(key) && public_strings(value)),
        Value::Array(value) => value.iter().all(public_strings),
        _ => true,
    }
}

fn benchmark(manifest: &Value) -> Option<Value> {
    const CONTRACT: &str = "composition_benchmark_comparison.v1";
    const PUBLIC: &str = "selection comparison legacy_slot_applicability";
    const PRIVATE: &str = "consumed_hashes receipt registry_control test_flag";
    const CONTEXT: &str = "availability_policy calendar_id label provenance_kind valuation_currency";
    let value = &manifest["benchmark"];
    if manifest["benchmark_contract_version"] != CONTRACT
        || value
            .as_object()?
            .iter()
            .any(|(key, value)| {
                if has(CONTEXT, key) {
                    !nonempty(value)
                } else {
                    !has(PUBLIC, key) && !has(PRIVATE, key)
                }
            })
    {
        return None;
    }
    let selection = value.get("selection")?;
    let path_free = |value: &Value| {
        value
            .as_str()
            .is_some_and(|s| !s.is_empty() && s.chars().count() <= 512 && !s.contains(['/', '\\']))
    };
    let hash = |value: &Value, prefix: &str| {
        value
            .as_str()
            .and_then(|s| s.strip_prefix(prefix))
            .is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            })
    };
    match selection["kind"].as_str()? {
        "saved_strategy_nav" if keys(selection, "kind identity") => {
            let identity = &selection["identity"];
            if !keys(identity, IDENTITIES)
                || !path_free(&identity["run_id"])
                || !path_free(&identity["candidate_id"])
                || !["result_hash", "parameter_hash"]
                    .iter()
                    .all(|key| hash(&identity[key], "sha256:") || hash(&identity[key], ""))
                || !hash(&identity["data_version"], "mdbv3-sha256-")
            {
                return None;
            }
        }
        "passive_total_return_price"
            if keys(selection, "kind benchmark_id attestation_content_hash")
                && path_free(&selection["benchmark_id"])
                && hash(&selection["attestation_content_hash"], "sha256:") => {}
        _ => return None,
    }
    let comparison = value.get("comparison")?;
    let counts = "n_portfolio_intervals n_paired_intervals n_dropped_intervals paired_elapsed_ms";
    let fields = "schema_version namespace precision_policy paired_contiguous complete_window_coverage metrics metric_definitions sample_counts";
    if comparison["schema_version"] != CONTRACT
        || comparison
            .as_object()?
            .keys()
            .any(|key| !has(fields, key) && !has(counts, key))
        || !counts
            .split_ascii_whitespace()
            .all(|key| comparison[key].as_u64().is_some())
        || !["paired_contiguous", "complete_window_coverage"]
            .iter()
            .all(|key| comparison[key].is_boolean())
        || comparison.get("namespace").is_some_and(|value| {
            !matches!(
                value.as_str(),
                Some("benchmark_passive" | "benchmark_strategy")
            )
        })
        || comparison
            .get("precision_policy")
            .is_some_and(|value| !nonempty(value))
    {
        return None;
    }
    let metrics = comparison["metrics"].as_object()?;
    let definitions = comparison["metric_definitions"].as_object()?;
    let samples = comparison["sample_counts"].as_object()?;
    if metrics.is_empty() || metrics.len() != definitions.len() || metrics.len() != samples.len() {
        return None;
    }
    let allowed = "total_return cagr excess_return sharpe_annualized beta alpha_period correlation
        tracking_error_period information_ratio_period information_ratio_annualized";
    for (key, value) in metrics {
        let allowed_key = has(allowed, key)
            || ["benchmark_passive.", "benchmark_strategy."]
                .iter()
                .any(|prefix| {
                    key.strip_prefix(prefix)
                        .and_then(|key| key.strip_suffix(".v1"))
                        .is_some_and(|key| has(allowed, key))
                });
        let definition = definitions.get(key)?.as_object()?;
        if !allowed_key
            || !valid_metric(value)
            || samples.get(key)?.as_u64().is_none()
            || !definition.contains_key("unit")
            || definition.iter().any(|(key, value)| match key.as_str() {
                "sample_count" => value.as_u64().is_none(),
                "source_roles" => !value.as_array().is_some_and(|roles| {
                    roles.iter().all(|role| {
                        role.as_str()
                            .is_some_and(|role| !role.is_empty() && !role.contains(['/', '\\']))
                    })
                }),
                key => !has(DEFINITION, key) || !nonempty(value),
            })
        {
            return None;
        }
    }
    let applicability = value.get("legacy_slot_applicability")?;
    static SLOT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^metrics\.[A-Za-z0-9_]+$").unwrap());
    static VERSIONED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^benchmark_(?:passive|strategy)\.[A-Za-z0-9_]+\.v[0-9]+$").unwrap()
    });
    static PATH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^benchmark\.(?:comparison\.)?metrics\.[A-Za-z0-9_]+$").unwrap()
    });
    for (key, value) in applicability.as_object()? {
        if !SLOT.is_match(key) {
            return None;
        }
        if keys(value, "applicable versioned_metric") {
            if !value["applicable"].is_boolean()
                || !VERSIONED.is_match(value["versioned_metric"].as_str()?)
            {
                return None;
            }
        } else if !keys(value, "applicability value_path formula_id")
            || !matches!(
                value["applicability"].as_str(),
                Some("benchmark_value_in_versioned_namespace" | "strategy_comparator_not_passive")
            )
            || !["value_path", "formula_id"].iter().all(|key| {
                value[key].is_null()
                    || value[key]
                        .as_str()
                        .is_some_and(|s| PATH.is_match(s) || VERSIONED.is_match(s))
            })
        {
            return None;
        }
    }
    Some(
        json!({"selection":selection,"comparison":comparison,"legacy_slot_applicability":applicability}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn export_reorders_projection_and_preserves_saved_metric_order() {
        let mut manifest = json!({
            "schema_version":COMPOSITION,
            "run_id":"run",
            "metric_contract_version":"composition_metrics.v2",
            "identities":[{"candidate_id":"candidate","run_id":"source","result_hash":"result",
                "parameter_hash":"params","data_version":"version"}],
            "config":{"schema_version":"strategy_composition.v1"},
            "weights_bps":[10000], "source_currencies":["USD"],
            "start_time_ms":1, "end_time_ms":2, "observation_count":2, "aligned_period": {},
            "metric_definitions": {},
        });
        for (namespace, names) in [("metrics", METRICS), ("cash_attribution", CASH), ("trade_statistics", TRADES)] {
            manifest[namespace] = json!({});
            for metric in names.split_ascii_whitespace() {
                manifest[namespace][metric] = json!({"value":1e-8,"unavailable_reason":null});
                let mut definition = Map::new();
                for key in DEFINITION.split_ascii_whitespace() {
                    definition.insert(key.into(), json!("verified"));
                }
                definition.insert("sample_count".into(), json!(1));
                definition.insert("source_roles".into(), json!(["role"]));
                manifest["metric_definitions"][format!("{namespace}.{metric}")] = Value::Object(definition);
            }
        }
        let raw = serde_json::to_vec(&manifest).unwrap();
        let output = ordered_export(&manifest, &raw, "sha256:fixture").unwrap();
        assert!(output.starts_with(r#"{"schema_version":"composition_metric_export.v1","surface":"export","run_id":"run","#));
        assert!(output.contains(r#""metric_values":{"metrics.total_return":{"unavailable_reason":null,"value":1e-08},"metrics.cagr":"#));
        manifest["metrics"]["total_return"]["unavailable_reason"] = json!("contradiction");
        assert!(ordered_export(&manifest, &raw, "sha256:fixture").is_none());
    }
}

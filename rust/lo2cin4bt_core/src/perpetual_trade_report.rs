//! Pure report projection over caller-verified saved cycles. No IO or execution.
use serde::{Deserialize, Serialize};
#[path = "perpetual_trade_percentage.rs"]
mod percentage;
pub(crate) use percentage::percentage_acf;

pub(crate) fn verified_percentage_cycles(input:&TradeReportInput,e:&serde_json::Value)->Result<serde_json::Value,String> {
    percentage::verified_cycles(input,e).map_err(str::to_owned)
}

pub(crate) fn summarize_percentages(values: &[f64]) -> serde_json::Value {
    percentage::summarize(values)
}

pub const MAX_REPORT_CYCLES: usize = 20_000;
pub const MAX_PNL_BINS: usize = 20;
pub const MAX_LORENZ_INTERVALS: usize = 200;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SavedCycle {
    pub completed: bool,
    pub net_realized_atoms: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedTradeSummary {
    pub completed_count: u64,
    pub winning_count: u64,
    pub completed_net_realized_atoms: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TradeReportInput {
    #[serde(default)]
    pub percentage_evidence: Option<serde_json::Value>,
    pub run_id: String,
    pub candidate_id: String,
    pub source_hash: String,
    pub currency: String,
    pub money_scale: u32,
    pub expected_summary: ExpectedTradeSummary,
    /// None means a formal cycle projection was not generated, not zero trades.
    pub cycles: Option<Vec<SavedCycle>>,
}

#[derive(Debug, Serialize)]
pub struct PnlBin {
    pub lower_atoms: String,
    pub upper_atoms: String,
    pub count: u64,
}

#[derive(Debug, Serialize)]
pub struct ExactMean {
    pub atoms_numerator: String,
    pub completed_cycle_denominator: u64,
}

#[derive(Debug, Serialize)]
pub struct TradeStatistics {
    pub completed_count: u64,
    pub open_count: u64,
    pub winning_count: u64,
    pub losing_count: u64,
    pub breakeven_count: u64,
    pub completed_net_realized_atoms: String,
    pub positive_net_realized_atoms: String,
    /// Signed negative sum; profit factor uses its absolute magnitude.
    pub negative_net_realized_atoms: String,
    pub mean_pnl: Option<ExactMean>,
    pub profit_factor: Option<f64>,
    pub profit_factor_reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct PositiveConcentration {
    pub population: &'static str,
    pub positive_cycle_count: u64,
    pub selected_cycle_count: u64,
    pub selected_positive_atoms: String,
    pub all_positive_atoms: String,
    pub fraction: f64,
}

#[derive(Debug, Serialize)]
pub struct LorenzPoint {
    pub positive_cycle_index: usize,
    pub cycle_fraction: f64,
    pub profit_fraction: f64,
}

#[derive(Debug, Serialize)]
pub struct PositiveLorenz {
    pub population: &'static str,
    pub positive_cycle_count: u64,
    pub all_positive_atoms: String,
    pub display_points: Vec<LorenzPoint>,
}

#[derive(Debug, Serialize)]
pub struct TradeReport {
    pub streaks: serde_json::Value,
    pub cycle_metrics: serde_json::Value,
    pub percentage_analysis: serde_json::Value,
    pub schema_version: &'static str,
    pub run_id: String,
    pub candidate_id: String,
    pub source_hash: String,
    pub scope: &'static str,
    pub currency: String,
    pub money_scale: u32,
    pub available: bool,
    pub reason: Option<&'static str>,
    pub capability_status: &'static str,
    pub statistics: Option<TradeStatistics>,
    pub histogram_basis: &'static str,
    pub histogram: Vec<PnlBin>,
    pub positive_top_20_percent: Option<PositiveConcentration>,
    pub concentration_reason: Option<&'static str>,
    pub cycle_row_count: Option<usize>,
    pub positive_lorenz: Option<PositiveLorenz>,
    pub positive_gini: Option<f64>,
    pub positive_lorenz_reason: Option<&'static str>,
}

fn identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
}

fn cycle_metrics(count: Option<u64>, winning: Option<u64>, percentage: &serde_json::Value) -> serde_json::Value {
    use serde_json::json;
    let reason = match count { None => Some("not_generated"), Some(0) => Some("no_completed_cycles"), _ => None };
    let mean_reason = reason.or_else(|| if percentage["available"] == true {
        None
    } else { Some(percentage["reason"].as_str().unwrap_or("percentage_evidence_unavailable")) });
    json!({
        "population":"all_completed_native_cycles_excluding_open_cycles",
        "sample_count":count,
        "completed_cycle_win_fraction":{
            "value":count.filter(|n|*n>0).map(|n|winning.unwrap_or(0) as f64/n as f64),
            "reason":reason,"winning_count":winning,"denominator":count,
            "definition":"winning_completed_count_over_all_completed_count.v1","unit":"fraction"},
        "mean_net_cycle_return_fraction":{
            "value":if mean_reason.is_none() {percentage["mean_net_fraction"].clone()} else {serde_json::Value::Null},
            "reason":mean_reason,"denominator":count,
            "definition":"arithmetic_mean_of_cycle_net_including_fees_funding_over_total_opening_notional.v1","unit":"fraction"}
    })
}

#[cfg(test)]
mod cycle_metric_tests {
    use super::*;
    #[test]
    fn m_four_completed_cycles_include_breakeven_exclude_open() {
        // Closed returns +10%, -5%, 0%, +15% on equal 100 notional: mean 5%, win 2/4.
        let hash=format!("sha256:{}","a".repeat(64));
        let mut cycles=Vec::new();let mut saved=Vec::new();let mut fills=Vec::new();
        for (i,net) in [10,-5,0,15,999].iter().enumerate() {
            let completed=i<4;let id=i.to_string();
            saved.push(serde_json::json!({"completed":completed,"net_realized_atoms":net.to_string()}));
            cycles.push(serde_json::json!({"cycle_id":id,"side":"long","completed":completed,"opened_quantity_atoms":"1","closed_quantity_atoms":if completed {"1"}else{"0"},"net_realized_atoms":net.to_string(),"exit_time_ns":i.to_string()}));
            fills.push(serde_json::json!({"fill_id":format!("open{i}"),"side":"buy","quantity_atoms":"1","price_atoms":"100","open_cycle_id":id,"close_cycle_id":null,"receipt":{"event_id":format!("open{i}"),"opened_quantity":1,"closed_quantity":0}}));
            if completed {fills.push(serde_json::json!({"fill_id":format!("close{i}"),"side":"sell","quantity_atoms":"1","price_atoms":"100","open_cycle_id":null,"close_cycle_id":id,"receipt":{"event_id":format!("close{i}"),"opened_quantity":0,"closed_quantity":1}}));}
        }
        let input:TradeReportInput=serde_json::from_value(serde_json::json!({"run_id":"fixture","candidate_id":"four_closed_one_open","source_hash":hash,"currency":"USDT","money_scale":0,"cycles":saved,"expected_summary":{"completed_count":4,"winning_count":2,"completed_net_realized_atoms":"20"},"percentage_evidence":{"source_hashes":{"cycles":hash,"fills":hash,"journal":hash},"scales":{"money_scale":0,"price_scale":0,"quantity_scale":0,"money_increment":1,"price_increment":1,"quantity_increment":1},"cycles":cycles,"fill_row_count":fills.len(),"fills":fills}})).unwrap();
        let output=project_perpetual_trade_report(input).unwrap();
        assert_eq!(output.statistics.as_ref().unwrap().open_count,1);
        let p=output.percentage_analysis;let v=output.cycle_metrics;
        assert_eq!(v["completed_cycle_win_fraction"]["value"],0.5);
        assert!((v["mean_net_cycle_return_fraction"]["value"].as_f64().unwrap()-0.05).abs()<1e-12);
        let missing=cycle_metrics(Some(4),Some(2),&serde_json::json!({"available":false,"reason":"opening_evidence_not_generated"}));
        assert!(missing["mean_net_cycle_return_fraction"]["value"].is_null());
        assert_eq!(missing["mean_net_cycle_return_fraction"]["reason"],"opening_evidence_not_generated");
        let empty=cycle_metrics(Some(0),Some(0),&p);
        assert!(empty["completed_cycle_win_fraction"]["value"].is_null());
        assert!(empty["mean_net_cycle_return_fraction"]["value"].is_null());
    }
}

fn exact_integer(value: &str) -> Result<i128, String> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || digits.len() > 39 || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return Err("atoms must be an exact decimal integer string".into());
    }
    value.parse::<i128>().map_err(|_| "atoms overflow".into())
}

pub fn project_perpetual_trade_report(input: TradeReportInput) -> Result<TradeReport, String> {
    let streaks = project_streaks(&input, input.percentage_evidence.as_ref(), false);
    let percentage_analysis = percentage::project(&input);
    let hash = input
        .source_hash
        .strip_prefix("sha256:")
        .unwrap_or(&input.source_hash);
    if !identity(&input.run_id)
        || input.candidate_id.is_empty()
        || input.candidate_id.len() > 65_536
        || input.candidate_id.chars().any(char::is_control)
        || hash.len() != 64
        || !hash.bytes().all(|c| c.is_ascii_hexdigit())
        || input.money_scale > 18
        || input.currency.is_empty()
        || input.currency.len() > 16
        || !input
            .currency
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
    {
        return Err("invalid report identity, source hash, currency or money scale".into());
    }
    let mut report = TradeReport {
        streaks,
        cycle_metrics: cycle_metrics(None, None, &percentage_analysis),
        percentage_analysis,
        schema_version: "perpetual_trade_report.v1",
        run_id: input.run_id,
        candidate_id: input.candidate_id,
        source_hash: input.source_hash,
        scope: "candidate",
        currency: input.currency,
        money_scale: input.money_scale,
        available: false,
        reason: None,
        capability_status: "unavailable",
        statistics: None,
        histogram_basis: "net_realized_currency_amount",
        histogram: vec![],
        positive_top_20_percent: None,
        concentration_reason: None,
        cycle_row_count: input.cycles.as_ref().map(Vec::len),
        positive_lorenz: None,
        positive_gini: None,
        positive_lorenz_reason: None,
    };
    let Some(cycles) = input.cycles else {
        report.reason = Some("not_generated");
        report.positive_lorenz_reason = report.reason;
        return Ok(report);
    };
    if cycles.len() > MAX_REPORT_CYCLES {
        report.reason = Some("cycle_budget_exceeded");
        for key in ["completed_cycle_win_fraction", "mean_net_cycle_return_fraction"] {
            report.cycle_metrics[key]["reason"] = serde_json::json!("cycle_budget_exceeded");
        }
        report.positive_lorenz_reason = report.reason;
        return Ok(report);
    }
    let mut completed = Vec::new();
    let (mut open, mut winning, mut losing, mut zero) = (0u64, 0u64, 0u64, 0u64);
    let (mut net, mut positive, mut negative) = (0i128, 0i128, 0i128);
    let mut positives = Vec::new();
    for cycle in cycles {
        let atoms = i64::try_from(exact_integer(&cycle.net_realized_atoms)?)
            .map_err(|_| "cycle atoms exceed i64")? as i128;
        if !cycle.completed {
            open = open.checked_add(1).ok_or("count overflow")?;
            continue;
        }
        net = net.checked_add(atoms).ok_or("net sum overflow")?;
        if atoms > 0 {
            winning += 1;
            positive = positive.checked_add(atoms).ok_or("positive sum overflow")?;
            positives.push(atoms);
        } else if atoms < 0 {
            losing += 1;
            negative = negative.checked_add(atoms).ok_or("negative sum overflow")?;
        } else {
            zero += 1;
        }
        completed.push(atoms);
    }
    let count = completed.len() as u64;
    if count != input.expected_summary.completed_count
        || winning != input.expected_summary.winning_count
        || net != exact_integer(&input.expected_summary.completed_net_realized_atoms)?
    {
        return Err("saved completed/winning/net summary mismatch".into());
    }
    report.available = true;
    report.capability_status = if count == 0 {
        "no_completed_cycles"
    } else if zero == count {
        "all_zero"
    } else if winning == count {
        "all_winning"
    } else if losing == count {
        "all_losing"
    } else {
        "mixed"
    };
    let loss = negative
        .checked_abs()
        .ok_or("negative magnitude overflow")?;
    report.cycle_metrics = cycle_metrics(Some(count), Some(winning), &report.percentage_analysis);
    report.statistics = Some(TradeStatistics {
        completed_count: count,
        open_count: open,
        winning_count: winning,
        losing_count: losing,
        breakeven_count: zero,
        completed_net_realized_atoms: net.to_string(),
        positive_net_realized_atoms: positive.to_string(),
        negative_net_realized_atoms: negative.to_string(),
        mean_pnl: (count > 0).then(|| ExactMean {
            atoms_numerator: net.to_string(),
            completed_cycle_denominator: count,
        }),
        profit_factor: (loss != 0).then(|| positive as f64 / loss as f64),
        profit_factor_reason: if loss == 0 {
            Some(if count == 0 {
                "no_completed_cycles"
            } else {
                "no_losing_pnl"
            })
        } else {
            None
        },
    });
    if let (Some(&min), Some(&max)) = (completed.iter().min(), completed.iter().max()) {
        let range = max
            .checked_sub(min)
            .and_then(|n| n.checked_add(1))
            .ok_or("bin range overflow")?;
        let width = range
            .checked_add(MAX_PNL_BINS as i128 - 1)
            .ok_or("bin width overflow")?
            / MAX_PNL_BINS as i128;
        let bins = ((range - 1) / width + 1) as usize;
        let mut counts = vec![0u64; bins];
        for atoms in completed {
            let index = ((atoms - min) / width) as usize;
            counts[index] = counts[index].checked_add(1).ok_or("bin count overflow")?;
        }
        for (index, count) in counts.into_iter().enumerate() {
            let lower = (index as i128)
                .checked_mul(width)
                .and_then(|n| min.checked_add(n))
                .ok_or("bin edge overflow")?;
            let upper = lower
                .checked_add(width - 1)
                .ok_or("bin edge overflow")?
                .min(max);
            report.histogram.push(PnlBin {
                lower_atoms: lower.to_string(),
                upper_atoms: upper.to_string(),
                count,
            });
        }
    }
    if positive > 0 {
        positives.sort_unstable();
        let top_count = positives.len().div_ceil(5);
        let top = positives.iter().rev().take(top_count).try_fold(0i128, |sum, n| {
            sum.checked_add(*n).ok_or("top sum overflow")
        })?;
        report.positive_top_20_percent = Some(PositiveConcentration {
            population: "positive_completed_cycles_top_ceil_20_percent",
            positive_cycle_count: winning,
            selected_cycle_count: top_count as u64,
            selected_positive_atoms: top.to_string(),
            all_positive_atoms: positive.to_string(),
            fraction: top as f64 / positive as f64,
        });
        // Prefix sums and doubled trapezoid area use every positive completed
        // cycle in exact atoms. Sampling below never enters the Gini formula.
        let intervals = positives.len().min(MAX_LORENZ_INTERVALS);
        let selected: Vec<usize> = (1..=intervals).map(|i| i * positives.len() / intervals).collect();
        let mut points = vec![LorenzPoint { positive_cycle_index: 0, cycle_fraction: 0.0, profit_fraction: 0.0 }];
        let (mut cumulative, mut doubled_area_numerator) = (0i128, 0i128);
        for (index, atoms) in positives.iter().enumerate() {
            let prior = cumulative;
            cumulative = cumulative.checked_add(*atoms).ok_or("Lorenz sum overflow")?;
            doubled_area_numerator = doubled_area_numerator.checked_add(prior)
                .and_then(|sum| sum.checked_add(cumulative)).ok_or("Lorenz area overflow")?;
            let rank = index + 1;
            if selected.binary_search(&rank).is_ok() {
                points.push(LorenzPoint { positive_cycle_index: rank,
                    cycle_fraction: rank as f64 / winning as f64,
                    profit_fraction: cumulative as f64 / positive as f64 });
            }
        }
        report.positive_gini = Some((1.0 - doubled_area_numerator as f64 / (winning as f64 * positive as f64)).clamp(0.0, 1.0));
        report.positive_lorenz = Some(PositiveLorenz {
            population: "positive_completed_cycles_ascending_net_realized_atoms",
            positive_cycle_count: winning, all_positive_atoms: positive.to_string(), display_points: points,
        });
    } else {
        report.concentration_reason = Some("no_positive_pnl");
        report.positive_lorenz_reason = Some("no_positive_pnl");
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentage_evidence_is_optional_and_missing_is_explicit() {
        let wire = serde_json::to_value(project_perpetual_trade_report(fixture(&[(true,"1")],1,1,"1")).unwrap()).unwrap();
        assert_eq!(wire["percentage_analysis"]["available"], false);
        assert_eq!(wire["percentage_analysis"]["reason"], "opening_evidence_not_generated");
    }
    use crate::engine_service::{
        handle_engine_service_request, EngineServiceRequest, EngineServiceStatus,
    };

    fn fixture(values: &[(bool, &str)], closed: u64, wins: u64, net: &str) -> TradeReportInput {
        TradeReportInput {
            percentage_evidence: None,
            run_id: "run-generic".into(),
            candidate_id: "arbitrary:matrix:candidate".into(),
            source_hash: format!("sha256:{}", "a".repeat(64)),
            currency: "USDT".into(),
            money_scale: 8,
            expected_summary: ExpectedTradeSummary {
                completed_count: closed,
                winning_count: wins,
                completed_net_realized_atoms: net.into(),
            },
            cycles: Some(
                values
                    .iter()
                    .map(|(completed, n)| SavedCycle {
                        completed: *completed,
                        net_realized_atoms: (*n).into(),
                    })
                    .collect(),
            ),
        }
    }

    #[test]
    fn positive_lorenz_uses_all_completed_winners_and_exact_area() {
        let report = project_perpetual_trade_report(fixture(
            &[(true,"1"),(true,"3"),(true,"6"),(true,"-2"),(true,"0"),(false,"999")],5,3,"8"
        )).unwrap();
        let wire = serde_json::to_value(report).unwrap();
        assert_eq!(wire["cycle_row_count"],6);
        assert_eq!(wire["statistics"]["losing_count"],1);
        assert_eq!(wire["statistics"]["breakeven_count"],1);
        assert_eq!(wire["positive_top_20_percent"]["selected_positive_atoms"],"6");
        assert!((wire["positive_gini"].as_f64().unwrap() - 1.0/3.0).abs()<1e-12);
        let points=wire["positive_lorenz"]["display_points"].as_array().unwrap();
        assert_eq!(points.len(),4);
        assert_eq!(points[0],serde_json::json!({"positive_cycle_index":0,"cycle_fraction":0.0,"profit_fraction":0.0}));
        assert_eq!(points[1]["profit_fraction"],0.1);
        assert_eq!(points[2]["profit_fraction"],0.4);
        assert_eq!(points[3]["profit_fraction"],1.0);
        let equal=project_perpetual_trade_report(fixture(&[(true,"2"),(true,"2")],2,2,"4")).unwrap();
        assert_eq!(serde_json::to_value(equal).unwrap()["positive_gini"],0.0);
        let losing=project_perpetual_trade_report(fixture(&[(true,"-2"),(true,"0")],2,0,"-2")).unwrap();
        let wire=serde_json::to_value(losing).unwrap();
        assert!(wire["positive_lorenz"].is_null());
        assert!(wire["positive_gini"].is_null());
        assert_eq!(wire["positive_lorenz_reason"],"no_positive_pnl");
        // Full population exceeds the chart cap; Gini uses every exact prefix sum.
        let values:Vec<_>=(1..=1000).map(|n|(true,n.to_string())).collect();
        let borrowed:Vec<_>=values.iter().map(|(done,n)|(*done,n.as_str())).collect();
        let large=serde_json::to_value(project_perpetual_trade_report(fixture(&borrowed,1000,1000,"500500")).unwrap()).unwrap();
        assert!(large["positive_lorenz"]["display_points"].as_array().unwrap().len()<=201);
        assert!((large["positive_gini"].as_f64().unwrap()-999.0/3000.0).abs()<1e-12);
    }

    #[test]
    fn exact_closed_denominator_and_amount_bins() {
        let report = project_perpetual_trade_report(fixture(
            &[
                (true, "9007199254740993"),
                (true, "-4"),
                (true, "0"),
                (false, "999"),
            ],
            3,
            1,
            "9007199254740989",
        ))
        .unwrap();
        let stats = report.statistics.unwrap();
        assert_eq!(
            (
                stats.completed_count,
                stats.open_count,
                stats.winning_count,
                stats.losing_count,
                stats.breakeven_count
            ),
            (3, 1, 1, 1, 1)
        );
        assert_eq!(stats.completed_net_realized_atoms, "9007199254740989");
        assert_eq!(stats.negative_net_realized_atoms, "-4");
        assert_eq!(stats.mean_pnl.unwrap().completed_cycle_denominator, 3);
        assert!(report.histogram.len() <= 20);
        assert_eq!(report.histogram.iter().map(|b| b.count).sum::<u64>(), 3);
        assert_eq!(
            report
                .positive_top_20_percent
                .unwrap()
                .selected_positive_atoms,
            "9007199254740993"
        );
    }

    #[test]
    fn zero_all_winning_and_all_losing_capabilities() {
        for (values, count, wins, net, status, factor) in [
            (vec![], 0, 0, "0", "no_completed_cycles", None),
            (vec![(true, "0")], 1, 0, "0", "all_zero", None),
            (
                vec![(true, "10"), (true, "20")],
                2,
                2,
                "30",
                "all_winning",
                None,
            ),
            (vec![(true, "-3")], 1, 0, "-3", "all_losing", Some(0.0)),
        ] {
            let report =
                project_perpetual_trade_report(fixture(&values, count, wins, net)).unwrap();
            assert_eq!(report.capability_status, status);
            let stats = report.statistics.unwrap();
            assert_eq!(stats.profit_factor, factor);
            assert_eq!(stats.profit_factor_reason.is_some(), factor.is_none());
        }
    }

    #[test]
    fn identity_exact_values_and_expected_summary_fail_closed() {
        let input = fixture(&[(true, "10")], 1, 1, "10");
        let mut unicode = input.clone();
        unicode.candidate_id = format!("任意 CONFIG / matrix = {}", "長候選".repeat(1000));
        let expected_id = unicode.candidate_id.clone();
        assert_eq!(
            project_perpetual_trade_report(unicode)
                .unwrap()
                .candidate_id,
            expected_id
        );
        let mut oversized = input.clone();
        oversized.candidate_id = "x".repeat(65_537);
        assert!(project_perpetual_trade_report(oversized).is_err());
        for key in 0..7 {
            let mut bad = input.clone();
            match key {
                0 => bad.candidate_id.clear(),
                1 => bad.source_hash = "not-a-hash".into(),
                2 => bad.money_scale = 19,
                3 => bad.cycles.as_mut().unwrap()[0].net_realized_atoms = "1.5".into(),
                4 => bad.expected_summary.completed_count = 2,
                5 => bad.expected_summary.winning_count = 0,
                _ => bad.expected_summary.completed_net_realized_atoms = "11".into(),
            }
            assert!(project_perpetual_trade_report(bad).is_err());
        }
    }

    #[test]
    fn operation_wire_capability_and_unavailable_budget() {
        let input = fixture(&[(true, "10"), (true, "-4")], 2, 1, "6");
        let wire = serde_json::json!({"protocol_version":"engine_service.v1","request_id":"report-fixture","command":"execute","operation":"perpetual_trade_report","payload":input});
        let response = handle_engine_service_request(
            serde_json::from_value::<EngineServiceRequest>(wire).unwrap(),
        );
        assert_eq!(response.status, EngineServiceStatus::Ok);
        assert_eq!(response.result.unwrap()["statistics"]["profit_factor"], 2.5);
        let request = serde_json::json!({"protocol_version":"engine_service.v1","request_id":"caps","command":"capabilities"});
        let response = handle_engine_service_request(serde_json::from_value(request).unwrap());
        assert!(response.result.unwrap()["operations"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("perpetual_trade_report")));
        let mut missing = fixture(&[], 0, 0, "0");
        missing.cycles = None;
        assert_eq!(
            project_perpetual_trade_report(missing).unwrap().reason,
            Some("not_generated")
        );
        let mut large = fixture(&[], 0, 0, "0");
        large.cycles = Some(vec![
            SavedCycle {
                completed: false,
                net_realized_atoms: "0".into()
            };
            MAX_REPORT_CYCLES + 1
        ]);
        assert_eq!(
            project_perpetual_trade_report(large).unwrap().reason,
            Some("cycle_budget_exceeded")
        );
    }
}

/// Verify the same close chronology for all account statistics.
type VerifiedCloseOrder = (Vec<(usize,i128)>, &'static str);

pub(crate) fn verified_close_order(input: &TradeReportInput, evidence: Option<&serde_json::Value>, cash: bool) -> Result<VerifiedCloseOrder, &'static str> {
    let count=input.expected_summary.completed_count;
    let saved=input.cycles.as_ref().ok_or("cycles_not_generated")?;
    if saved.len()>MAX_REPORT_CYCLES {return Err("cycle_budget_exceeded");}
    if count==0 {return Ok((Vec::new(),"no_completed_cycles"));}
    let e=evidence.ok_or("chronology_evidence_not_generated")?;
    let hash=e["source_hashes"]["cycles"].as_str().ok_or("chronology_source_hash_missing")?;
    if hash.trim_start_matches("sha256:")!=input.source_hash.trim_start_matches("sha256:") {return Err("chronology_source_hash_mismatch");}
    let cycles=e["cycles"].as_array().ok_or("chronology_cycles_not_generated")?;
    if cycles.len()!=saved.len() {return Err("chronology_population_mismatch");}
    let mut closing_fills=std::collections::HashMap::new();
    if cash {
        let fills=e["fills"].as_array().ok_or("chronology_closing_fills_missing")?;
        if fills.len()>80_000 {return Err("chronology_fill_budget_exceeded");}
        for f in fills {
            let id=f["fill_id"].as_str().ok_or("chronology_closing_fill_identity_mismatch")?;
            if closing_fills.insert(id,f).is_some() {return Err("chronology_duplicate_fill_id");}
        }
    }
    let mut sequence=Vec::new();
    let mut identities=std::collections::HashSet::new();
    for (index,(cycle,s)) in cycles.iter().zip(saved).enumerate() {
        if cycle["completed"].as_bool()!=Some(s.completed) || cycle["net_realized_atoms"].as_str()!=Some(s.net_realized_atoms.as_str()) {return Err("chronology_cycle_net_mismatch");}
        if !s.completed {continue;}
        let id=cycle["cycle_id"].as_str().ok_or("chronology_cycle_id_missing")?;
        let instrument=cycle["instrument"].as_str().unwrap_or("");
        if !identities.insert((instrument,id)) {return Err("chronology_duplicate_cycle");}
        let time=cycle["exit_time_ns"].as_str().and_then(|v|v.parse::<i64>().ok()).ok_or("chronology_exit_time_missing")?;
        let net=i64::try_from(exact_integer(&s.net_realized_atoms).map_err(|_|"chronology_invalid_net_atoms")?).map_err(|_|"chronology_invalid_net_atoms")? as i128;
        let order=if cash {
            let fill_id=cycle["fill_id"].as_str().ok_or("chronology_closing_fill_missing")?;
            let f=*closing_fills.get(fill_id).ok_or("chronology_closing_fill_identity_mismatch")?;
            if f["instrument"]!=cycle["instrument"] || f["cycle_id"]!=cycle["cycle_id"]
                || f["event_time_ns"]!=cycle["exit_time_ns"] || f["position_quantity_atoms"]!="0" {return Err("chronology_closing_fill_mismatch");}
            Some(f["financial_order"].as_u64().ok_or("chronology_closing_order_unattested")?)
        } else { None }; // Current perpetual evidence does not attest a tie sequence.
        sequence.push((time,order,net,index));
    }
    if sequence.len() as u64!=count {return Err("chronology_completed_population_mismatch");}
    if sequence.iter().map(|r|r.2).sum::<i128>()!=exact_integer(&input.expected_summary.completed_net_realized_atoms).map_err(|_|"chronology_invalid_net_atoms")? {return Err("chronology_net_summary_mismatch");}
    sequence.sort_by_key(|r|(r.0,r.1));
    for pair in sequence.windows(2) {
        if pair[0].0==pair[1].0 && (pair[0].1.is_none() || pair[1].1.is_none() || pair[0].1==pair[1].1) {return Err("chronology_tie_order_unavailable");}
    }
    Ok((sequence.into_iter().map(|row|(row.3,row.2)).collect(),if cash {"native_exit_time_then_attested_closing_fill_financial_order"} else {"distinct_native_exit_times"}))
}

/// Exact native net outcomes in attested account close order, never file/ID order.
pub(crate) fn project_streaks(input: &TradeReportInput, evidence: Option<&serde_json::Value>, cash: bool) -> serde_json::Value {
    use serde_json::{Value, json};
    let count=input.expected_summary.completed_count;
    let calculate=|| -> Result<(u64,u64,&'static str), &'static str> {
        let (sequence,chronology)=verified_close_order(input,evidence,cash)?;
        let (mut wins,mut losses,mut max_wins,mut max_losses)=(0u64,0u64,0u64,0u64);
        for (_,net) in sequence {
            if net>0 {wins+=1;losses=0;} else if net<0 {losses+=1;wins=0;} else {wins=0;losses=0;}
            max_wins=max_wins.max(wins);max_losses=max_losses.max(losses);
        }
        Ok((max_wins,max_losses,chronology))
    };
    let mut result=json!({"method":"closed_cycle_net_realized_streaks.v1","sample_count":count,
        "population":"all_completed_native_cycles_excluding_open_cycles","unit":"completed_cycles",
        "definition":"sign_of_exact_net_realized_including_fees_funding_zero_breaks_both_streaks",
        "source_hash":input.source_hash,"source_hashes":evidence.map(|e|e["source_hashes"].clone()),
        "max_consecutive_wins":null,"max_consecutive_losses":null});
    match calculate() {
        Ok((wins,losses,chronology))=>{result["available"]=json!(true);result["reason"]=Value::Null;result["max_consecutive_wins"]=json!(wins);result["max_consecutive_losses"]=json!(losses);result["chronology"]=json!(chronology);}
        Err(reason)=>{result["available"]=json!(false);result["reason"]=json!(reason);}
    }
    result
}

#[cfg(test)]
mod restored_statistics_streak_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn restored_statistics_net_streaks_time_zero_open_and_tie() {
        let hash="a".repeat(64);
        let mut raw=vec![];let mut saved=vec![];
        // File order is deliberately unrelated to close order: win,win,zero,loss,loss.
        for (i,(time,net,completed)) in [(5,-2,true),(2,3,true),(3,0,true),(1,4,true),(4,-1,true),(9,99,false)].iter().enumerate() {
            raw.push(json!({"cycle_id":i.to_string(),"completed":completed,"net_realized_atoms":net.to_string(),"exit_time_ns":time.to_string()}));
            saved.push(SavedCycle{completed:*completed,net_realized_atoms:net.to_string()});
        }
        let input=TradeReportInput{percentage_evidence:None,run_id:"r".into(),candidate_id:"c".into(),source_hash:hash.clone(),currency:"USD".into(),money_scale:0,
            expected_summary:ExpectedTradeSummary{completed_count:5,winning_count:2,completed_net_realized_atoms:"4".into()},cycles:Some(saved)};
        let mut evidence=json!({"source_hashes":{"cycles":hash},"cycles":raw});
        let r=project_streaks(&input,Some(&evidence),false);
        assert_eq!(r["max_consecutive_wins"],2);assert_eq!(r["max_consecutive_losses"],2);
        evidence["cycles"][0]["exit_time_ns"]=json!("4");
        assert_eq!(project_streaks(&input,Some(&evidence),false)["reason"],"chronology_tie_order_unavailable");
        let mut fills=vec![];
        for (i,c) in evidence["cycles"].as_array_mut().unwrap().iter_mut().enumerate() {
            c["instrument"]=json!("X");c["fill_id"]=json!(format!("f{i}"));
            fills.push(json!({"fill_id":format!("f{i}"),"instrument":"X","cycle_id":i.to_string(),"event_time_ns":c["exit_time_ns"],"position_quantity_atoms":"0","financial_order":i+1}));
        }
        evidence["fills"]=json!(fills);
        let cash=project_streaks(&input,Some(&evidence),true);
        assert_eq!(cash["available"],true);assert_eq!(cash["max_consecutive_losses"],2);
    }
}

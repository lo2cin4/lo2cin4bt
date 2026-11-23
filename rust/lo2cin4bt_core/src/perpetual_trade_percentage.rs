//! Optional bounded analysis inside the existing report. No IO or execution.
use super::{MAX_REPORT_CYCLES, SavedCycle, TradeReportInput};
use crate::cash_quantity::{ScaleSpec, price_quantity_to_money};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const MAX_FILLS: usize = 80_000;
fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str, &'static str> {
    v.get(k)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or("evidence_field_missing")
}
fn atom(v: &Value, k: &str) -> Result<i64, &'static str> {
    let x = v.get(k).ok_or("evidence_field_missing")?;
    if let Some(s) = x.as_str() {
        s.parse().map_err(|_| "invalid_atoms")
    } else {
        x.as_i64().ok_or("invalid_atoms")
    }
}
fn array<'a>(v: &'a Value, k: &str) -> Result<&'a Vec<Value>, &'static str> {
    v.get(k)
        .and_then(Value::as_array)
        .ok_or("evidence_array_missing")
}
fn hash(v: &Value, k: &str) -> Result<(), &'static str> {
    let s = text(v, k)?
        .strip_prefix("sha256:")
        .ok_or("invalid_source_hash")?;
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid_source_hash");
    }
    Ok(())
}
pub(super) fn project(input: &TradeReportInput) -> Value {
    let unavailable = |reason| json!({"available":false,"reason":reason});
    let Some(e) = &input.percentage_evidence else {
        return unavailable("opening_evidence_not_generated");
    };
    match calculate(input, e, false) {
        Ok(v) => v,
        Err(reason) => unavailable(reason),
    }
}

pub(super) fn verified_cycles(input: &TradeReportInput, e: &Value) -> Result<Value, &'static str> {
    calculate(input,e,true)
}

fn calculate(input: &TradeReportInput, e: &Value, include_all: bool) -> Result<Value, &'static str> {
    if serde_json::to_vec(e).map_err(|_| "invalid_evidence")?.len() > 32 * 1024 * 1024 {
        return Err("percentage_input_budget_exceeded");
    }
    if let Some(reason) = e.get("unavailable_reason").and_then(Value::as_str) {
        return Err(match reason {
            "percentage_input_budget_exceeded" => "percentage_input_budget_exceeded",
            _ => "opening_evidence_unavailable",
        });
    }
    for k in ["cycles", "fills", "journal"] {
        hash(&e["source_hashes"], k)?;
    }
    if e["source_hashes"]["cycles"] != input.source_hash {
        return Err("cycle_source_hash_mismatch");
    }
    let cycles = array(e, "cycles")?;
    let fills = array(e, "fills")?;
    let saved: &[SavedCycle] = input.cycles.as_deref().ok_or("cycles_not_generated")?;
    if cycles.len() > MAX_REPORT_CYCLES || fills.len() > MAX_FILLS {
        return Err("percentage_input_budget_exceeded");
    }
    if cycles.len() != saved.len() || e["fill_row_count"].as_u64() != Some(fills.len() as u64) {
        return Err("evidence_count_mismatch");
    }
    let scales = &e["scales"];
    let scale = |k| {
        scales
            .get(k)
            .and_then(Value::as_u64)
            .filter(|x| *x <= 9)
            .map(|x| x as u32)
            .ok_or("invalid_scales")
    };
    let scales = ScaleSpec {
        money_scale: scale("money_scale")?,
        price_scale: scale("price_scale")?,
        quantity_scale: scale("quantity_scale")?,
        money_increment: atom(scales, "money_increment")?,
        price_increment: atom(scales, "price_increment")?,
        quantity_increment: atom(scales, "quantity_increment")?,
    };
    if scales.money_scale != input.money_scale
        || scales.money_increment <= 0
        || scales.price_increment <= 0
        || scales.quantity_increment <= 0
    {
        return Err("invalid_scales");
    }
    let mut ids = HashMap::new();
    for (i, (c, s)) in cycles.iter().zip(saved).enumerate() {
        let id = text(c, "cycle_id")?;
        if ids.insert(id, i).is_some() {
            return Err("duplicate_cycle_id");
        }
        if c["completed"].as_bool() != Some(s.completed)
            || text(c, "net_realized_atoms")? != s.net_realized_atoms
            || !matches!(text(c, "side")?, "long" | "short")
        {
            return Err("cycle_evidence_mismatch");
        }
    }
    let mut opening = vec![0i128; cycles.len()];
    let mut closed = opening.clone();
    let mut notional = opening.clone();
    let mut fill_ids = HashSet::new();
    for f in fills {
        let id = text(f, "fill_id")?;
        if !fill_ids.insert(id) {
            return Err("duplicate_fill_id");
        }
        let r = &f["receipt"];
        if text(r, "event_id")? != id {
            return Err("receipt_fill_identity_mismatch");
        }
        let (opened, shut, qty, price) = (
            atom(r, "opened_quantity")?,
            atom(r, "closed_quantity")?,
            atom(f, "quantity_atoms")?,
            atom(f, "price_atoms")?,
        );
        if opened > 0 && shut > 0 && f["open_cycle_id"] == f["close_cycle_id"] {
            return Err("reversal_cycle_links_not_distinct");
        }
        if opened < 0
            || shut < 0
            || qty <= 0
            || opened.checked_add(shut) != Some(qty)
            || price <= 0
            || price % scales.price_increment != 0
            || qty % scales.quantity_increment != 0
        {
            return Err("fill_quantity_price_mismatch");
        }
        for (key, q, is_open) in [
            ("open_cycle_id", opened, true),
            ("close_cycle_id", shut, false),
        ] {
            if q == 0 {
                if !f[key].is_null() {
                    return Err("unexpected_cycle_link");
                }
                continue;
            }
            let i = *ids.get(text(f, key)?).ok_or("unknown_cycle_link")?;
            let side = text(&cycles[i], "side")?;
            let fill_side = text(f, "side")?;
            let buy = matches!(fill_side, "Buy" | "buy");
            if !matches!(fill_side, "Buy" | "buy" | "Sell" | "sell")
                || buy != ((side == "long") == is_open)
            {
                return Err("cycle_side_link_mismatch");
            }
            if is_open {
                opening[i] += q as i128;
                let n = price_quantity_to_money(price, opened, &scales)
                    .map_err(|_| "opening_notional_precision_or_overflow")?;
                notional[i] = notional[i]
                    .checked_add(n as i128)
                    .ok_or("notional_sum_overflow")?;
            } else {
                closed[i] += q as i128;
            }
        }
    }
    let mut sequence = Vec::new();
    for (i, c) in cycles.iter().enumerate() {
        if opening[i] != atom(c, "opened_quantity_atoms")? as i128
            || closed[i] != atom(c, "closed_quantity_atoms")? as i128
        {
            return Err("cycle_quantity_reconciliation_failed");
        }
        if saved[i].completed {
            if opening[i] != closed[i] || notional[i] <= 0 {
                return Err("completed_cycle_denominator_invalid");
            }
            let net = atom(c, "net_realized_atoms")?;
            let ratio = net as f64 / notional[i] as f64;
            if !ratio.is_finite() {
                return Err("return_not_finite");
            }
            sequence.push((
                atom(c, "exit_time_ns")?,
                text(c, "cycle_id")?,
                notional[i],
                net,
                ratio,
            ));
        }
    }
    if sequence.len() as u64 != input.expected_summary.completed_count {
        return Err("completed_population_mismatch");
    }
    sequence.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(b.1)));
    let values: Vec<f64> = sequence.iter().map(|x| x.4).collect();
    let aggregates = summarize(&values);
    let samples:Vec<_>=sequence.iter().take(20).map(|x|json!({"cycle_id":x.1,"exit_time_ns":x.0.to_string(),"opening_notional_atoms":x.2.to_string(),"net_realized_atoms":x.3.to_string(),"net_return_fraction":x.4})).collect();
    let mut result=json!({"available":true,"reason":null,"definition":"cycle_net_including_fees_funding_over_opening_notional.v1","source_hashes":e["source_hashes"],"cycle_row_count":cycles.len(),"fill_row_count":fills.len(),"completed_count":values.len(),"mean_net_fraction":aggregates["mean_net_fraction"],"mean_net_fraction_reason":aggregates["mean_net_fraction_reason"],"mean_winning_fraction":aggregates["mean_winning_fraction"],"mean_losing_fraction":aggregates["mean_losing_fraction"],"histogram":aggregates["histogram"],"acf":aggregates["acf"],"audit_samples":samples});
    if include_all {
        result["verified_cycles"]=json!(sequence.iter().map(|x|json!({"cycle_id":x.1,"exit_time_ns":x.0.to_string(),"opening_notional_atoms":x.2.to_string(),"net_realized_atoms":x.3.to_string(),"net_return_fraction":x.4})).collect::<Vec<_>>());
        result["verified_cycle_openings"]=json!(cycles.iter().enumerate().map(|(i,c)|json!({"cycle_id":c["cycle_id"],"opening_notional_atoms":notional[i].to_string()})).collect::<Vec<_>>());
    }
    Ok(result)
}

/// Pure numeric aggregation shared by separately verified account-specific evidence.
pub(super) fn summarize(values: &[f64]) -> Value {
    let n = values.len();
    let mean = |positive| {
        let v: Vec<_> = values
            .iter()
            .copied()
            .filter(|x| if positive { *x > 0.0 } else { *x < 0.0 })
            .collect();
        if v.is_empty() {
            None
        } else {
            Some(v.iter().sum::<f64>() / v.len() as f64)
        }
    };
    let mut histogram = Vec::new();
    if n > 0 {
        let min = values.iter().copied().fold(f64::INFINITY, f64::min);
        let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let bins = if min == max { 1 } else { 20 };
        let width = (max - min) / bins as f64;
        let mut counts = vec![0u64; bins];
        for x in values {
            let i = if bins == 1 {
                0
            } else {
                (((x - min) / width) as usize).min(bins - 1)
            };
            counts[i] += 1;
        }
        for (i, count) in counts.into_iter().enumerate() {
            histogram.push(json!({"lower_fraction":min+i as f64*width,"upper_fraction":if i+1==bins {max}else{min+(i+1) as f64*width},"count":count}));
        }
    }
    let center = if n > 0 {
        values.iter().sum::<f64>() / n as f64
    } else {
        0.0
    };
    let acf = percentage_acf(values);
    json!({"mean_net_fraction":if n>0 {Some(center)} else {None},"mean_net_fraction_reason":if n==0 {Some("no_completed_cycles")} else {None},"mean_winning_fraction":mean(true),"mean_losing_fraction":mean(false),"histogram":histogram,"acf":acf})
}

pub(crate) fn percentage_acf(values: &[f64]) -> serde_json::Value {
    let n=values.len();
    let center=if n>0 {values.iter().sum::<f64>() / n as f64} else {0.0};
    let variance = values.iter().map(|x| (x - center).powi(2)).sum::<f64>();
    if n < 5 {
        json!({"available":false,"reason":"fewer_than_five_completed_cycles"})
    } else if values.iter().all(|x| *x == values[0]) || variance == 0.0 {
        json!({"available":false,"reason":"zero_variance"})
    } else {
        let points: Vec<_> = (1..=10.min(n - 1))
            .map(|lag| {
                let covariance = (lag..n)
                    .map(|i| (values[i] - center) * (values[i - lag] - center))
                    .sum::<f64>();
                json!({"lag":lag,"correlation":(covariance/variance).clamp(-1.0,1.0)})
            })
            .collect();
        json!({"available":true,"reason":null,"points":points,"reference_band":1.96/(n as f64).sqrt()})
    }
}

#[cfg(test)]
mod tests {
    use super::super::project_perpetual_trade_report;
    use super::*;
    fn fixture() -> TradeReportInput {
        let mut cycles = Vec::new();
        let mut fills = Vec::new();
        let mut saved = Vec::new();
        for i in 1..=6 {
            let net = if i % 2 == 0 { -i * 2 } else { i * 2 };
            let side = if i == 2 { "short" } else { "long" };
            cycles.push(json!({"cycle_id":i.to_string(),"side":side,"completed":true,"opened_quantity_atoms":"2","closed_quantity_atoms":"2","net_realized_atoms":net.to_string(),"exit_time_ns":(100-i).to_string()}));
            saved.push(json!({"completed":true,"net_realized_atoms":net.to_string()}));
            if i != 2 {
                if i == 3 {
                    for (j, price) in [(0, "5"), (1, "15")] {
                        fills.push(json!({"fill_id":format!("add{j}"),"side":"buy","quantity_atoms":"1","price_atoms":price,"open_cycle_id":"3","close_cycle_id":null,"receipt":{"event_id":format!("add{j}"),"opened_quantity":1,"closed_quantity":0}}));
                    }
                } else {
                    fills.push(json!({"fill_id":format!("open{i}"),"side":"buy","quantity_atoms":"2","price_atoms":"10","open_cycle_id":i.to_string(),"close_cycle_id":null,"receipt":{"event_id":format!("open{i}"),"opened_quantity":2,"closed_quantity":0}}));
                }
            }
            if i == 1 {
                fills.push(json!({"fill_id":"reversal","side":"sell","quantity_atoms":"4","price_atoms":"10","open_cycle_id":"2","close_cycle_id":"1","receipt":{"event_id":"reversal","opened_quantity":2,"closed_quantity":2}}));
            } else {
                fills.push(json!({"fill_id":format!("close{i}"),"side":if side=="short" {"buy"}else{"sell"},"quantity_atoms":"2","price_atoms":"10","open_cycle_id":null,"close_cycle_id":i.to_string(),"receipt":{"event_id":format!("close{i}"),"opened_quantity":0,"closed_quantity":2}}));
            }
        }
        let hash = format!("sha256:{}", "a".repeat(64));
        serde_json::from_value(json!({"run_id":"r","candidate_id":"c","source_hash":hash,"currency":"USDT","money_scale":0,"cycles":saved,"expected_summary":{"completed_count":6,"winning_count":3,"completed_net_realized_atoms":"-6"},"percentage_evidence":{"source_hashes":{"cycles":hash,"fills":hash,"journal":hash},"scales":{"money_scale":0,"price_scale":0,"quantity_scale":0,"money_increment":1,"price_increment":1,"quantity_increment":1},"cycles":cycles,"fill_row_count":fills.len(),"fills":fills}})).unwrap()
    }
    #[test]
    fn percentage_long_short_add_reversal_and_full_population() {
        let output =
            serde_json::to_value(project_perpetual_trade_report(fixture()).unwrap()).unwrap();
        let p = &output["percentage_analysis"];
        assert_eq!(p["available"], true);
        assert_eq!(p["completed_count"], 6);
        assert_eq!(p["audit_samples"][0]["cycle_id"], "6");
        for sample in p["audit_samples"].as_array().unwrap() {
            assert_eq!(sample["opening_notional_atoms"], "20");
        }
        // Net already includes fee/funding; no second deduction or sign inversion for short.
        assert!((p["mean_winning_fraction"].as_f64().unwrap() - 0.3).abs() < 1e-12);
        assert!((p["mean_losing_fraction"].as_f64().unwrap() + 0.4).abs() < 1e-12);
        assert_eq!(
            p["histogram"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| b["count"].as_u64().unwrap())
                .sum::<u64>(),
            6
        );
        assert_eq!(p["acf"]["points"].as_array().unwrap().len(), 5);
        assert!((p["acf"]["reference_band"].as_f64().unwrap() - 1.96 / 6f64.sqrt()).abs() < 1e-12);
        let ratios = [-0.6, 0.5, -0.4, 0.3, -0.2, 0.1];
        let mean = -0.05f64;
        let denominator = ratios.iter().map(|x| (x - mean).powi(2)).sum::<f64>();
        let lag1 = (1..6)
            .map(|i| (ratios[i] - mean) * (ratios[i - 1] - mean))
            .sum::<f64>()
            / denominator;
        assert!((p["acf"]["points"][0]["correlation"].as_f64().unwrap() - lag1).abs() < 1e-12);
    }
    #[test]
    fn percentage_invalid_population_fails_whole_optional_section() {
        for kind in 0..9 {
            let mut input = fixture();
            let e = input.percentage_evidence.as_mut().unwrap();
            match kind {
                0 => e["fills"][0]["open_cycle_id"] = json!("foreign"),
                1 => e["fills"][0]["receipt"]["event_id"] = json!("foreign"),
                2 => e["fills"][0]["receipt"]["opened_quantity"] = json!(1),
                3 => e["cycles"][0]["opened_quantity_atoms"] = json!("3"),
                4 => e["cycles"][1]["cycle_id"] = json!("1"),
                5 => e["fills"][1]["fill_id"] = e["fills"][0]["fill_id"].clone(),
                6 => e["fills"][0]["price_atoms"] = json!("0"),
                7 => e["source_hashes"]["cycles"] = json!(format!("sha256:{}", "b".repeat(64))),
                _ => e["fills"][1]["open_cycle_id"] = json!("1"),
            }
            let p = serde_json::to_value(project_perpetual_trade_report(input).unwrap()).unwrap();
            assert_eq!(p["available"], true);
            assert_eq!(p["percentage_analysis"]["available"], false);
            assert!(p["percentage_analysis"].get("histogram").is_none());
        }
    }
    #[test]
    fn percentage_rounds_each_opening_part_half_even() {
        let mut input = fixture();
        let e = input.percentage_evidence.as_mut().unwrap();
        e["scales"]["price_scale"] = json!(1);
        // Cycle3 partial adds: 2.5->2 and 3.5->4, sum6 (not a once-total division).
        for fill in e["fills"].as_array_mut().unwrap() {
            fill["price_atoms"] = json!(if fill["fill_id"] == "add0" {
                "25"
            } else if fill["fill_id"] == "add1" {
                "35"
            } else {
                "100"
            });
        }
        let p = project(&input);
        assert_eq!(p["available"], true);
        assert_eq!(
            p["audit_samples"]
                .as_array()
                .unwrap()
                .iter()
                .find(|x| x["cycle_id"] == "3")
                .unwrap()["opening_notional_atoms"],
            "6"
        );
        input.percentage_evidence.as_mut().unwrap()["fills"][0]["price_atoms"] = json!("1");
        assert_eq!(project(&input)["available"], false); // zero rounded consideration
    }
    #[test]
    fn percentage_aggregate_uses_more_than_audit_cap_and_acf_eligibility() {
        let base = fixture();
        let original = base.percentage_evidence.as_ref().unwrap();
        let mut input = base.clone();
        let mut cycles = Vec::new();
        let mut fills = Vec::new();
        let mut saved = Vec::new();
        for group in 0..20 {
            for (i, c) in original["cycles"].as_array().unwrap().iter().enumerate() {
                let mut c = c.clone();
                c["cycle_id"] = json!(format!("{group}:{}", i + 1));
                c["exit_time_ns"] = json!((group * 6 + i).to_string());
                cycles.push(c);
            }
            for f in original["fills"].as_array().unwrap() {
                let mut f = f.clone();
                for key in ["open_cycle_id", "close_cycle_id"] {
                    if let Some(s) = f[key].as_str() {
                        f[key] = json!(format!("{group}:{s}"));
                    }
                }
                let id = format!("{group}:{}", f["fill_id"].as_str().unwrap());
                f["fill_id"] = json!(id);
                f["receipt"]["event_id"] = f["fill_id"].clone();
                fills.push(f);
            }
            saved.extend(base.cycles.as_ref().unwrap().clone());
        }
        input.cycles = Some(saved);
        input.expected_summary.completed_count = 120;
        input.expected_summary.winning_count = 60;
        input.expected_summary.completed_net_realized_atoms = "-120".into();
        let e = input.percentage_evidence.as_mut().unwrap();
        e["cycles"] = json!(cycles);
        e["fill_row_count"] = json!(fills.len());
        e["fills"] = json!(fills);
        let p = project(&input);
        assert_eq!(p["available"], true);
        assert_eq!(p["audit_samples"].as_array().unwrap().len(), 20);
        assert_eq!(p["completed_count"], 120);
        assert!((p["mean_winning_fraction"].as_f64().unwrap() - 0.3).abs() < 1e-12);
        assert_eq!(
            p["histogram"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| b["count"].as_u64().unwrap())
                .sum::<u64>(),
            120
        );
        assert!(
            (p["acf"]["reference_band"].as_f64().unwrap() - 1.96 / 120f64.sqrt()).abs() < 1e-12
        );
        let mut same = fixture();
        for c in same.cycles.as_mut().unwrap() {
            c.net_realized_atoms = "2".into();
        }
        for c in same.percentage_evidence.as_mut().unwrap()["cycles"]
            .as_array_mut()
            .unwrap()
        {
            c["net_realized_atoms"] = json!("2");
        }
        assert_eq!(project(&same)["acf"]["reason"], "zero_variance");
        let mut few = fixture();
        few.cycles.as_mut().unwrap().truncate(3);
        few.expected_summary.completed_count = 3;
        let e = few.percentage_evidence.as_mut().unwrap();
        e["cycles"].as_array_mut().unwrap().truncate(3);
        e["fills"].as_array_mut().unwrap().retain(|f| {
            ["open_cycle_id", "close_cycle_id"]
                .iter()
                .all(|k| f[k].as_str().is_none_or(|s| s.parse::<i32>().unwrap() <= 3))
        });
        e["fill_row_count"] = json!(e["fills"].as_array().unwrap().len());
        assert_eq!(
            project(&few)["acf"]["reason"],
            "fewer_than_five_completed_cycles"
        );
    }
}

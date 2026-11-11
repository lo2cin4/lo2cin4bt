//! Cash-named wrappers over the existing pure account/cycle report formulas.
use serde::{Deserialize, Serialize};
#[path = "cash_trade_percentage.rs"]
mod percentage;
use crate::{perpetual_equity_report as equity, perpetual_trade_report as trade};

/// Reuse the same strict cash cycle/filled-opening proof for composition.
pub(crate) fn verified_cycles(input:&trade::TradeReportInput,e:&serde_json::Value)->Result<serde_json::Value,String> {
    percentage::verified_cycles(input,e)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashAnalysisInput {
    pub equity: Option<equity::EquityReportInput>,
    pub trade: Option<trade::TradeReportInput>,
    #[serde(default)]
    pub percentage_evidence: Option<serde_json::Value>,
}

#[derive(Serialize)]
pub struct CashAnalysisReports {
    pub equity: Option<equity::EquityReport>,
    pub trade: Option<trade::TradeReport>,
}

pub fn project(input: CashAnalysisInput) -> Result<CashAnalysisReports, String> {
    if let (Some(e), Some(t)) = (&input.equity, &input.trade) {
        if e.run_id != t.run_id || e.candidate_id != t.candidate_id || e.currency != t.currency || e.money_scale != t.money_scale {
            return Err("cash report identities differ".into());
        }
    }
    let equity = input.equity.map(|input| {
        let mut report = equity::project_perpetual_equity_report(input)?;
        report.schema_version = "cash_equity_report.v1";
        Ok::<_, String>(report)
    }).transpose()?;
    let input_evidence = input.percentage_evidence;
    let trade = input.trade.map(|input| {
        if input.percentage_evidence.is_some() {
            return Err("cash percentage opening evidence is not supported by this adapter".into());
        }
        let percentage = input.percentage_evidence.as_ref();
        // A cash fill is never a synthetic perpetual receipt.
        debug_assert!(percentage.is_none());
        let cash_percentage = input_evidence.as_ref().map(|e|percentage::project(&input,e)).transpose()?;
        let streaks = trade::project_streaks(&input, input_evidence.as_ref(), true);
        let mut report = trade::project_perpetual_trade_report(input)?;
        report.streaks = streaks;
        if let Some(p) = cash_percentage {
            let m=&mut report.cycle_metrics["mean_net_cycle_return_fraction"];
            m["definition"]=serde_json::json!("arithmetic_mean_of_cash_cycle_native_net_over_opening_gross_consideration.v1");
            if p["available"]==true {
                m["value"]=p["mean_net_fraction"].clone();m["reason"]=p["mean_net_fraction_reason"].clone();
            } else {m["value"]=serde_json::Value::Null;m["reason"]=p["reason"].clone();}
            report.percentage_analysis=p;
        }
        report.schema_version = "cash_trade_report.v1";
        Ok::<_, String>(report)
    }).transpose()?;
    Ok(CashAnalysisReports {equity, trade})
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn c3cash_wrapper_equity_preserves_formula_and_old_schema() {
        let value=json!({"run_id":"run","candidate_id":"candidate","source_hash":"a".repeat(64),"currency":"USD","money_scale":2,
            "valuations":[
                {"observation_time_ns":"1","session_label":"2025-01-01","opening_equity_anchor":true,"equity_atoms":"100"},
                {"observation_time_ns":"2","session_label":"2025-01-01","opening_equity_anchor":false,"equity_atoms":"120"},
                {"observation_time_ns":"3","session_label":"2025-01-02","opening_equity_anchor":false,"equity_atoms":"90"},
                {"observation_time_ns":"4","session_label":"2025-01-03","opening_equity_anchor":false,"equity_atoms":"120"}]});
        let old=equity::project_perpetual_equity_report(serde_json::from_value(value.clone()).unwrap()).unwrap();
        assert_eq!(old.schema_version,"perpetual_equity_report.v1");
        let cash=project(CashAnalysisInput{equity:Some(serde_json::from_value(value).unwrap()),trade:None,percentage_evidence:None}).unwrap().equity.unwrap();
        assert_eq!(cash.statistics.as_ref().unwrap().maximum_drawdown,Some(-0.25));
        assert_eq!(cash.recovery_segments.len(),1);
        assert!(cash.months[0].partial);
        let mut expected=serde_json::to_value(old).unwrap();expected["schema_version"]=json!("cash_equity_report.v1");
        assert_eq!(serde_json::to_value(cash).unwrap(),expected);
    }
    #[test]
    fn c3cash_wrapper_trade_excludes_open_and_keeps_percentage_unavailable() {
        let value=json!({"run_id":"run","candidate_id":"candidate","source_hash":"b".repeat(64),"currency":"USD","money_scale":2,
            "cycles":[{"completed":true,"net_realized_atoms":"20"},{"completed":true,"net_realized_atoms":"-10"},{"completed":true,"net_realized_atoms":"0"},{"completed":false,"net_realized_atoms":"999"}],
            "expected_summary":{"completed_count":3,"winning_count":1,"completed_net_realized_atoms":"10"}});
        let old=trade::project_perpetual_trade_report(serde_json::from_value(value.clone()).unwrap()).unwrap();
        assert_eq!(old.schema_version,"perpetual_trade_report.v1");
        let cash=project(CashAnalysisInput{equity:None,trade:Some(serde_json::from_value(value).unwrap()),percentage_evidence:None}).unwrap().trade.unwrap();
        let stats=cash.statistics.as_ref().unwrap();assert_eq!((stats.winning_count,stats.losing_count,stats.breakeven_count,stats.open_count),(1,1,1,1));
        assert_eq!(cash.positive_lorenz.as_ref().unwrap().positive_cycle_count,1);
        assert_eq!(cash.percentage_analysis["reason"],json!("opening_evidence_not_generated"));
        let mut expected=serde_json::to_value(old).unwrap();expected["schema_version"]=json!("cash_trade_report.v1");
        assert_eq!(serde_json::to_value(cash).unwrap(),expected);
    }
}

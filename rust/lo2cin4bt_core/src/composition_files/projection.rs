use super::{io, FileRef, Row};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedProjectionRequest {
    pub root: PathBuf,
    pub equity: FileRef,
    #[serde(default)]
    pub trades: Option<FileRef>,
    #[serde(default)]
    pub attribution: Option<FileRef>,
    #[serde(default)]
    pub trade_window: Option<[i64; 2]>,
    pub periods_per_year: f64,
    pub risk_free_rate: f64,
    #[serde(default)]
    pub expected_closed_count: Option<usize>,
}

fn nav_project(equity: &[Row], periods: f64, rf: f64) -> Result<Value, String> {
    if equity.is_empty() { return Err("empty equity".into()); }
    let values: Vec<f64> = equity.iter().map(|row| io::number(row, "equity")).collect::<Result<_,_>>()?;
    let times: Vec<i64> = equity.iter().map(|row| io::millis(row, "time_ms")).collect::<Result<_,_>>()?;
    if times.windows(2).any(|pair| pair[0] >= pair[1]) { return Err("equity timestamps not strictly increasing".into()); }
    let years = (times[times.len()-1] - times[0]) as f64 / (365.0 * 86_400_000.0);
    let nav = crate::metrics::nav_performance(&values, years, periods, rf).map_err(|e| e.to_string())?;
    let count = times.len();
    let limit = count.min(1200);
    let points: Vec<Value> = (0..limit).map(|i| { let n = if limit == 1 { 0 } else { i * (count-1)/(limit-1) }; json!({"time_ms":times[n],"drawdown":nav.drawdown[n]}) }).collect();
    Ok(json!({"schema":"composition_saved_projection.v1","equity_count":count,"drawdown":points,"total_return":nav.total_return,"max_drawdown":nav.max_drawdown}))
}

fn project(equity: &[Row], trades: &[Row], attribution: &[Row], periods: f64, rf: f64) -> Result<Value, String> {
    let mut result = nav_project(equity, periods, rf)?;
    let returns: Vec<f64> = trades.iter().map(|row| io::number(row, "net_return")).collect::<Result<_,_>>()?;
    let mut returns_summary = crate::perpetual_trade_report::summarize_percentages(&returns);
    // Cross-source event ordering is not a single account chronology.
    if let Some(object) = returns_summary.as_object_mut() { object.remove("acf"); }
    let mut pnl = Vec::new();
    for row in attribution {
        match io::text(row, "scope")? {
            "closed" => pnl.push(io::number(row, "net_pnl")?),
            "boundary_closed" | "open_at_end" => {},
            _ => return Err("unknown attribution scope".into()),
        }
    }
    let mut positive: Vec<f64> = pnl.iter().copied().filter(|v| *v > 0.0).collect();
    positive.sort_by(f64::total_cmp);
    let total: f64 = positive.iter().sum();
    let mut sum = 0.0;
    let mut lorenz = if positive.is_empty() { Vec::new() } else { vec![json!({"trade_share":0.0,"profit_share":0.0})] };
    for (i,value) in positive.iter().enumerate() { sum += value; if i == positive.len()-1 || (i+1)*200/positive.len() != i*200/positive.len() { lorenz.push(json!({"trade_share":(i+1) as f64 / positive.len() as f64,"profit_share":sum/total})); } }
    let (min,max) = pnl.iter().copied().fold((f64::INFINITY,f64::NEG_INFINITY), |(lo,hi),x| (lo.min(x),hi.max(x)));
    let bins = if pnl.is_empty() { vec![] } else if min == max { vec![json!({"lower":min,"upper":max,"count":pnl.len()})] } else {
        let n = 10usize.min(pnl.len()); let width = (max-min)/n as f64; let mut counts=vec![0usize;n];
        for value in &pnl { counts[(((*value-min)/width) as usize).min(n-1)] += 1; }
        counts.into_iter().enumerate().map(|(i,count)| json!({"lower":min+i as f64*width,"upper":if i+1==n {max} else {min+(i+1) as f64*width},"count":count})).collect()
    };
    result.as_object_mut().unwrap().extend(json!({"trade_count":returns.len(),"source_return_distribution":returns_summary,"attribution_count":pnl.len(),"index_point_distribution":bins,"positive_concentration":lorenz,"acf_unavailable_reason":"cross_source_chronology_not_verified","streak_unavailable_reason":"cross_source_chronology_not_verified"}).as_object().unwrap().clone());
    Ok(result)
}

pub fn run(request: SavedProjectionRequest, cancelled: &dyn Fn() -> bool) -> Result<Value, String> {
    let root = request.root.canonicalize().map_err(|e| e.to_string())?;
    if root.parent().is_none() {
        return Err("app root is too broad".into());
    }
    let mut budget = io::ReadBudget::default();
    let equity=io::read(&root,&request.equity,None,&mut budget,cancelled)?;
    match (&request.trades, &request.attribution, request.expected_closed_count) {
        (None, None, None) => {
            let mut result=nav_project(&equity,request.periods_per_year,request.risk_free_rate)?;
            result["source_hashes"]=json!({"equity":request.equity.content_hash});
            Ok(result)
        }
        (Some(trade_ref), Some(attribution_ref), Some(expected)) => {
            let mut trades=io::read(&root,trade_ref,None,&mut budget,cancelled)?;
            if let Some([start, end]) = request.trade_window {
                if start > end { return Err("invalid trade window".into()); }
                let mut included = Vec::new();
                for trade in trades {
                    if io::millis(&trade, "entry_time_ms")? > start && io::millis(&trade, "exit_time_ms")? <= end {
                        included.push(trade);
                    }
                }
                trades = included;
            }
            let attribution=io::read(&root,attribution_ref,None,&mut budget,cancelled)?;
            let mut result=project(&equity,&trades,&attribution,request.periods_per_year,request.risk_free_rate)?;
            if result["attribution_count"].as_u64() != Some(expected as u64) { return Err("closed attribution count differs from saved summary".into()); }
            result["source_hashes"]=json!({"equity":request.equity.content_hash,"trades":trade_ref.content_hash,"attribution":attribution_ref.content_hash});
            Ok(result)
        }
        _ => Err("trades, attribution and closed count must be supplied together".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(pairs: &[(&str, Value)]) -> Row { pairs.iter().map(|(k,v)| ((*k).to_string(),v.clone())).collect() }
    #[test]
    fn excludes_boundary_and_open_from_trade_distribution() {
        let equity=vec![row(&[("time_ms",json!(0)),("equity",json!(100.0))]),row(&[("time_ms",json!(86400000)),("equity",json!(90.0))])];
        let trades=vec![row(&[("net_return",json!(0.1))])];
        let attribution=vec![row(&[("scope",json!("closed")),("net_pnl",json!(2.0))]),row(&[("scope",json!("boundary_closed")),("net_pnl",json!(99.0))]),row(&[("scope",json!("open_at_end")),("net_pnl",json!(-100.0))])];
        let result=project(&equity,&trades,&attribution,365.0,0.04).unwrap();
        assert_eq!(result["attribution_count"],1); assert_eq!(result["positive_concentration"][0]["trade_share"],0.0); assert_eq!(result["positive_concentration"][1]["profit_share"],1.0);
        assert!((result["max_drawdown"].as_f64().unwrap()+0.1).abs()<1e-12);
    }

    #[test]
    fn h13_run_rejects_filesystem_root() {
        #[cfg(windows)]
        let fs_root = PathBuf::from("C:\\");
        #[cfg(not(windows))]
        let fs_root = PathBuf::from("/");
        let req = SavedProjectionRequest {
            root: fs_root,
            equity: FileRef {
                relative_path: "equity.parquet".into(),
                content_hash: "sha256:0000".into(),
                size_bytes: 1,
                row_count: 1,
                selected_rows: 1,
            },
            trades: None,
            attribution: None,
            trade_window: None,
            periods_per_year: 365.0,
            risk_free_rate: 0.0,
            expected_closed_count: None,
        };
        let err = run(req, &|| false).unwrap_err();
        assert!(err.contains("app root is too broad"), "{err}");
    }
}

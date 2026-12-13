//! Rebalance at the next opening auction using information sealed at the
//! prior month end. History can warm up an estimator but cannot earn P&L.
use super::cash_runtime_v230::portfolio::cash_sources::event_window::check_session_sequence;
use super::inverse_volatility::{allocate, Close, Column};
use super::*;
use crate::timeline::TimelineActionInput;
use serde_json::json;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    method: String,
    version: u8,
    lookback_sessions: usize,
    warmup: String,
    missing: String,
}

fn lookback(spec: &Value) -> Result<usize, String> {
    let policy: Policy = serde_json::from_value(spec.clone()).map_err(|err| err.to_string())?;
    if policy.method != "inverse_volatility"
        || policy.version != 1
        || policy.lookback_sessions < 2
        || policy.warmup != "wait_full_window"
        || policy.missing != "require_all_inputs"
    {
        return Err(
            "Expected inverse_volatility v1 with at least two returns and a complete input window"
                .into(),
        );
    }
    Ok(policy.lookback_sessions)
}

pub(crate) fn contract(request: &EngineRequestV2) -> Result<usize, String> {
    let decision = &request.strategy.decision_plan;
    let fill = &request.simulation.fill_model;
    let data = &request.data_requirements;
    if request.simulation.account.balance_mode
        != crate::engine_request::BalanceMode::PortfolioWeightsV1
        || data
            .evaluation_policy
            .as_ref()
            .is_none_or(|p| p.start_mode != EvaluationStartModeV1::Prehistory)
        || decision.rebalance != json!({"trigger":{"op":"calendar.month_end"}})
        || !decision.computed_fields.is_empty()
        || decision.signals != json!({})
        || decision.selection != json!({})
        || !data.external_features.is_empty()
        || fill["timing"] != "timeline"
        || fill["actions"]
            != json!([{"action":"set_target_weights","signal":"rebalance","price":"open","offset_bars":1}])
    {
        return Err("Monthly inverse volatility requires prehistory and one next-open rebalance from adjusted closes".into());
    }
    lookback(&decision.allocation)
}

pub(super) struct Schedule {
    pub actions: Vec<[Vec<TimelineActionInput>; 2]>,
    pub anchor: String,
    pub audit: Vec<Value>,
}

fn invalid(error: impl ToString) -> EngineRuntimeError {
    EngineRuntimeError::InvalidAllocation(error.to_string())
}

pub(super) fn compile(
    request: &EngineRequestV2,
    history: &RuntimeMarketDataBundle,
    scores: &[String],
) -> Result<Schedule, EngineRuntimeError> {
    let n = contract(request).map_err(invalid)?;
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
        .map_err(invalid)?;
    let calendar = calendars
        .first()
        .ok_or_else(|| invalid("missing allocation calendar"))?;
    if calendars.iter().any(|other| other != calendar) {
        return Err(invalid("allocation needs a common auction calendar"));
    }
    let frame = read_bundle_table(history, "close")?;
    let stamps = bundle_time_strings(history, &frame)?;
    let labels = official_session_labels(history, &frame, &stamps)?;
    check_session_sequence(&labels, calendar)?;
    let first = labels
        .binary_search(
            scores
                .first()
                .ok_or_else(|| invalid("empty allocation window"))?,
        )
        .map_err(|_| invalid("missing first allocation session"))?;
    if first == 0 || labels.get(first..first + scores.len()) != Some(scores) {
        return Err(invalid("allocation needs consecutive history through the scoring window, including the prior close"));
    }
    let timeline = read_bundle_table(history, &history.execution_stream.timeline_table)?;
    let sessions = timeline
        .column("session_label")
        .map_err(invalid)?
        .str()
        .map_err(invalid)?;
    let windows: BTreeMap<_, _> = history
        .session_windows
        .iter()
        .map(|s| (s.session_label.as_str(), s))
        .collect();
    let mut grid = Vec::with_capacity(labels.len());
    for (row, label) in labels.iter().enumerate() {
        let window = windows
            .get(label.as_str())
            .ok_or_else(|| invalid("missing sealed session"))?;
        let open = parse_utc_nanos(&window.open_timestamp).map_err(invalid)?;
        let close = parse_utc_nanos(&window.close_timestamp).map_err(invalid)?;
        if sessions.get(row) != Some(label.as_str())
            || open >= close
            || grid.last().is_some_and(|&prior| prior >= open)
        {
            return Err(invalid("invalid sealed allocation chronology"));
        }
        grid.push(close);
    }
    let mut prices = Vec::new();
    for symbol in &history.symbols {
        let column = table_price_column(&frame, symbol)?;
        let availability = timeline
            .column(&format!("available_ns:{symbol}"))
            .map_err(invalid)?
            .i64()
            .map_err(invalid)?;
        if column.len() != grid.len() {
            return Err(invalid("incomplete allocation prices"));
        }
        let bars = column
            .into_iter()
            .enumerate()
            .map(|(i, price)| {
                Ok(Close {
                    observed_ns: grid[i],
                    available_ns: availability
                        .get(i)
                        .ok_or_else(|| invalid("missing adjusted close availability"))?,
                    price,
                })
            })
            .collect::<Result<Vec<_>, EngineRuntimeError>>()?;
        prices.push((symbol, bars));
    }
    let mut actions = Vec::with_capacity(scores.len());
    let mut audit = Vec::new();
    for (i, date) in scores.iter().enumerate() {
        let end = first + i;
        let prior = &labels[end - 1];
        let mut opening = Vec::new();
        if prior.get(..7) != date.get(..7) {
            let mut trace = json!({"signal":prior,"execution":date,"lookback_sessions":n,"decision_ns":grid[end-1],"status":"warming_up"});
            if end > n {
                let columns = prices
                    .iter()
                    .map(|(symbol, bars)| Column {
                        symbol: symbol.as_str(),
                        adjusted_closes: &bars[..end],
                    })
                    .collect::<Vec<_>>();
                let allocations =
                    allocate(&columns, &grid[..end], n, grid[end - 1]).map_err(invalid)?;
                let volatility = allocations
                    .iter()
                    .map(|(symbol, a)| (symbol, a.std))
                    .collect::<BTreeMap<_, _>>();
                let target_weights = allocations
                    .iter()
                    .map(|(symbol, a)| (symbol.clone(), a.weight))
                    .collect::<BTreeMap<_, _>>();
                trace["status"] = json!("scheduled");
                trace["window_start"] = json!(&labels[end - n - 1]);
                trace["volatility"] = json!(volatility);
                trace["weights"] = json!(target_weights);
                opening.push(TimelineActionInput {
                    action: "set_target_weights".into(),
                    target_weights,
                    reason: Some("monthly_inverse_volatility".into()),
                });
            }
            audit.push(trace);
        }
        actions.push([opening, Vec::new()]);
    }
    Ok(Schedule {
        actions,
        anchor: labels[first - 1].clone(),
        audit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incomplete_or_precomputed_allocations_are_rejected() {
        let mut p = json!({"method":"inverse_volatility","version":1,"lookback_sessions":3,"warmup":"wait_full_window","missing":"require_all_inputs"});
        assert_eq!(lookback(&p), Ok(3));
        p["weights"] = json!({"A":1});
        assert!(lookback(&p).is_err());
        p.as_object_mut().unwrap().remove("weights");
        p["lookback_sessions"] = json!(1);
        assert!(lookback(&p).is_err());
        p["lookback_sessions"] = json!(3);
        p["missing"] = json!("carry_forward");
        assert!(lookback(&p).is_err());
    }
}

//! Native account attribution from original reducer journal projections.
use super::*;

pub(super) fn attribution(
    source: &CashEventSink,
    rows: &[CashValuationSeriesRow],
    opening_cash: i64,
) -> Result<Value, EngineRuntimeError> {
    let fail = |message: String| EngineRuntimeError::Accounting(message);
    let positions = rows
        .first()
        .and_then(|row| row.positions.as_ref())
        .and_then(Value::as_object)
        .ok_or_else(|| fail("portfolio attribution positions missing".into()))?;
    let mut flows = positions
        .keys()
        .map(|symbol| (symbol.clone(), 0i64))
        .collect::<BTreeMap<_, _>>();
    let mut previous_values = flows.clone();
    let mut contribution = positions
        .keys()
        .map(|symbol| (symbol.clone(), Vec::new()))
        .collect::<BTreeMap<_, _>>();
    let mut weights = contribution.clone();
    let mut previous_nav = opening_cash;
    let mut nav = vec![opening_cash as f64];
    let mut cursor = 0;
    let mut mark_index = 0;
    while mark_index < rows.len() {
        let page = source
            .stream_display_projection(cursor, 1024)
            .map_err(|error| fail(format!("{error:?}")))?;
        if page.is_empty() {
            return Err(fail(
                "portfolio attribution journal coverage missing".into(),
            ));
        }
        for (ordinal, event_id, projection) in page {
            cursor = ordinal;
            let projection = projection.ok_or_else(|| {
                fail("portfolio attribution original projection unavailable".into())
            })?;
            let symbol = projection["instrument"]
                .as_str()
                .ok_or_else(|| fail("portfolio attribution instrument missing".into()))?;
            let delta = projection["cash_delta_atoms"]
                .as_str()
                .ok_or_else(|| fail("portfolio attribution cash flow missing".into()))?
                .parse::<i64>()
                .map_err(|error| fail(error.to_string()))?;
            let total = flows
                .get_mut(symbol)
                .ok_or_else(|| fail("portfolio attribution unknown instrument".into()))?;
            *total = total
                .checked_add(delta)
                .ok_or_else(|| fail("portfolio attribution cash flow overflow".into()))?;
            if event_id != rows[mark_index].stable_mark_event_id {
                continue;
            }
            let row = &rows[mark_index];
            let current_nav = row
                .nav_atoms
                .parse::<i64>()
                .map_err(|error| fail(error.to_string()))?;
            if previous_nav <= 0 || current_nav <= 0 {
                return Err(fail("portfolio attribution NAV must be positive".into()));
            }
            let positions = row
                .positions
                .as_ref()
                .and_then(Value::as_object)
                .ok_or_else(|| fail("portfolio attribution positions missing".into()))?;
            let mut account_delta = 0i64;
            for (symbol, position) in positions {
                let exact = |key: &str| {
                    position[key]
                        .as_str()
                        .ok_or_else(|| fail("portfolio attribution exact position missing".into()))?
                        .parse::<i64>()
                        .map_err(|error| fail(error.to_string()))
                };
                let market = exact("market_value_atoms")?;
                let asset_value = market
                    .checked_add(exact("receivable_atoms")?)
                    .ok_or_else(|| fail("portfolio attribution asset value overflow".into()))?;
                let delta = asset_value
                    .checked_sub(previous_values[symbol])
                    .and_then(|value| value.checked_add(flows[symbol]))
                    .ok_or_else(|| fail("portfolio attribution delta overflow".into()))?;
                account_delta = account_delta
                    .checked_add(delta)
                    .ok_or_else(|| fail("portfolio attribution total overflow".into()))?;
                contribution
                    .get_mut(symbol)
                    .ok_or_else(|| fail("portfolio contribution identity missing".into()))?
                    .push(delta as f64 / previous_nav as f64);
                weights
                    .get_mut(symbol)
                    .ok_or_else(|| fail("portfolio weight identity missing".into()))?
                    .push(market as f64 / current_nav as f64);
                previous_values.insert(symbol.clone(), asset_value);
                flows.insert(symbol.clone(), 0);
            }
            if previous_nav.checked_add(account_delta) != Some(current_nav) {
                return Err(fail(
                    "portfolio journal attribution differs from independently validated NAV".into(),
                ));
            }
            nav.push(current_nav as f64);
            previous_nav = current_nav;
            mark_index += 1;
            if mark_index == rows.len() {
                break;
            }
        }
    }
    let mut asset_rows = crate::detail::asset_contribution_rows(&contribution, &weights);
    let summary = crate::detail::asset_contribution_summary(&mut asset_rows, &nav);
    Ok(
        json!({"asset_contribution_rows":asset_rows,"asset_contribution_summary":summary,"attribution_source":"original_reducer_cash_flow_and_position_receivable_marks.v1"}),
    )
}

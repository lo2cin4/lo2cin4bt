use super::*;

pub(super) fn timeline_accounting_config(
    request: &EngineRequestV2,
) -> Result<TimelineAccountingConfig, EngineRuntimeError> {
    let accounting = accounting_config(request)?;
    let overlap = request
        .simulation
        .fill_model
        .get("position_policy")
        .and_then(|value| value.get("on_entry_signal_while_holding"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "fill_model.position_policy.on_entry_signal_while_holding is required".to_string(),
            )
        })?
        .to_string();
    let simultaneous_signal_policy = request
        .simulation
        .fill_model
        .get("position_policy")
        .and_then(|value| value.get("simultaneous_signal_policy"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("reject")
        .to_string();
    Ok(TimelineAccountingConfig {
        sparse_weights: request.simulation.account.balance_mode == crate::engine_request::BalanceMode::PortfolioWeightsV1,
        starting_equity: accounting.starting_equity,
        cost_rate: accounting.cost_rate,
        max_gross_exposure: accounting.max_gross_exposure,
        allow_short: accounting.allow_short,
        short_borrow_rate_annual: accounting.short_borrow_rate_annual,
        borrow_day_count: accounting.borrow_day_count,
        metric_time_unit: accounting.metric_time_unit,
        metric_risk_free_rate: accounting.metric_risk_free_rate,
        session_label_by_event_time: accounting.session_label_by_event_time,
        position_policy: TimelinePositionPolicy {
            on_entry_signal_while_holding: overlap,
            simultaneous_signal_policy,
        },
        risk_gates: crate::timeline::TimelineRiskGateConfig {
            max_positions: accounting.risk_gates.max_positions,
            max_daily_loss: accounting.risk_gates.max_daily_loss,
            max_order_size: accounting.risk_gates.max_order_size,
            max_drawdown: accounting.risk_gates.max_drawdown,
            gate_action: accounting.risk_gates.gate_action,
            reduce_exposure_factor: accounting.risk_gates.reduce_exposure_factor,
        },
        simulated_venue: accounting.simulated_venue,
        simulated_account: accounting.simulated_account,
    })
}

pub(super) fn bundle_time_strings(
    bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable,
) -> Result<Vec<String>, EngineRuntimeError> {
    time_strings(
        frame,
        &bundle.time_column,
        bundle.execution_stream.row_key_kind,
    )
}

#[cfg(test)]
pub(super) fn validate_available_timeline(
    frame: &ArrowTable,
    event_times: &[String],
    available_time_column: &str,
) -> Result<(), EngineRuntimeError> {
    validate_available_clock_rows(frame, event_times.len(),
        event_times.iter().map(String::as_str), available_time_column)
}

pub(super) fn validate_available_clock_rows<'a>(
    frame: &ArrowTable, event_count: usize,
    event_times: impl Iterator<Item = &'a str>, available_time_column: &str,
) -> Result<(), EngineRuntimeError> {
    let available_times = validated_time_values(
        frame,
        available_time_column,
        MarketDataIndexKind::EventTimestamp,
    )?;
    if event_count != available_times.len() {
        return Err(EngineRuntimeError::MarketData(
            "event timestamps and available timestamps have different lengths".to_string(),
        ));
    }
    let mut previous = None;
    // Preflight the complete immutable column before relational checks, as before.
    // The validated view has no nulls and needs no owned timestamp history.
    for (event_time, available_time) in event_times.zip(available_times.iter().flatten()) {
        let event = parse_utc_nanos(event_time)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        let available = parse_utc_nanos(available_time)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        if available < event {
            return Err(EngineRuntimeError::MarketData(format!(
                "available timestamp {available_time} precedes event timestamp {event_time}"
            )));
        }
        if previous.is_some_and(|prior| available < prior) {
            return Err(EngineRuntimeError::MarketData(format!(
                "available timestamps move backwards at {available_time}"
            )));
        }
        previous = Some(available);
    }
    Ok(())
}

pub(super) fn attach_accounting_session_labels(
    config: &mut AccountingConfig,
    bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable,
) -> Result<(), EngineRuntimeError> {
    config.session_label_by_event_time = bundle_session_label_map(bundle, frame)?;
    Ok(())
}

pub(super) fn attach_timeline_session_labels(
    config: &mut TimelineAccountingConfig,
    bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable,
) -> Result<(), EngineRuntimeError> {
    config.session_label_by_event_time = bundle_session_label_map(bundle, frame)?;
    Ok(())
}

pub(super) fn bundle_session_label_map(
    bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable,
) -> Result<crate::session_labels::SessionLabelMap, EngineRuntimeError> {
    let event_times = validated_time_values(
        frame,
        &bundle.time_column,
        bundle.execution_stream.row_key_kind,
    )?;
    match bundle.execution_stream.row_key_kind {
        MarketDataIndexKind::SessionLabel => session_map_from_columns(event_times, event_times),
        MarketDataIndexKind::EventTimestamp => {
            let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
            let timeline_keys = validated_time_values(
                &timeline,
                &bundle.time_column,
                MarketDataIndexKind::EventTimestamp,
            )?;
            if timeline_keys.len() != event_times.len()
                || !timeline_keys.iter().eq(event_times.iter()) {
                return Err(EngineRuntimeError::MarketData(
                    "execution_timeline row keys do not match OHLCV row keys".to_string(),
                ));
            }
            let session_labels = validated_session_label_values(
                &timeline,
                &bundle
                    .execution_stream
                    .timestamp_semantics
                    .session_label_column,
            )?;
            session_map_from_columns(event_times, session_labels)
        }
    }
}

fn session_map_from_columns(
    event_times: &StringColumn,
    session_labels: &StringColumn,
) -> Result<crate::session_labels::SessionLabelMap, EngineRuntimeError> {
    if event_times.len() != session_labels.len() {
        return Err(EngineRuntimeError::MarketData(
            "event timestamps and session labels have different lengths".to_string(),
        ));
    }
    crate::session_labels::SessionLabelMap::from_runtime_columns(event_times, session_labels)
        .map_err(EngineRuntimeError::MarketData)
}

#[cfg(test)]
thread_local! {
    pub(super) static OWNED_TIME_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn time_strings(
    frame: &ArrowTable,
    time_column: &str,
    index_kind: MarketDataIndexKind,
) -> Result<Vec<String>, EngineRuntimeError> {
    let values = validated_time_values(frame, time_column, index_kind)?;
    let result = values.iter().flatten().map(str::to_string).collect::<Vec<_>>();
    #[cfg(test)]
    OWNED_TIME_ROWS.with(|rows| rows.set(rows.get() + result.len()));
    Ok(result)
}

/// Validate the whole column in row order without duplicating its string buffers.
pub(super) fn validated_time_values<'a>(
    frame: &'a ArrowTable,
    time_column: &str,
    index_kind: MarketDataIndexKind,
) -> Result<&'a StringColumn, EngineRuntimeError> {
    let source = frame
        .column(time_column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if source.str().is_err() {
        return Err(EngineRuntimeError::MarketData(format!(
            "row-key column {time_column} must use the v2 String transport"
        )));
    }
    let values = source
        .str()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    for value in values.iter() {
        let value = value
            .ok_or_else(|| EngineRuntimeError::MarketData("invalid Time value".to_string()))?;
        match index_kind {
            MarketDataIndexKind::SessionLabel if valid_runtime_session_label(value) => {}
            MarketDataIndexKind::SessionLabel => return Err(EngineRuntimeError::MarketData(
                "session_label Time values must use canonical YYYY-MM-DD strings".to_string(),
            )),
            MarketDataIndexKind::EventTimestamp => {
                parse_utc_nanos(value)
                    .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
            }
        }
    }
    Ok(values)
}

#[cfg(test)]
pub(super) fn normalize_utc_timestamp(value: &str) -> Result<String, EngineRuntimeError> {
    parse_utc_nanos(value).map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    Ok(value.to_string())
}

pub(super) fn valid_runtime_session_label(value: &str) -> bool {
    value.len() == 10
        && value.bytes().enumerate().all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            _ => byte.is_ascii_digit(),
        })
}

#[cfg(test)]
pub(super) fn session_label_strings(
    frame: &ArrowTable,
    session_label_column: &str,
) -> Result<Vec<String>, EngineRuntimeError> {
    Ok(validated_session_label_values(frame, session_label_column)?
        .iter().flatten().map(str::to_string).collect())
}

fn validated_session_label_values<'a>(
    frame: &'a ArrowTable,
    session_label_column: &str,
) -> Result<&'a StringColumn, EngineRuntimeError> {
    let column = frame
        .column(session_label_column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if column.str().is_err() {
        return Err(EngineRuntimeError::MarketData(format!(
            "session label column {session_label_column} must use the v2 String transport"
        )));
    }
    let values = column
        .str()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    for value in values.iter() {
        value.filter(|value| valid_runtime_session_label(value))
            .ok_or_else(|| EngineRuntimeError::MarketData("invalid session label".to_string()))?;
    }
    Ok(values)
}

#[cfg(test)]
mod session_column_tests {
    use super::*;

    fn frame(times: &[&str], labels: &[Option<&str>]) -> ArrowTable {
        ArrowTable::new(times.len(), vec![
            ArrowColumn::from_values("Time", times),
            ArrowColumn::from_values("Session", labels),
        ]).unwrap()
    }

    #[test]
    fn session_map_borrows_columns_and_preserves_chunked_keys_and_labels() {
        let mut source = frame(&["2024-01-02T00:00:00Z", "2024-01-01T00:00:00Z"],
            &[Some("2024-01-02"), Some("2023-12-31")]);
        source.vstack_mut(&frame(&["2024-01-03T00:00:00Z"], &[Some("2024-01-03")])).unwrap();
        let times = validated_time_values(&source, "Time", MarketDataIndexKind::EventTimestamp).unwrap();
        let labels = validated_session_label_values(&source, "Session").unwrap();
        assert!(std::ptr::eq(labels, source.column("Session").unwrap().str().unwrap()));
        assert_eq!(session_map_from_columns(times, labels).unwrap(), BTreeMap::from([
            ("2024-01-01T00:00:00Z".into(), "2023-12-31".into()),
            ("2024-01-02T00:00:00Z".into(), "2024-01-02".into()),
            ("2024-01-03T00:00:00Z".into(), "2024-01-03".into()),
        ]));
    }

    #[test]
    fn session_map_retains_column_label_buffer_instead_of_copying_every_row() {
        let source = frame(&["2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z"],
            &[Some("2024-01-01"), Some("2024-01-01")]);
        let times = validated_time_values(&source, "Time", MarketDataIndexKind::EventTimestamp).unwrap();
        let labels = validated_session_label_values(&source, "Session").unwrap();
        let map = session_map_from_columns(times, labels).unwrap();
        assert_eq!(map.get("2024-01-01T00:00:00Z").unwrap().as_ptr(), labels.get(0).unwrap().as_ptr(),
            "session lookup must share Arrow label buffers, not allocate one String per event");
    }

    #[test]
    fn session_map_preflights_late_invalid_label_before_duplicate_detection() {
        let source = frame(&["2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z"],
            &[Some("2024-01-01"), Some("2024-01-01"), None]);
        validated_time_values(&source, "Time", MarketDataIndexKind::EventTimestamp).unwrap();
        assert_eq!(validated_session_label_values(&source, "Session").unwrap_err().to_string(),
            EngineRuntimeError::MarketData("invalid session label".into()).to_string());
    }

    #[test]
    fn session_map_rejects_duplicate_keys_and_length_mismatch() {
        let source = frame(&["2024-01-01", "2024-01-01"], &[Some("2024-01-01"), Some("2024-01-01")]);
        let times = validated_time_values(&source, "Time", MarketDataIndexKind::SessionLabel).unwrap();
        assert!(session_map_from_columns(times, times).unwrap_err().to_string()
            .contains("duplicate event timestamp while building session map: 2024-01-01"));
        let shorter = frame(&["2024-01-01"], &[Some("2024-01-01")]);
        let labels = validated_session_label_values(&shorter, "Session").unwrap();
        assert!(session_map_from_columns(times, labels).unwrap_err().to_string()
            .contains("event timestamps and session labels have different lengths"));
    }
}

pub(super) fn close_prices(
    frame: &ArrowTable,
    symbols: &[String],
) -> Result<Vec<Vec<f64>>, EngineRuntimeError> {
    symbols
        .iter()
        .map(|symbol| {
            let casted = validated_price_column(frame, symbol)?;
            Ok(casted
                .f64()
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
                .iter()
                .flatten()
                .collect())
        })
        .collect()
}

pub(super) fn validated_price_column(
    frame: &ArrowTable, symbol: &str,
) -> Result<ArrowColumn, EngineRuntimeError> {
    let casted = frame.column(symbol)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .cast(&DataType::Float64)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if casted.f64()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .iter().any(|value| !value.is_some_and(|value| value.is_finite() && value > 0.0)) {
        return Err(EngineRuntimeError::MarketData(format!(
            "close table contains invalid price for {symbol}"
        )));
    }
    Ok(casted)
}

pub(super) fn fixed_weights(
    allocation: &Value,
    symbols: &[String],
) -> Result<BTreeMap<String, f64>, EngineRuntimeError> {
    let raw = allocation
        .get("weights")
        .and_then(Value::as_object)
        .ok_or_else(|| EngineRuntimeError::InvalidAllocation("weights are required".to_string()))?;
    let mut weights = BTreeMap::new();
    for symbol in symbols {
        let weight = raw.get(symbol).and_then(Value::as_f64).unwrap_or(0.0);
        if !weight.is_finite() || weight < 0.0 {
            return Err(EngineRuntimeError::InvalidAllocation(format!(
                "invalid long-only weight for {symbol}"
            )));
        }
        weights.insert(symbol.clone(), weight);
    }
    let gross = weights.values().sum::<f64>();
    if gross <= 0.0 || gross > 1.0 + 1e-12 {
        return Err(EngineRuntimeError::InvalidAllocation(format!(
            "fixed weight gross exposure must be in (0, 1], got {gross}"
        )));
    }
    Ok(weights)
}

pub(super) fn request_schedule(
    request: &EngineRequestV2,
    labels: &[String],
    op: &str,
) -> Result<Vec<bool>, EngineRuntimeError> {
    match op {
        "calendar.every_session" | "every_session" => return Ok(vec![true; labels.len()]),
        "calendar.first_session" => return Ok((0..labels.len()).map(|i| i == 0).collect()),
        _ => {}
    }
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
        .map_err(EngineRuntimeError::InvalidRequest)?;
    let calendar = calendars.first().ok_or_else(|| EngineRuntimeError::InvalidRequest("missing asset calendar".into()))?;
    if calendars.iter().any(|other| other != calendar) {
        return Err(EngineRuntimeError::InvalidRequest("shared schedule requires one common exchange calendar".into()));
    }
    if !matches!(op, "calendar.weekday" | "calendar.month_nth_trading_day") {
        return crate::calendar_schedule::boundary_flags(labels, op, calendar)
            .map_err(EngineRuntimeError::InvalidBundle);
    }
    crate::calendar_schedule::scheduled_flags(labels, &request.strategy.decision_plan.rebalance["trigger"], calendar)
        .map_err(EngineRuntimeError::InvalidBundle)
}

pub(super) fn accounting_config(
    request: &EngineRequestV2,
) -> Result<AccountingConfig, EngineRuntimeError> {
    let fill_model = &request.simulation.fill_model;
    let cost = fill_model.get("cost").ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("simulation.fill_model.cost is required".to_string())
    })?;
    let crate::fill_terms::ExecutionCosts { cost_rate, short_borrow_rate_annual, borrow_day_count } =
        crate::fill_terms::ExecutionCosts::parse(cost)
            .map_err(|e| EngineRuntimeError::InvalidRequest(e.to_string()))?;
    let risk = &request.simulation.risk;
    let max_gross_exposure = risk
        .get("max_gross_exposure")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.risk.max_gross_exposure is required".to_string(),
            )
        })?;
    let allow_short = risk
        .get("allow_short")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.risk.allow_short is required".to_string(),
            )
        })?;
    let metric_time_unit = request
        .outputs
        .metricstracker
        .get("time_unit")
        .and_then(Value::as_u64)
        .unwrap_or(252) as usize;
    if metric_time_unit == 0 {
        return Err(EngineRuntimeError::InvalidRequest(
            "outputs.metricstracker.time_unit must be positive".to_string(),
        ));
    }
    let metric_risk_free_rate = request
        .outputs
        .metricstracker
        .get("risk_free_rate")
        .and_then(Value::as_f64)
        .unwrap_or(0.04);
    if !metric_risk_free_rate.is_finite() {
        return Err(EngineRuntimeError::InvalidRequest(
            "outputs.metricstracker.risk_free_rate must be finite".to_string(),
        ));
    }
    Ok(AccountingConfig {
        starting_equity: request.simulation.account.starting_balance,
        cost_rate,
        max_gross_exposure,
        allow_short,
        short_borrow_rate_annual,
        borrow_day_count,
        metric_time_unit,
        metric_risk_free_rate,
        session_label_by_event_time: Default::default(),
        risk_gates: AccountingRiskGateConfig {
            max_positions: risk
                .get("max_positions")
                .and_then(Value::as_u64)
                .map(|value| value as usize),
            max_daily_loss: risk.get("max_daily_loss").and_then(Value::as_f64),
            max_order_size: risk.get("max_order_size").and_then(Value::as_f64),
            max_drawdown: risk.get("max_drawdown").and_then(Value::as_f64),
            gate_action: risk
                .get("gate_action")
                .and_then(Value::as_str)
                .map(str::to_string),
            reduce_exposure_factor: risk.get("reduce_exposure_factor").and_then(Value::as_f64),
        },
        simulated_venue: simulated_venue_config(request)?,
        simulated_account: simulated_account_config(request)?,
    })
}

pub(super) fn simulated_venue_config(
    request: &EngineRequestV2,
) -> Result<crate::simulation::SimulatedVenueConfig, EngineRuntimeError> {
    let max_fill_fraction = request
        .simulation
        .fill_model
        .get("liquidity")
        .and_then(|value| value.get("max_fill_fraction"))
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.liquidity.max_fill_fraction is required".to_string(),
            )
        })?;
    let min_order_delta = request
        .simulation
        .fill_model
        .get("min_order_delta")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.min_order_delta is required".to_string(),
            )
        })?;
    let time_in_force = match request
        .simulation
        .fill_model
        .get("time_in_force")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.time_in_force is required".to_string(),
            )
        })? {
        "gtc" => crate::simulation::TimeInForce::Gtc,
        "ioc" => crate::simulation::TimeInForce::Ioc,
        "fok" => crate::simulation::TimeInForce::Fok,
        "day" => crate::simulation::TimeInForce::Day,
        other => {
            return Err(EngineRuntimeError::InvalidRequest(format!(
                "unsupported simulation.fill_model.time_in_force: {other}"
            )))
        }
    };
    let atomic_batch = request
        .simulation
        .fill_model
        .get("atomic_batch")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.atomic_batch is required".to_string(),
            )
        })?;
    Ok(crate::simulation::SimulatedVenueConfig {
        max_fill_fraction,
        min_order_delta,
        time_in_force,
        atomic_batch,
    })
}

pub(super) fn simulated_account_config(
    request: &EngineRequestV2,
) -> Result<crate::simulation::SimulatedAccountConfig, EngineRuntimeError> {
    if request.simulation.account.account_type == crate::engine_request::AccountType::UsdtPerpetual
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "perpetual_account_cannot_use_normalized_margin".into(),
        ));
    }
    let is_cash =
        request.simulation.account.account_type == crate::engine_request::AccountType::Cash;
    let maintenance_margin_ratio = request
        .simulation
        .fill_model
        .get("margin")
        .and_then(|value| value.get("maintenance_margin_ratio"))
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.margin.maintenance_margin_ratio is required".to_string(),
            )
        })?;
    let allow_short_borrow = request
        .simulation
        .risk
        .get("allow_short")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.risk.allow_short is required".to_string(),
            )
        })?;
    Ok(crate::simulation::SimulatedAccountConfig {
        account_type: if is_cash {
            crate::simulation::SimulatedAccountType::Cash
        } else {
            crate::simulation::SimulatedAccountType::Margin
        },
        leverage_limit: request.simulation.account.leverage_limit,
        initial_margin_ratio: if is_cash {
            1.0
        } else {
            1.0 / request.simulation.account.leverage_limit
        },
        maintenance_margin_ratio,
        allow_short_borrow,
        settlement_days: request.simulation.venue.settlement_days,
    })
}

#[cfg(test)]
mod wave1_quarter_calendar {
    fn rebalance_flags(labels: &[String], trigger: &str) -> Result<Vec<bool>, String> {
        use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
        crate::calendar_schedule::boundary_flags(labels, trigger, &ExchangeCalendar::new(ExchangeCalendarId::Xnys))
    }

    #[test]
    fn official_session_boundaries_and_midquarter_window() {
        let dates = ["2024-03-27", "2024-03-28", "2024-04-01", "2024-04-02"].map(str::to_owned);
        // Starting a slice in March does not make it a quarter boundary.
        assert_eq!(rebalance_flags(&dates, "calendar.quarter_start").unwrap(), [false, false, true, false]);
        // End of an input slice alone supplies no evidence of quarter end.
        assert_eq!(rebalance_flags(&dates, "calendar.quarter_end").unwrap(), [false, true, false, false]);
    }
    #[test]
    fn malformed_or_non_increasing_official_sessions_are_rejected() {
        for labels in [
            ["2024-03-28", "2024-03-28"],
            ["2024-04-01", "2024-03-28"],
            ["2024-03-28", "not-a-session"],
        ] {
            for trigger in ["calendar.month_start", "calendar.month_end", "calendar.quarter_start", "calendar.quarter_end", "calendar.year_start", "calendar.year_end"] {
                assert!(rebalance_flags(&labels.map(str::to_owned), trigger).is_err());
            }
        }
    }

}

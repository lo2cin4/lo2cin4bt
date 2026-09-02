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
    frame: &DataFrame,
) -> Result<Vec<String>, EngineRuntimeError> {
    time_strings(
        frame,
        &bundle.time_column,
        bundle.execution_stream.row_key_kind,
    )
}

pub(super) fn validate_available_timeline(
    frame: &DataFrame,
    event_times: &[String],
    available_time_column: &str,
) -> Result<(), EngineRuntimeError> {
    let available_times = time_strings(
        frame,
        available_time_column,
        MarketDataIndexKind::EventTimestamp,
    )?;
    if event_times.len() != available_times.len() {
        return Err(EngineRuntimeError::MarketData(
            "event timestamps and available timestamps have different lengths".to_string(),
        ));
    }
    let mut previous = None;
    for (event_time, available_time) in event_times.iter().zip(available_times) {
        let event = parse_utc_nanos(event_time)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        let available = parse_utc_nanos(&available_time)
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
    frame: &DataFrame,
) -> Result<(), EngineRuntimeError> {
    config.session_label_by_event_time = bundle_session_label_map(bundle, frame)?;
    Ok(())
}

pub(super) fn attach_timeline_session_labels(
    config: &mut TimelineAccountingConfig,
    bundle: &RuntimeMarketDataBundle,
    frame: &DataFrame,
) -> Result<(), EngineRuntimeError> {
    config.session_label_by_event_time = bundle_session_label_map(bundle, frame)?;
    Ok(())
}

pub(super) fn bundle_session_label_map(
    bundle: &RuntimeMarketDataBundle,
    frame: &DataFrame,
) -> Result<BTreeMap<String, String>, EngineRuntimeError> {
    let event_times = time_strings(
        frame,
        &bundle.time_column,
        bundle.execution_stream.row_key_kind,
    )?;
    let session_labels = match bundle.execution_stream.row_key_kind {
        MarketDataIndexKind::SessionLabel => event_times.clone(),
        MarketDataIndexKind::EventTimestamp => {
            let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
            let timeline_keys = time_strings(
                &timeline,
                &bundle.time_column,
                MarketDataIndexKind::EventTimestamp,
            )?;
            if timeline_keys != event_times {
                return Err(EngineRuntimeError::MarketData(
                    "execution_timeline row keys do not match OHLCV row keys".to_string(),
                ));
            }
            session_label_strings(
                &timeline,
                &bundle
                    .execution_stream
                    .timestamp_semantics
                    .session_label_column,
            )?
        }
    };
    if event_times.len() != session_labels.len() {
        return Err(EngineRuntimeError::MarketData(
            "event timestamps and session labels have different lengths".to_string(),
        ));
    }
    let mut result = BTreeMap::new();
    for (event_time, session_label) in event_times.into_iter().zip(session_labels) {
        if result
            .insert(event_time.clone(), session_label.clone())
            .is_some()
        {
            return Err(EngineRuntimeError::MarketData(format!(
                "duplicate event timestamp while building session map: {event_time}"
            )));
        }
    }
    Ok(result)
}

pub(super) fn time_strings(
    frame: &DataFrame,
    time_column: &str,
    index_kind: MarketDataIndexKind,
) -> Result<Vec<String>, EngineRuntimeError> {
    let source = frame
        .column(time_column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if source.dtype() != &DataType::String {
        return Err(EngineRuntimeError::MarketData(format!(
            "row-key column {time_column} must use the v2 String transport"
        )));
    }
    let values = source
        .str()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    values
        .iter()
        .map(|value| {
            let value = value
                .ok_or_else(|| EngineRuntimeError::MarketData("invalid Time value".to_string()))?;
            match index_kind {
                MarketDataIndexKind::SessionLabel if valid_runtime_session_label(value) => {
                    Ok(value.to_string())
                }
                MarketDataIndexKind::SessionLabel => Err(EngineRuntimeError::MarketData(
                    "session_label Time values must use canonical YYYY-MM-DD strings".to_string(),
                )),
                MarketDataIndexKind::EventTimestamp => normalize_utc_timestamp(value),
            }
        })
        .collect()
}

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

pub(super) fn session_label_strings(
    frame: &DataFrame,
    session_label_column: &str,
) -> Result<Vec<String>, EngineRuntimeError> {
    let column = frame
        .column(session_label_column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if column.dtype() != &DataType::String {
        return Err(EngineRuntimeError::MarketData(format!(
            "session label column {session_label_column} must use the v2 String transport"
        )));
    }
    let values = column
        .str()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    values
        .iter()
        .map(|value| {
            value
                .filter(|value| valid_runtime_session_label(value))
                .map(str::to_string)
                .ok_or_else(|| EngineRuntimeError::MarketData("invalid session label".to_string()))
        })
        .collect()
}

pub(super) fn close_prices(
    frame: &DataFrame,
    symbols: &[String],
) -> Result<Vec<Vec<f64>>, EngineRuntimeError> {
    symbols
        .iter()
        .map(|symbol| {
            let casted = frame
                .column(symbol)
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
                .cast(&DataType::Float64)
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
            casted
                .f64()
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
                .iter()
                .map(|value| {
                    value
                        .filter(|value| value.is_finite() && *value > 0.0)
                        .ok_or_else(|| {
                            EngineRuntimeError::MarketData(format!(
                                "close table contains invalid price for {symbol}"
                            ))
                        })
                })
                .collect()
        })
        .collect()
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

pub(super) fn rebalance_flags(
    dates: &[String],
    trigger: &str,
) -> Result<Vec<bool>, EngineRuntimeError> {
    let mut flags = vec![false; dates.len()];
    for (index, date) in dates.iter().enumerate() {
        let month = date.get(..7).unwrap_or(date.as_str());
        let year = date.get(..4).unwrap_or(date.as_str());
        flags[index] = match trigger {
            "calendar.every_session" | "every_session" => true,
            "calendar.first_session" => index == 0,
            "calendar.month_start" => {
                index == 0
                    || month
                        != dates[index - 1]
                            .get(..7)
                            .unwrap_or(dates[index - 1].as_str())
            }
            "calendar.month_end" => {
                index + 1 == dates.len()
                    || month
                        != dates[index + 1]
                            .get(..7)
                            .unwrap_or(dates[index + 1].as_str())
            }
            "calendar.year_start" => {
                index == 0
                    || year
                        != dates[index - 1]
                            .get(..4)
                            .unwrap_or(dates[index - 1].as_str())
            }
            "calendar.year_end" => {
                index + 1 == dates.len()
                    || year
                        != dates[index + 1]
                            .get(..4)
                            .unwrap_or(dates[index + 1].as_str())
            }
            other => {
                return Err(EngineRuntimeError::UnsupportedProfile(format!(
                    "unsupported rebalance trigger {other}"
                )))
            }
        };
    }
    Ok(flags)
}

pub(super) fn accounting_config(
    request: &EngineRequestV2,
) -> Result<AccountingConfig, EngineRuntimeError> {
    let fill_model = &request.simulation.fill_model;
    let cost = fill_model.get("cost").ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("simulation.fill_model.cost is required".to_string())
    })?;
    let transaction_cost = cost
        .get("transaction_cost")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.cost.transaction_cost is required".to_string(),
            )
        })?;
    let slippage = cost
        .get("slippage")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.cost.slippage is required".to_string(),
            )
        })?;
    let cost_rate = transaction_cost + slippage;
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
    let short_borrow_rate_annual = cost
        .get("short_borrow_rate_annual")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.cost.short_borrow_rate_annual is required".to_string(),
            )
        })?;
    let borrow_day_count = cost
        .get("borrow_day_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "simulation.fill_model.cost.borrow_day_count is required".to_string(),
            )
        })? as u32;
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
        session_label_by_event_time: BTreeMap::new(),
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

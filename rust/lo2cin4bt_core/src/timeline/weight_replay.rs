//! Optional restart verification for the long-only, daily weight account.
//! Carry only the prior close into a new ledger. The full run retains its
//! global position IDs. Each partition has an independent local namespace.
use super::checkpoint_sources::TimelineExecutionInput;
use super::*;

fn reject(message: &str) -> TimelineAccountingError {
    TimelineAccountingError::InvalidCheckpointSource(message.to_owned())
}

pub(crate) fn period(value: &Value) -> Result<Option<u32>, String> {
    if value.is_null() {
        return Ok(None);
    }
    let years = value["calendar_years"]
        .as_u64()
        .filter(|n| (1..=5).contains(n));
    if value["version"] != 1 || value.as_object().is_none_or(|m| m.len() != 2) || years.is_none() {
        return Err(
            "outputs.weight_receipts requires version 1 and calendar_years in 1..=5".into(),
        );
    }
    Ok(years.map(|v| v as u32))
}

pub(crate) fn verify_restarts(
    input: &TimelineExecutionInput,
    years: u32,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize),
) -> Result<Value, TimelineAccountingError> {
    let TimelineExecutionInput::Sequential { config, source } = input else {
        return Err(reject("scheduled checkpoints required"));
    };
    validate_config(config)?;
    if source.len() > 65536
        || config.allow_short
        || !(1..=5).contains(&years)
        || config.risk_gates.max_drawdown.is_some()
        || config.risk_gates.max_daily_loss.is_some()
    {
        return Err(reject("restart receipts require a bounded long-only daily account without path-dependent risk gates"));
    }
    let mut daily: Vec<TimelineDailyEvent> = Vec::new();
    let mut fills = Vec::new();
    let mut segments = Vec::new();
    let mut rows = source.iter().peekable();
    let mut seen = 0;
    let mut prev = None;
    let year = |row: &TimelineCheckpointInput| {
        row.date
            .get(..4)
            .and_then(|s| s.parse::<u32>().ok())
            .ok_or_else(|| reject("invalid checkpoint year"))
    };
    while let Some(initial) = rows.next() {
        if canceled() { return Err(TimelineAccountingError::Canceled); }
        let initial = initial?;
        let first_year = year(&initial)?;
        let mut checkpoints = vec![initial];
        while let Some(Ok(row)) = rows.peek() {
            if year(row)? >= first_year + years {
                break;
            }
            checkpoints.push(rows.next().unwrap()?);
        }
        for row in &checkpoints {
            validate_checkpoint(row, config)?;
            let key = (row.date.clone(), phase_rank(&row.phase)?);
            if prev.as_ref().is_some_and(|p| p >= &key) {
                return Err(reject("restart checkpoints must be strictly ordered"));
            }
            prev = Some(key);
        }
        seen += checkpoints.len();
        let prior = daily.last();
        let mut local = (**config).clone();
        if let Some(last) = prior {
            local.starting_equity = last.equity_after_trade;
        }
        let result = execute_from_close(
            std::sync::Arc::new(local),
            checkpoints.len(),
            checkpoints.into_iter().map(Ok),
            canceled,
            progress,
            &mut |_| Ok(()),
            false,
            prior,
        )?;
        let ledger = result.ledger.into_inline()?;
        segments.push(
            json!({"year":first_year,"prior_close":prior,"opening_equity":result.start_equity,
            "final_equity":result.final_equity,"first_fill":fills.len(),"fills":ledger.fills.len(),
            "first_day":daily.len(),"days":result.daily_events.len()}),
        );
        daily.extend(result.daily_events);
        fills.extend(ledger.fills);
    }
    if seen != source.len() || daily.is_empty() {
        return Err(reject("checkpoint count differs"));
    }
    Ok(
        json!({"schema_version":"portfolio_weight_receipts.v1","calendar_years":years,
        "position_id_scope":"segment","segments":segments,"daily":daily,"fills":fills}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn receipt_settings_are_closed() {
        assert_eq!(period(&Value::Null), Ok(None));
        assert_eq!(
            period(&json!({"version":1,"calendar_years":2})),
            Ok(Some(2))
        );
        assert!(period(&json!({"version":1,"calendar_years":0})).is_err());
        assert!(period(&json!({"version":1,"calendar_years":1,"weights":{"A":1}})).is_err());
    }
}

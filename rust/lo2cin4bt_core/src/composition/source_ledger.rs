//! The only adapter from the shared asset ledger to pooled trade outcomes.
//! Timestamps require the source's formal execution-time resolver: a date or
//! bar-close key must not silently become an open fill's actual timestamp.

use super::{ClosedAssetTrade, CompositionError};
use crate::trade_ledger::{validate_ledger_tables, LedgerTableView};

pub fn closed_trades_from_ledger(
    candidate_id: &str,
    ledger: LedgerTableView<'_>,
    resolve_execution_time: &dyn Fn(&str, &str) -> Result<i64, String>,
) -> Result<Vec<ClosedAssetTrade>, CompositionError> {
    let error = |message: String| CompositionError::Source {
        source_id: candidate_id.to_owned(),
        message,
    };
    if candidate_id.is_empty() {
        return Err(error(
            "source ledger requires an exact candidate identity".into(),
        ));
    }
    crate::candidate_identity::parse_candidate_id(candidate_id)
        .map_err(|e| error(e.to_string()))?;
    for row in ledger
        .cycles
        .iter()
        .chain(ledger.fills)
        .chain(ledger.summary)
        .chain(ledger.pnl.unwrap_or(&[]))
    {
        if row.get("Backtest_id").and_then(serde_json::Value::as_str) != Some(candidate_id) {
            return Err(error("source ledger candidate identity mismatch".into()));
        }
    }
    validate_ledger_tables(ledger).map_err(|e| error(e.to_string()))?;
    ledger
        .cycles
        .iter()
        .filter(|row| row["Status"] == "closed")
        .map(|row| {
            let text = |key: &str| row[key].as_str().expect("validated ledger text");
            let entry =
                resolve_execution_time(text("Entry_time"), text("Entry_phase")).map_err(&error)?;
            let exit =
                resolve_execution_time(text("Exit_time"), text("Exit_phase")).map_err(&error)?;
            if exit < entry {
                return Err(error(
                    "source ledger exit precedes entry after time resolution".into(),
                ));
            }
            Ok(ClosedAssetTrade {
                trade_id: text("Trade_id").to_string(),
                asset: text("Asset").to_string(),
                entry_time_ms: entry,
                exit_time_ms: exit,
                net_return: row["Net_return"].as_f64().expect("validated finite return"),
            })
        })
        .collect()
}

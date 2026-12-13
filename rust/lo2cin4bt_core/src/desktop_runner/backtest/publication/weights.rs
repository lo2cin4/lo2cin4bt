//! Candidate-indexed decision evidence, committed with the managed result.
//! Financial values come from validated summaries, never a second calculation.
use super::{checkpoint, error, Path, Value};
use rusqlite::{params, Connection};

pub(super) fn write(
    path: &Path,
    matrix: &Value,
    decisions: &Value,
    keyed: bool,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let rows = matrix["rows"]
        .as_array()
        .ok_or("Missing weight summaries")?;
    if (keyed && decisions.as_object().is_none_or(|m| m.len() != rows.len()))
        || (!keyed && rows.len() != 1)
    {
        return Err("Weight decision candidate set differs".into());
    }
    std::fs::File::create_new(path).map_err(error)?;
    let mut db = Connection::open(path).map_err(error)?;
    let tx = db.transaction().map_err(error)?;
    tx.execute_batch(
        "PRAGMA user_version=1;
        CREATE TABLE candidates(
            candidate_id TEXT PRIMARY KEY NOT NULL, params_json TEXT NOT NULL,
            result_hash TEXT NOT NULL, cagr REAL NOT NULL, sharpe REAL NOT NULL,
            max_drawdown REAL NOT NULL);
        CREATE TABLE decisions(
            candidate_id TEXT NOT NULL REFERENCES candidates(candidate_id),
            ordinal INTEGER NOT NULL, payload_json TEXT NOT NULL,
            PRIMARY KEY(candidate_id,ordinal)) WITHOUT ROWID;",
    )
    .map_err(error)?;
    {
        let mut insert = tx
            .prepare("INSERT INTO decisions VALUES (?1,?2,?3)")
            .map_err(error)?;
        for row in rows {
            checkpoint(canceled)?;
            let id = row["strategy_id"]
                .as_str()
                .ok_or("Missing weight candidate")?;
            let audit = if keyed { &decisions[id] } else { decisions };
            tx.execute(
                "INSERT INTO candidates VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    id,
                    row["semantic_combo"].to_string(),
                    row["result_validation"]["result_hash"].as_str(),
                    row["cagr"].as_f64(),
                    row["sharpe"].as_f64(),
                    row["max_drawdown"].as_f64()
                ],
            )
            .map_err(error)?;
            for (ordinal, decision) in audit
                .as_array()
                .ok_or("Missing weight decisions")?
                .iter()
                .enumerate()
            {
                checkpoint(canceled)?;
                insert
                    .execute(params![
                        id,
                        i64::try_from(ordinal).map_err(error)?,
                        decision.to_string()
                    ])
                    .map_err(error)?;
            }
        }
    }
    tx.commit().map_err(error)?;
    db.close().map_err(|(_, err)| error(err))
}

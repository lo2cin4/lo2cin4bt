//! Perpetual detail tabs use the same page and verification boundary as cash.
use super::{error, text, Page, Query, Source};
use serde_json::{json, Value};

pub(super) fn read(src: &Source, page: &Page, mut query: Query) -> Result<Value, String> {
    let allowed: &[&str] = match src.section {
        "perpetual_orders" => &["order_id"],
        "perpetual_fills" => &["order_id", "cycle_id", "fill_id"],
        "perpetual_trade_cycles" => &[
            "side",
            "completed",
            "entry_from_ns",
            "entry_to_ns",
            "min_net_realized_atoms",
            "sort_by",
        ],
        "perpetual_valuation_series" => &["time_ns"],
        "perpetual_account_history" => &[],
        _ => return Err("Unknown perpetual section".into()),
    };
    if !query
        .iter()
        .all(|(k, v)| allowed.contains(&k.as_str()) && !v.is_empty())
    {
        return Err("Invalid perpetual filter".into());
    }
    let result = src.json(src.record("perpetual_backtest_result.v1")?)?;
    if result["candidate_id"] != src.candidate
        || result["schema_version"] != "perpetual_backtest_result.v1"
    {
        return Err("Invalid perpetual result".into());
    }
    if result["result_materialization"] == "summary_only" {
        return Ok(json!({"available":false,"reason":"detail_not_retained","rows":[]}));
    }
    let record = src.record(&format!("{}.v1", src.section))?;
    let reference = &result["artifacts"][src.section];
    if reference["sha256"] != record["content_hash"]
        || reference["row_count"] != record["row_count"]
        || crate::saved_result_path::snapshot_relative(text(&reference["path"])?, src.run)
            .as_deref()
            != record["relative_path"].as_str()
    {
        return Err("Perpetual table identity differs".into());
    }
    let table = src.table(record)?;
    let global = table.total;
    let sort = query.remove("sort_by").unwrap_or_else(|| "native".into());
    let sort_key = match sort.as_str() {
        "native" => None,
        "entry_asc" | "entry_desc" => Some("entry_time_ns"),
        "net_realized_asc" | "net_realized_desc" => Some("net_realized_atoms"),
        _ => return Err("Invalid perpetual sort".into()),
    };
    let direct = query.is_empty() && sort_key.is_none();
    let mut total = if direct { global } else { 0 };
    let mut values = Vec::new();
    let mut sorted = Vec::new();
    table.scan(direct.then_some(page), |_, row| {
        if row.get("Backtest_id")? != src.candidate {
            return Err("Perpetual row owner differs".into());
        }
        let number = |key| text(&row.get(key)?)?.parse::<i64>().map_err(error);
        for (k, v) in &query {
            let filter = || v.parse::<i64>().map_err(error);
            let matches = match k.as_str() {
                "entry_from_ns" => number("entry_time_ns")? >= filter()?,
                "entry_to_ns" => number("entry_time_ns")? <= filter()?,
                "min_net_realized_atoms" => number("net_realized_atoms")? >= filter()?,
                "completed" => row.get("completed")? == v.parse::<bool>().map_err(error)?,
                "cycle_id" => row.get("open_cycle_id")? == *v || row.get("close_cycle_id")? == *v,
                "time_ns" => {
                    row.get("event_time_ns")? == *v || row.get("observation_time_ns")? == *v
                }
                _ => row.get(k)? == *v,
            };
            if !matches {
                return Ok(());
            }
        }
        if let Some(key) = sort_key {
            if sorted.len() >= 50_000 {
                return Err("perpetual_query_budget".into());
            }
            sorted.push((number(key)?, row.value()?));
        } else if direct || page.includes(total) {
            values.push(row.value()?);
        }
        if !direct {
            total += 1;
        }
        Ok(())
    })?;
    if sort_key.is_some() {
        let desc = sort.ends_with("_desc");
        sorted.sort_by(|a, b| if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) });
        values.extend(
            sorted
                .into_iter()
                .skip(page.offset)
                .take(page.size)
                .map(|(_, row)| row),
        );
    }
    let account = &result["execution_spec"]["account"];
    Ok(
        json!({"schema_version":"perpetual_detail_page.v1","result_type":"usdt_perpetual","available":true,
        "run_id":src.run,"candidate_id":src.candidate,"section":src.section,"rows":values,
        "scales":account["scales"],"currency":account["identity"]["base_currency"],
        "pagination":{"offset":page.offset,"row_count":total,"global_row_count":global,"page_size":page.size,
            "next_cursor":page.next(total),"has_next":page.end()<total,"stable_order":sort},
        "source":{"artifact_hash":record["content_hash"]}}),
    )
}

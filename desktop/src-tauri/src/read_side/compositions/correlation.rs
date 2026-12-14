//! Check the shape and source bindings of the authenticated daily diagnostics.
//! Financial values are produced exclusively by the composition engine.
use serde_json::Value;

pub(super) fn validate(matrix: &Value, body: &Value, analysis: bool) -> Option<()> {
    let k = body["identities"].as_array()?.len();
    let n = matrix["overlap_return_count"].as_u64()?;
    let intervals = if analysis {
        body["return_interval_count"].as_u64()?
    } else {
        body["observation_count"].as_u64()?.checked_sub(1)?
    };
    if matrix["schema_version"] != "composition_correlation_matrix.v1"
        || matrix["effective_strategy_count_method"] != "1 / sum(w_i^2)"
        || !(2..=32).contains(&k)
        || body["weights_bps"].as_array()?.len() != k
        || n > intervals
        || (body["aligned_period"]["seconds"] == 86_400 && n != intervals)
        || !(1.0..=k as f64 + 1e-12).contains(&matrix["effective_strategy_count"].as_f64()?)
    {
        return None;
    }
    let mut pairs = 0;
    for key in ["pearson", "spearman", "drawdown"] {
        let grid = matrix[key].as_array()?;
        if grid.len() != k {
            return None;
        }
        for (i, row) in grid.iter().enumerate() {
            let cells = row.as_array()?;
            if cells.len() != k {
                return None;
            }
            for (j, cell) in cells.iter().enumerate() {
                if cell != &grid[j][i] {
                    return None;
                }
                if !cell.is_null() {
                    let value = cell.as_f64()?;
                    if n < 2
                        || !(-1.0..=1.0).contains(&value)
                        || (i == j && value != 1.0)
                        || cells[i].is_null()
                        || grid[j][j].is_null()
                    {
                        return None;
                    }
                    if key == "pearson" && i < j {
                        pairs += 1;
                    }
                }
            }
        }
    }
    let ratio = matrix.get("diversification_ratio")?;
    if !ratio.is_null() && (n < 2 || ratio.as_f64()? < 0.0) {
        return None;
    }
    let mean = matrix.get("average_pairwise_correlation")?;
    if matrix["valid_pair_count"].as_u64()? != pairs || mean.is_null() != (pairs == 0) {
        return None;
    }
    for key in ["min_pairwise_correlation", "max_pairwise_correlation"] {
        let pair = matrix.get(key)?;
        if pairs == 0 {
            pair.as_null()?;
        } else {
            let a = usize::try_from(pair["left"].as_u64()?).ok()?;
            let b = usize::try_from(pair["right"].as_u64()?).ok()?;
            if a >= b || b >= k || pair["value"].as_f64()? != matrix["pearson"][a][b].as_f64()? {
                return None;
            }
        }
    }
    if pairs > 0 {
        let low = matrix["min_pairwise_correlation"]["value"].as_f64()?;
        let high = matrix["max_pairwise_correlation"]["value"].as_f64()?;
        if !(low - 1e-12..=high + 1e-12).contains(&mean.as_f64()?) {
            return None;
        }
    }
    Some(())
}

#[cfg(test)]
mod tests;

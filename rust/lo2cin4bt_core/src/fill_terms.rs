//! Cash and normalized-equity fill terms, before conversion into ledger rates.
use serde_json::Value;

pub(crate) struct FillError {
    pub field: &'static str,
    pub requirement: &'static str,
}

impl std::fmt::Display for FillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "simulation.fill_model.{} {}",
            self.field, self.requirement
        )
    }
}

fn nonnegative(value: &Value, field: &'static str) -> Result<f64, FillError> {
    value
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .ok_or(FillError {
            field,
            requirement: "must be a finite non-negative number",
        })
}

fn fraction(value: &Value, field: &'static str) -> Result<(), FillError> {
    if value.as_f64().is_some_and(|v| v > 0.0 && v <= 1.0) {
        return Ok(());
    }
    Err(FillError {
        field,
        requirement: "must be in (0, 1]",
    })
}

pub(crate) struct ExecutionCosts {
    pub cost_rate: f64,
    pub short_borrow_rate_annual: f64,
    pub borrow_day_count: u32,
}

impl ExecutionCosts {
    pub fn parse(cost: &Value) -> Result<Self, FillError> {
        let fee = nonnegative(&cost["transaction_cost"], "cost.transaction_cost")?;
        let slippage = nonnegative(&cost["slippage"], "cost.slippage")?;
        let cost_rate = fee + slippage;
        if !cost_rate.is_finite() {
            return Err(FillError {
                field: "cost",
                requirement: "combined execution cost exceeds the numeric range",
            });
        }
        let short_borrow_rate_annual = nonnegative(
            &cost["short_borrow_rate_annual"],
            "cost.short_borrow_rate_annual",
        )?;
        let borrow_day_count = cost["borrow_day_count"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|v| *v != 0)
            .ok_or(FillError {
                field: "cost.borrow_day_count",
                requirement: "must be a positive 32-bit day count",
            })?;
        Ok(Self {
            cost_rate,
            short_borrow_rate_annual,
            borrow_day_count,
        })
    }
}

pub(crate) fn validate(fill: &Value) -> Result<(), FillError> {
    ExecutionCosts::parse(&fill["cost"])?;
    nonnegative(&fill["min_order_delta"], "min_order_delta")?;
    fraction(
        &fill["margin"]["maintenance_margin_ratio"],
        "margin.maintenance_margin_ratio",
    )?;
    fraction(
        &fill["liquidity"]["max_fill_fraction"],
        "liquidity.max_fill_fraction",
    )?;
    if !matches!(
        fill["time_in_force"].as_str(),
        Some("gtc" | "ioc" | "fok" | "day")
    ) {
        return Err(FillError {
            field: "time_in_force",
            requirement: "must be gtc, ioc, fok or day",
        });
    }
    if !fill["atomic_batch"].is_boolean() {
        return Err(FillError {
            field: "atomic_batch",
            requirement: "must be an explicit boolean",
        });
    }
    Ok(())
}

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const CONTRACT: &str = "strategy_composition.v1";
pub const MAX_SOURCES: usize = 32;
pub const MAX_SOURCE_POINTS: usize = 2_000_000;
pub const MAX_ALIGNED_POINTS: usize = 250_000;
pub const STARTING_INDEX: f64 = 100.0;
pub const ANALYSIS_CONTRACT: &str = "strategy_composition_analysis.v2";

#[derive(Debug, Error)]
pub enum CompositionError {
    #[error("composition preflight: {0}")]
    Preflight(String),
    #[error("composition source {source_id}: {message}")]
    Source { source_id: String, message: String },
    #[error("composition accounting reconciliation: {0}")]
    Reconciliation(String),
    #[error("composition cancelled")]
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SourceIdentity {
    pub run_id: String,
    pub candidate_id: String,
    pub result_hash: String,
    pub parameter_hash: String,
    pub data_version: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SamplingPeriod {
    /// Fixed UTC boundaries. Calendar closures require explicit carry evidence.
    Fixed { seconds: u32 },
    /// Month boundaries, not an approximation of a month as 30 days.
    CalendarMonths { months: u32 },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AllocationMode {
    InitialOnly,
    Periodic,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RebalanceSchedule {
    EveryObservation,
    Daily,
    Monthly,
    Quarterly,
    Yearly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompositionConfig {
    pub schema_version: String,
    pub mode: AllocationMode,
    pub rebalance_schedule: Option<RebalanceSchedule>,
    /// Fee on absolute purchases PLUS redemptions of strategy NAV units.
    /// Component costs already in NAV are never charged again.
    pub rebalance_fee_bps: u32,
    pub risk_free_rate_annual: f64,
    pub rolling_window: usize,
    /// Selected rolling pairs; full-period matrix still covers every pair.
    #[serde(default)]
    pub rolling_pairs: Vec<[usize; 2]>,
    /// Only unconverted return-index research is supported by this contract.
    /// A common-currency portfolio requires a separate verified FX contract.
    pub valuation_mode: ValuationMode,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValuationMode {
    UnconvertedReturnIndex,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PositionValuationBasis {
    #[default]
    MarketValue,
    SeparatePositionValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NavObservation {
    /// Actual valuation availability time, never an unadjusted bar-open label.
    pub time_ms: i64,
    /// Latest valid as-of time proved by the source's coverage/calendar.
    /// An adapter must NOT extend this to hide an unexpected data gap.
    pub valid_until_ms: i64,
    pub nav: f64,
    pub long_exposure: Option<f64>,
    pub short_exposure: Option<f64>,
    pub cash_weight: Option<f64>,
    /// Signed accrued corporate-action claims, separate from spendable cash.
    #[serde(default)]
    pub receivable_weight: Option<f64>,
    /// The position's actual contribution to NAV, not its notional exposure.
    #[serde(default)]
    pub position_value_weight: Option<f64>,
    #[serde(default)]
    pub valuation_basis: PositionValuationBasis,
    /// Signed, drifted holdings at this observation (not future targets).
    pub asset_weights: Option<BTreeMap<String, f64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedAssetTrade {
    pub trade_id: String,
    pub asset: String,
    pub entry_time_ms: i64,
    pub exit_time_ms: i64,
    pub net_return: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategySource {
    pub identity: SourceIdentity,
    pub weight_bps: u32,
    pub period: SamplingPeriod,
    pub valuation_currency: String,
    /// Source guarantees cash-flow-adjusted, after-cost, scalable NAV units.
    pub cash_flow_adjusted: bool,
    pub observations: Vec<NavObservation>,
    /// None means no proved closed-asset-trade ledger. An empty Vec means a
    /// verified ledger with zero closed trades. NAV episodes are inadmissible.
    pub closed_asset_trades: Option<Vec<ClosedAssetTrade>>,
    #[serde(default)]
    pub attribution: Option<SourceAttribution>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributionCycle {
    pub trade_id: String,
    pub asset: String,
    pub side: String,
    pub entry_time_ms: i64,
    pub exit_time_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePnl {
    pub observation_index: usize,
    pub cycle_index: usize,
    pub gross_pnl: f64,
    pub trade_cost: f64,
    pub borrow_cost: f64,
    /// Signed source funding credit/charge, separate from trade and borrow costs.
    #[serde(default)]
    pub funding_pnl: f64,
    /// New opening/addition fills only, not current market value or cost basis.
    pub entry_notional: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceAccountIncome {
    pub observation_index: usize,
    /// Signed dividend entitlement; payment itself is a balance transfer.
    pub dividend_income: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_cash_interest: Option<f64>,
    pub withholding_tax: Option<f64>,
    pub tax_policy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceAttribution {
    pub starting_nav: f64,
    pub cycles: Vec<AttributionCycle>,
    pub flows: Vec<SourcePnl>,
    #[serde(default)]
    pub account_income: Vec<SourceAccountIncome>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AttributedTrade {
    pub source_index: usize,
    pub trade_id: String,
    pub asset: String,
    pub side: String,
    pub entry_time_ms: i64,
    pub exit_time_ms: Option<i64>,
    /// closed / boundary_closed / open_at_end. Never invent a terminal fill.
    pub scope: &'static str,
    pub gross_pnl: f64,
    pub source_trade_cost: f64,
    pub source_borrow_cost: f64,
    pub source_funding_pnl: f64,
    pub net_pnl: f64,
    pub scaled_new_entry_notional: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PeriodCashAttributionRow {
    pub time_ms: i64,
    pub source_index: usize,
    pub trade_id: Option<String>,
    pub scope: &'static str,
    pub gross_pnl: f64,
    pub source_trade_cost: f64,
    pub source_borrow_cost: f64,
    pub source_funding_pnl: f64,
    pub net_pnl: f64,
    pub account_income: Option<f64>,
    pub withholding_tax: Option<f64>,
    pub tax_policy: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CashAttribution {
    pub winning_closed_count: MetricValue,
    pub losing_closed_count: MetricValue,
    pub flat_closed_count: MetricValue,
    pub average_net_pnl: MetricValue,
    pub payoff_ratio: MetricValue,
    pub source_trade_cost_total: MetricValue,
    pub source_borrow_cost_total: MetricValue,
    pub source_funding_pnl_total: MetricValue,
    pub account_dividend_net_income_total: MetricValue,
    pub account_dividend_tax_policy: &'static str,
    pub basis: &'static str,
    pub missing_sources: Vec<usize>,
    pub closed_count: usize,
    pub closed_net_pnl: MetricValue,
    pub boundary_closed_net_pnl: MetricValue,
    pub open_cycle_net_pnl: MetricValue,
    pub gross_profit: MetricValue,
    pub gross_loss: MetricValue,
    pub win_rate: MetricValue,
    pub average_profit: MetricValue,
    pub average_loss: MetricValue,
    pub profit_factor: MetricValue,
    pub outer_rebalance_fees: f64,
    pub reconciled_net_pnl: MetricValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompositionInput {
    pub config: CompositionConfig,
    pub sources: Vec<StrategySource>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AnalysisWindow {
    pub start_time_ms: i64,
    pub end_time_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalysisCalculation {
    pub schema_version: String,
    pub risk_free_rate_annual: f64,
    pub minimum_acceptable_return_annual: f64,
    pub interval_boundary: String,
    pub initial_allocation_fee_policy: String,
}

impl AnalysisCalculation {
    pub fn validate(&self) -> Result<(), CompositionError> {
        if self.schema_version != ANALYSIS_CONTRACT
            || !self.risk_free_rate_annual.is_finite()
            || self.risk_free_rate_annual <= -1.0
            || !self.minimum_acceptable_return_annual.is_finite()
            || self.minimum_acceptable_return_annual <= -1.0
            || self.interval_boundary != "left_open_right_closed"
            || self.initial_allocation_fee_policy != "no_initial_allocation_fee"
        {
            return Err(CompositionError::Preflight(
                "invalid saved analysis calculation contract".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricDefinition {
    pub formula_id: String,
    pub unit: String,
    pub basis: String,
    pub definition: String,
    pub cost_scope: String,
    pub sample_basis: String,
    #[serde(default)]
    pub sample_count: usize,
    pub producer: String,
    pub source_roles: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricValue {
    pub value: Option<f64>,
    pub unavailable_reason: Option<String>,
}

impl MetricValue {
    pub fn finite(value: f64, reason: &str) -> Self {
        if value.is_finite() {
            Self {
                value: Some(value),
                unavailable_reason: None,
            }
        } else {
            Self::unavailable(reason)
        }
    }
    pub fn unavailable(reason: &str) -> Self {
        Self {
            value: None,
            unavailable_reason: Some(reason.to_owned()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CompositionRow {
    /// Every eligible checkpoint, including zero-turnover events; no seed/terminal event.
    pub rebalance_scheduled: bool,
    pub asset_gross_weights: Option<BTreeMap<String, f64>>,
    pub time_ms: i64,
    pub equity: f64,
    pub period_return: f64,
    pub normalized_source_nav: Vec<f64>,
    pub sleeve_values: Vec<f64>,
    pub weights_after_rebalance: Vec<f64>,
    /// Cash P&L for each sleeve during this interval, before outer fees.
    pub sleeve_pnl: Vec<f64>,
    pub rebalance_fee: f64,
    pub gross_transfer_notional: f64,
    pub long_exposure: Option<f64>,
    pub short_exposure: Option<f64>,
    pub cash_weight: Option<f64>,
    pub receivable_weight: Option<f64>,
    pub position_value_weight: Option<f64>,
    pub valuation_basis: PositionValuationBasis,
    pub asset_weights: Option<BTreeMap<String, f64>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TransferRow {
    pub time_ms: i64,
    pub source_index: usize,
    pub before_value: f64,
    pub after_value: f64,
    pub cash_transfer: f64,
}

/// Indices into the ordered identities (and the overview's labelled sources).
#[derive(Debug, Clone, Copy, Serialize)]
pub struct CorrelationPair {
    pub left: usize,
    pub right: usize,
    pub value: f64,
}

/// Full common UTC days only. Each drawdown is observed at a return's end.
/// The portfolio is the constant-target-weight return series, before outer fees.
#[derive(Debug, Clone, Serialize)]
pub struct CorrelationMatrix {
    pub schema_version: &'static str,
    pub overlap_return_count: usize,
    pub pearson: Vec<Vec<Option<f64>>>,
    pub spearman: Vec<Vec<Option<f64>>>,
    pub drawdown: Vec<Vec<Option<f64>>>,
    /// Count of defined Pearson pairs with left < right, the mean's denominator.
    pub valid_pair_count: usize,
    pub average_pairwise_correlation: Option<f64>,
    pub max_pairwise_correlation: Option<CorrelationPair>,
    pub min_pairwise_correlation: Option<CorrelationPair>,
    pub diversification_ratio: Option<f64>,
    /// Weight concentration only, 1 / sum(w_i^2) using target weights.
    pub effective_strategy_count: f64,
    pub effective_strategy_count_method: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct CorrelationRow {
    pub left: usize,
    pub right: usize,
    pub sample_count: usize,
    pub pearson: MetricValue,
    pub spearman: MetricValue,
    pub joint_loss_frequency: MetricValue,
    pub joint_drawdown_frequency: MetricValue,
}

#[derive(Debug, Clone, Serialize)]
pub struct RollingCorrelationRow {
    pub time_ms: i64,
    pub left: usize,
    pub right: usize,
    pub sample_count: usize,
    pub pearson: MetricValue,
}

#[derive(Debug, Clone, Serialize)]
pub struct PooledTrade {
    pub source_index: usize,
    pub trade: ClosedAssetTrade,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeStatistics {
    pub basis: &'static str,
    pub missing_ledger_sources: Vec<usize>,
    pub included_count: usize,
    pub excluded_boundary_count: usize,
    pub win_rate: MetricValue,
    pub average_trade_return: MetricValue,
    /// Not the return of the capital-weighted portfolio.
    pub average_winning_trade_return: MetricValue,
    pub average_losing_trade_return: MetricValue,
    pub capital_weighted_profit_factor: MetricValue,
}

#[derive(Debug, Clone, Serialize)]
pub struct CalendarReturnRow {
    pub period: String,
    pub net_return: f64,
    pub interval_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompositionOutput {
    pub metric_contract_version: &'static str,
    pub metric_definitions: BTreeMap<String, MetricDefinition>,
    pub schema_version: &'static str,
    pub config: CompositionConfig,
    pub identities: Vec<SourceIdentity>,
    pub source_currencies: Vec<String>,
    pub aligned_period: SamplingPeriod,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub rows: Vec<CompositionRow>,
    pub transfers: Vec<TransferRow>,
    pub metrics: BTreeMap<String, MetricValue>,
    pub monthly_returns: Vec<CalendarReturnRow>,
    pub yearly_returns: Vec<CalendarReturnRow>,
    pub correlations: Vec<CorrelationRow>,
    pub correlation_matrix: Option<CorrelationMatrix>,
    pub rolling_correlations: Vec<RollingCorrelationRow>,
    pub cumulative_sleeve_pnl: Vec<f64>,
    pub total_rebalance_fees: f64,
    /// Covariance contribution to variance; signed and may exceed 100%.
    /// The last entry is the separately charged outer-cost contribution.
    pub variance_contributions: Vec<MetricValue>,
    pub trades: Vec<PooledTrade>,
    pub trade_statistics: TradeStatistics,
    pub attributed_trades: Vec<AttributedTrade>,
    pub cash_attribution: CashAttribution,
}

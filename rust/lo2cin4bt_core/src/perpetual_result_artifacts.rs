//! Formal tables over the existing sealed strategy execution and account journal.
//! Source/financial verification precedes publication. Public workflow admission
//! remains owned by the existing CONFIG/capability/normal-service integration.
use crate::artifact_tables::{
    shared_locator_manifest, validate_result_source_parquet, write_result_source_parquet,
};
use crate::cash_execution_matcher::{PerpetualJournalRow, PerpetualMatcherSnapshot};
use crate::engine_request::RunScopeId;
use crate::engine_runtime::EngineRuntimeError;
use crate::perpetual_execution_contract::{PerpetualExecutionReceipt, PerpetualJournalView, PerpetualSourceValidation};
use crate::cash_quantity::cash_event_sink::execution_journal::ExecutionJournal;
use crate::{EngineRequestV2, MarketDataBundleV3};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use crate::native_paths;

// Optional transport-only observation; no timing enters financial artifacts.
struct PhaseObserver<'a> {
    callback: Option<&'a dyn Fn(Value)>,
    started: Option<std::time::Instant>,
}
impl<'a> PhaseObserver<'a> {
    fn new(callback: Option<&'a dyn Fn(Value)>) -> Self {
        Self {
            callback,
            started: callback.map(|_| std::time::Instant::now()),
        }
    }
    fn prepare(&self,request:&EngineRequestV2,manifest:&MarketDataBundleV3,root:&str,phase:&str,canceled:&dyn Fn()->bool,fallback:&dyn Fn(usize))->Result<crate::perpetual_execution_contract::PreparedPerpetualExecution,EngineRuntimeError> {
        let rows=|table:&str,count:usize| {
            if let Some(callback)=self.callback {callback(json!({"stage":"backtester","phase":"source_replay","operation_phase":phase,"table_id":table,"rows_processed":count}));} else {fallback(count);}
        };
        let work=|operation:&str,state:&str| {if let Some(callback)=self.callback {callback(json!({"stage":"backtester","phase":"source_preparation_work","operation_phase":phase,"operation":operation,"state":state}));}};
        crate::perpetual_request_contract::prepare_with_control(request,manifest,root,Some(crate::runtime_market_data_view::RuntimeReplayControl {canceled,progress:&rows,phase_progress:&work}))
    }
    fn run<T, E>(
        &self,
        phase: &str,
        role: Option<&str>,
        operation: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let Some(callback) = self.callback else {
            return operation();
        };
        let origin = self.started.unwrap();
        callback(
            json!({"stage":"backtester","phase":"perpetual_operation_timing",
            "operation_phase":phase,"phase_status":"started","phase_elapsed_ms":0,
            "elapsed_ms":origin.elapsed().as_millis(),"table_role":role}),
        );
        let started = std::time::Instant::now();
        let result = operation();
        callback(
            json!({"stage":"backtester","phase":"perpetual_operation_timing",
            "operation_phase":phase,"phase_status":if result.is_ok(){"completed"}else{"failed"},
            "phase_elapsed_ms":started.elapsed().as_millis(),"elapsed_ms":origin.elapsed().as_millis(),"table_role":role}),
        );
        result
    }
}

type Row = BTreeMap<String, Value>;
struct Tables {
    rows: BTreeMap<String, ProjectionRows>,
    _lease: Option<tempfile::TempDir>,
    final_equity: f64,
    trade_summary: Value,
    first_order_ns: Option<i64>,
    first_fill_ns: Option<i64>,
    wfa_viability: Option<Value>,
    projection: ProjectionMode,
}

const VALUATION_BOUNDARY_V1: &str = "source_cut_before_later_open.v1";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProjectionMode { Legacy, SourceCut }

fn result_projection(summary: &Value) -> Result<ProjectionMode, EngineRuntimeError> {
    match summary.get("valuation_boundary_contract") {
        None if summary.get("wfa_viability").is_none() => Ok(ProjectionMode::Legacy),
        Some(Value::String(value)) if value == VALUATION_BOUNDARY_V1 => Ok(ProjectionMode::SourceCut),
        _ => Err(invalid("valuation boundary contract invalid")),
    }
}

fn cut_before_row(mode: ProjectionMode, cut_time: i64, row_time: i64, cut_seq: u64, event: &str, seal: &str) -> bool {
    if cut_time < row_time { return true; }
    if mode != ProjectionMode::SourceCut || cut_time != row_time { return false; }
    let prefix = format!("activate:{seal}::open::");
    let Some(suffix) = event.strip_prefix(&prefix) else { return false; };
    let parts: Vec<&str> = suffix.split("::").collect();
    if !(parts.len() == 1 || (parts.len() == 3 && parts[1] == "parent" && parts[2].parse::<u64>().is_ok())) { return false; }
    parts[0].parse::<u64>().is_ok_and(|sequence| sequence > cut_seq)
}

struct WfaViability {
    anchor: f64,
    days: BTreeMap<String, (f64, bool)>,
    fills: BTreeSet<String>,
}
impl WfaViability {
    fn new(anchor: f64) -> Self { Self { anchor, days: BTreeMap::new(), fills: BTreeSet::new() } }
    fn observe(&mut self, label: &str, nav: f64, held: bool) -> Result<(), EngineRuntimeError> {
        if label.is_empty() || !nav.is_finite() || nav <= 0.0 { return Err(invalid("WFA viability valuation invalid")); }
        self.days.insert(label.to_owned(), (nav, held));
        Ok(())
    }
    fn fill(&mut self, label: &str) { self.fills.insert(label.to_owned()); }
    fn finish(&self) -> Result<Value, EngineRuntimeError> {
        if self.days.is_empty() || self.fills.iter().any(|label| !self.days.contains_key(label)) { return Err(invalid("WFA viability session coverage invalid")); }
        let mut nav = vec![self.anchor];
        nav.extend(self.days.values().map(|(value, _)| *value));
        let returns = crate::metrics::nav_performance(&nav, self.days.len() as f64, 1.0, 0.0)
            .map_err(|error| invalid(error.to_string()))?.returns;
        if returns.iter().any(|r| !r.is_finite()) { return Err(invalid("WFA viability return invalid")); }
        let exposed = self.days.iter().filter(|(label, (_, held))| *held || self.fills.contains(*label)).count();
        Ok(json!({"schema_version":"perpetual_wfa_viability.v1",
            "active_executed_session_count":self.fills.len(), "exposed_session_count":exposed,
            "scored_session_count":self.days.len(), "exposure_ratio":exposed as f64 / self.days.len() as f64,
            "nonzero_return_days":returns.iter().filter(|r| r.abs() > 1e-12).count(),
            "activity_semantics":"distinct_scored_sessions_with_executed_fills",
            "exposure_semantics":"session_close_position_or_executed_fill",
            "returns_semantics":"native_session_close_returns_excluding_first_anchor"}))
    }
}

fn summary_matches(actual: &Value, expected: &Value) -> bool {
    actual == expected
}
impl std::ops::Index<&str> for Tables {
    type Output = ProjectionRows;
    fn index(&self, key: &str) -> &Self::Output {
        &self.rows[key]
    }
}
use crate::result_validator::{JsonLinesResultWriter, ResultRowSource};

enum ProjectionWriter {
    Durable(JsonLinesResultWriter),
    Scan { digest: Sha256, count: usize },
}

enum ProjectionRows {
    Durable(crate::result_validator::JsonLinesResultRows),
    Scan { digest: [u8; 32], count: usize },
}

impl ProjectionRows {
    fn row_count(&self) -> usize {
        match self {
            Self::Durable(rows) => rows.row_count(),
            Self::Scan { count, .. } => *count,
        }
    }

    fn persisted(&self) -> Result<&crate::result_validator::JsonLinesResultRows, EngineRuntimeError> {
        match self {
            Self::Durable(rows) => Ok(rows),
            Self::Scan { .. } => Err(invalid("summary rows cannot be published as full artifacts")),
        }
    }

    fn scan_digest(&self) -> Option<&[u8; 32]> {
        match self {
            Self::Scan { digest, .. } => Some(digest),
            Self::Durable(_) => None,
        }
    }
}

impl ProjectionWriter {
    fn append(&mut self, row: &BTreeMap<String, Value>) -> Result<(), EngineRuntimeError> {
        match self {
            Self::Durable(writer) => {
                writer.append(row).map_err(|error| invalid(error.to_string()))
            }
            Self::Scan { digest, count } => {
                let bytes = serde_json::to_vec(row).map_err(|error| invalid(error.to_string()))?;
                if bytes.len() > 16 * 1024 * 1024 {
                    return Err(invalid("summary table row exceeds bound"));
                }
                digest.update((bytes.len() as u64).to_be_bytes());
                digest.update(bytes);
                *count = count.checked_add(1).ok_or_else(|| invalid("summary row count overflow"))?;
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<ProjectionRows, EngineRuntimeError> {
        match self {
            Self::Durable(writer) => writer.finish().map(ProjectionRows::Durable)
                .map_err(|error| invalid(error.to_string())),
            Self::Scan { digest, count } => Ok(ProjectionRows::Scan { digest: digest.finalize().into(), count }),
        }
    }
}
const ROLES: [&str; 6] = [
    "execution_equity_curve",
    "perpetual_account_history",
    "perpetual_fills",
    "perpetual_valuation_series",
    "perpetual_orders",
    "perpetual_trade_cycles",
];

fn invalid(message: impl Into<String>) -> EngineRuntimeError {
    let message = message.into();
    if message == "canceled" {
        EngineRuntimeError::Canceled
    } else {
        EngineRuntimeError::Accounting(format!("perpetual_result: {message}"))
    }
}
pub(crate) fn hash_file(
    path: &Path,
    canceled: &dyn Fn() -> bool,
) -> Result<String, EngineRuntimeError> {
    use std::io::Read;
    let mut file = fs::File::open(path).map_err(|e| invalid(e.to_string()))?;
    let mut buffer = [0u8; 65536];
    let mut hash = Sha256::new();
    loop {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let count = file.read(&mut buffer).map_err(|e| invalid(e.to_string()))?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(format!("sha256:{:x}", hash.finalize()))
}
fn write_new(path: &Path, value: &Value) -> Result<(), EngineRuntimeError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| invalid(error.to_string()))?;
    file.write_all(&serde_json::to_vec_pretty(value).map_err(|error| invalid(error.to_string()))?)
        .map_err(|error| invalid(error.to_string()))?;
    file.sync_all().map_err(|error| invalid(error.to_string()))
}
fn artifact_root(path: &Path) -> Result<PathBuf, EngineRuntimeError> {
    let canonical = path
        .canonicalize()
        .map_err(|error| invalid(error.to_string()))?;
    // Metadata uses the ordinary Windows namespace expected by the existing
    // canonical index's managed-root checks; I/O helpers add long-path support.
    if cfg!(windows) {
        let text = canonical.to_string_lossy();
        if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
            return Ok(PathBuf::from(format!(r"\\{rest}")));
        }
        if let Some(rest) = text.strip_prefix(r"\\?\") {
            return Ok(PathBuf::from(rest));
        }
    }
    Ok(canonical)
}
pub(crate) fn check_context(
    request: &EngineRequestV2,
    run_id: &str,
) -> Result<(), EngineRuntimeError> {
    request
        .validate()
        .map_err(|error| invalid(error.to_string()))?;
    let supported_context = matches!(
        (request.workflow.workflow_id, request.workflow.run_scope),
        (
            crate::config::WorkflowId::SingleBacktest,
            RunScopeId::Single
        ) | (
            crate::config::WorkflowId::ParameterMatrix,
            RunScopeId::MatrixBatch
        ) | (
            crate::config::WorkflowId::WalkForwardAnalysis
                | crate::config::WorkflowId::RollingValidation,
            RunScopeId::ValidationTrainWindow | RunScopeId::ValidationTestWindow
        )
    );
    if request.simulation.perpetual_execution_spec.is_none() || !supported_context {
        return Err(invalid("requires canonical perpetual workflow/scope pair"));
    }
    if run_id.is_empty()
        || run_id.len() > 160
        || !run_id
            .bytes()
            .all(|value| value.is_ascii_alphanumeric() || value == b'_')
    {
        return Err(invalid("invalid storage run identity"));
    }
    if request
        .outputs
        .metricstracker
        .get("enable_metrics_analysis")
        .and_then(Value::as_bool)
        != Some(false)
        && (request
            .outputs
            .metricstracker
            .get("time_unit")
            .and_then(Value::as_u64)
            .is_none_or(|value| value == 0)
            || request
                .outputs
                .metricstracker
                .get("risk_free_rate")
                .and_then(Value::as_f64)
                .is_none_or(|value| !value.is_finite()))
        {
            return Err(invalid("invalid metrics configuration"));
        }
    Ok(())
}

fn financial_row(snapshot: &PerpetualMatcherSnapshot, candidate: &str) -> Row {
    let account = &snapshot.account;
    let value = json!({"Backtest_id":candidate,"wallet_atoms":account.wallet.to_string(),
        "position_quantity_atoms":account.quantity.to_string(),"position_basis_atoms":account.entry_basis.to_string(),
        "realized_pnl_atoms":account.realized_pnl.to_string(),"fees_atoms":account.fees.to_string(),
        "funding_net_atoms":account.funding_net.to_string(),"mark_price_atoms":account.mark.map(|value|value.to_string()),
        "unrealized_pnl_atoms":account.unrealized_pnl.to_string(),"equity_atoms":account.equity.to_string(),
        "initial_margin_atoms":account.initial_margin.to_string(),"maintenance_margin_atoms":account.maintenance_margin.to_string(),
        "available_position_margin_atoms":account.available_after_position_margin.to_string(),
        "reserved_margin_atoms":snapshot.reserved_margin.to_string(),"available_margin_atoms":snapshot.available_margin.to_string(),
        "liquidation_required":account.liquidation_required});
    value
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}
fn timestamp(time: i64) -> String {
    DateTime::<Utc>::from_timestamp_nanos(time).to_rfc3339()
}

const CYCLE_FEE_ATTRIBUTION: &str = "closed_floor_proportion_open_remainder.v1";
struct DisplayCycle {
    id: u64,
    entry_time: i64,
    side: &'static str,
    opened: i64,
    closed: i64,
    realized: i64,
    fees: i64,
    funding: i64,
}
fn add_atoms(left: i64, right: i64) -> Result<i64, EngineRuntimeError> {
    left.checked_add(right)
        .ok_or_else(|| invalid("cycle attribution overflow"))
}
impl DisplayCycle {
    fn row(
        &self,
        candidate: &str,
        exit: Option<i64>,
        snapshot: Option<&crate::perpetual_account::Snapshot>,
        config: &crate::perpetual_account::Config,
    ) -> Result<Row, EngineRuntimeError> {
        let net = add_atoms(
            self.realized
                .checked_sub(self.fees)
                .ok_or_else(|| invalid("cycle fee overflow"))?,
            self.funding,
        )?;
        let unrealized = if exit.is_some() {
            Some(0)
        } else {
            snapshot
                .filter(|snapshot| snapshot.mark.is_some())
                .map(|snapshot| snapshot.unrealized_pnl)
        };
        let total = unrealized.map(|value| add_atoms(net, value)).transpose()?;
        let value = json!({"Backtest_id":candidate,"cycle_id":self.id.to_string(),"side":self.side,
            "instrument":config.identity.instrument,"currency":config.identity.base_currency,
            "money_scale":config.scales.money_scale,"price_scale":config.scales.price_scale,"quantity_scale":config.scales.quantity_scale,
            "position_quantity_atoms":if exit.is_some() {Some("0".to_string())} else {snapshot.map(|snapshot|snapshot.quantity.to_string())},
            "position_basis_atoms":if exit.is_some() {Some("0".to_string())} else {snapshot.map(|snapshot|snapshot.entry_basis.to_string())},
            "unrealized_pnl_atoms":unrealized.map(|value|value.to_string()),"total_pnl_atoms":total.map(|value|value.to_string()),
            "valuation_unavailable_reason":if unrealized.is_none() {Some("original_account_mark_unavailable")} else {None},
            "entry_time_ns":self.entry_time.to_string(),"exit_time_ns":exit.map(|time|time.to_string()),"completed":exit.is_some(),
            "opened_quantity_atoms":self.opened.to_string(),"closed_quantity_atoms":self.closed.to_string(),
            "realized_pnl_atoms":self.realized.to_string(),"fees_atoms":self.fees.to_string(),
            "funding_atoms":self.funding.to_string(),"net_realized_atoms":net.to_string(),"fee_attribution_policy":CYCLE_FEE_ATTRIBUTION});
        Ok(value
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }
}

const CYCLE_WIN_RATE_DEFINITION: &str = "positive_net_realized_atoms_over_all_completed_cycles.v1";

fn completed_cycle_win_rate(completed: u64, winning: u64) -> (Option<f64>, Option<&'static str>) {
    if completed == 0 { (None, Some("no_completed_cycles")) }
    else { (Some(winning as f64 / completed as f64), None) }
}

const PROFIT_FACTOR_DEFINITION: &str = "completed_cycle_net_realized_atoms.v1";
const RECOVERY_FACTOR_DEFINITION: &str = "full_valuation_simple_return_over_abs_max_negative_drawdown.v1";

fn completed_profit_factor(count: u64, positive: i128, negative: i128)
    -> Result<(Option<f64>, Option<&'static str>), EngineRuntimeError> {
    let loss = negative.checked_abs().ok_or_else(|| invalid("negative magnitude overflow"))?;
    Ok(if loss == 0 {
        (None, Some(if count == 0 { "no_completed_cycles" } else { "no_losing_pnl" }))
    } else {
        let value = positive as f64 / loss as f64;
        if !value.is_finite() { return Err(invalid("non-finite profit factor")); }
        (Some(value), None)
    })
}

fn observe_ranking_equity(value: i64, peak: &mut i64, deepest: &mut f64) {
    *peak = (*peak).max(value);
    if *peak > 0 {
        // Same exact-atom simple-return definition as perpetual_equity_report.
        let drawdown = (i128::from(value) - i128::from(*peak)) as f64 / *peak as f64;
        *deepest = deepest.min(drawdown);
    }
}

fn observed_recovery_factor(opening: i64, terminal: i64, deepest: f64)
    -> (Option<f64>, Option<&'static str>) {
    if opening <= 0 { return (None, Some("non_positive_opening_equity")); }
    if deepest >= 0.0 { return (None, Some("no_negative_drawdown")); }
    let total = (i128::from(terminal) - i128::from(opening)) as f64 / opening as f64;
    let value = total / deepest.abs();
    if value.is_finite() { (Some(value), None) } else { (None, Some("no_negative_drawdown")) }
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn derive_tables(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    projection: ProjectionMode,
    source: &PerpetualSourceValidation,
    journal: PerpetualJournalView<'_>,
    receipt: &PerpetualExecutionReceipt,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<(Tables, Value), EngineRuntimeError> {
    let candidate = &request.strategy.strategy_id;
    let lease = match journal {
        PerpetualJournalView::Durable(_) => Some(tempfile::tempdir().map_err(|e| invalid(e.to_string()))?),
        PerpetualJournalView::Scan(_) => None,
    };
    let create = |name: &str| match &lease {
        Some(lease) => JsonLinesResultWriter::create(lease.path().join(format!("{name}.jsonl")), 16 * 1024 * 1024)
            .map(ProjectionWriter::Durable).map_err(|e| invalid(e.to_string())),
        None => Ok(ProjectionWriter::Scan { digest: Sha256::new(), count: 0 }),
    };
    let mut history = create("history")?;
    let mut fills = create("fills")?;
    let mut orders = create("orders")?;
    let mut cycles = create("cycles")?;
    let mut active_cycle: Option<DisplayCycle> = None;
    let mut next_cycle = 1u64;
    let mut completed_count = 0u64;
    let mut winning_count = 0u64;
    let mut completed_net = 0i64;
    let mut completed_positive = 0i128;
    let mut completed_negative = 0i128;
    let mut projection_available = true;
    let mut prior_funding = 0i64;
    let initial = source.initial_snapshot()?;
    let cuts = source.valuation_cuts();
    let (source_start, end) = source.window_ns();
    // The account source includes warmup marks/funding, but performance and
    // the opening cash anchor begin at the requested scoring boundary.
    let start = if let Some(window) = request.workflow.window.as_ref() {
        NaiveDate::parse_from_str(&window.start, "%Y-%m-%d")
            .map_err(|error| invalid(error.to_string()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| invalid("scoring anchor date"))?
            .and_utc()
            .timestamp_nanos_opt()
            .ok_or_else(|| invalid("scoring anchor timestamp"))?
    } else {
        source_start
    };
    if start < source_start || start >= end {
        return Err(invalid("scoring anchor outside sealed account period"));
    }
    if cuts.is_empty() || cuts.last().unwrap().available_ns != end {
        return Err(invalid(
            "valuation boundaries do not cover terminal account time",
        ));
    }
    let first_date = NaiveDate::parse_from_str(&cuts[0].session_label, "%Y-%m-%d")
        .map_err(|error| invalid(error.to_string()))?;
    let anchor_label = first_date
        .pred_opt()
        .ok_or_else(|| invalid("opening anchor date"))?
        .to_string();
    let money_divisor = 10_f64.powi(source.account_config().scales.money_scale as i32);
    let mut valuation = create("valuation")?;
    let mut equity = create("equity")?;
    let mut previous_equity = initial.account.equity;
    let observed_opening = initial.account.equity;
    let is_wfa = projection == ProjectionMode::SourceCut && matches!(request.workflow.run_scope, RunScopeId::ValidationTrainWindow | RunScopeId::ValidationTestWindow);
    let mut viability = WfaViability::new(observed_opening as f64 / money_divisor);
    let mut filled_labels = BTreeSet::new();
    let mut cut_sequences = BTreeMap::new();
    if is_wfa {
        let prefix = format!("{}::execution::", manifest.tables.execution_rows.logical_rows_hash);
        let mut previous_cut = start;
        for cut in cuts {
            let sequence = cut.source_row_id.strip_prefix(&prefix)
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(|| invalid("WFA viability cut source identity"))?;
            if cut_sequences.insert(sequence, (cut.session_label.clone(), previous_cut, cut.available_ns)).is_some() {
                return Err(invalid("WFA viability duplicate execution sequence"));
            }
            previous_cut = cut.available_ns;
        }
    }
    let mut observed_peak = observed_opening;
    let mut observed_terminal = initial.account.equity;
    let mut observed_deepest = 0.0f64;
    let mut previous_fees = 0;
    let mut previous_funding = 0;
    let mut daily = BTreeMap::new();
    let mut final_equity = f64::NAN;
    let mut index = 0usize;
    let mut observe = |time: i64,
                       label: String,
                       source_id: Option<String>,
                       snapshot: &PerpetualMatcherSnapshot,
                       cursor: u64|
     -> Result<(), EngineRuntimeError> {
        if canceled() {
            return Err(invalid("canceled"));
        }
        if snapshot.account.equity <= 0 {
            return Err(invalid("non-positive equity is not supported"));
        }
        observe_ranking_equity(snapshot.account.equity, &mut observed_peak, &mut observed_deepest);
        observed_terminal = snapshot.account.equity;
        let anchor = index == 0;
        let mut values = financial_row(snapshot, candidate);
        values.extend(BTreeMap::from([
            ("journal_cursor".into(), json!(cursor)),
            ("session_label".into(), json!(label)),
            ("source_row_id".into(), json!(source_id)),
            ("observation_time_ns".into(), json!(time.to_string())),
            ("opening_equity_anchor".into(), json!(anchor)),
        ]));
        valuation
            .append(&values)
            .map_err(|e| invalid(e.to_string()))?;
        let nav = snapshot.account.equity as f64 / money_divisor;
        if is_wfa && !anchor { viability.observe(&label, nav, snapshot.account.quantity != 0)?; }
        final_equity = nav;
        let period_return = crate::computed_fields::returns::simple_return(
            snapshot.account.equity as f64,
            previous_equity as f64,
        );
        let fee_delta = snapshot
            .account
            .fees
            .checked_sub(previous_fees)
            .ok_or_else(|| invalid("fee delta overflow"))?;
        let funding_delta = snapshot
            .account
            .funding_net
            .checked_sub(previous_funding)
            .ok_or_else(|| invalid("funding delta overflow"))?;
        let value = json!({"Backtest_id":candidate,"Time":timestamp(time),"Session_label":label,"Equity_value":nav,"Equity":nav,
            "Portfolio_return":if anchor {0.0} else {period_return},"Trade_cost":fee_delta as f64/money_divisor,"Borrow_cost":0.0,
            "Funding_net":funding_delta as f64/money_divisor,"Equity_atoms":snapshot.account.equity.to_string(),
            "Opening_equity_anchor":anchor,"Valuation_basis":"shared_account_at_source_availability_boundary.v1"});
        equity
            .append(
                &value
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )
            .map_err(|e| invalid(e.to_string()))?;
        if !daily.contains_key(&label) && daily.len() >= 65536 {
            return Err(invalid("daily metric metadata budget exceeded"));
        }
        daily.insert(label, nav);
        previous_equity = snapshot.account.equity;
        previous_fees = snapshot.account.fees;
        previous_funding = snapshot.account.funding_net;
        index += 1;
        Ok(())
    };
    observe(start, anchor_label, None, &initial, 0)?;
    let mut cut_index = 0usize;
    let mut cursor = 0u64;
    let mut latest = initial;
    let mut previous = start;
    for cut in cuts {
        if cut.available_ns <= previous {
            return Err(invalid("valuation boundary order"));
        }
        previous = cut.available_ns;
    }
    let mut first_order_ns = None;
    let mut first_fill_ns = None;
    source.visit_verified_rows(journal, receipt, &mut |row: PerpetualJournalRow| {
        if canceled() {
            return Err(invalid("canceled"));
        }
        if row.key.effective_time > end {
            return Err(invalid("valuation omits terminal journal operations"));
        }
        while cut_index < cuts.len() {
            let cut = &cuts[cut_index];
            let cut_seq = cut.source_row_id.rsplit_once("::").and_then(|(_, value)| value.parse::<u64>().ok())
                .ok_or_else(|| invalid("valuation cut sequence invalid"))?;
            if !cut_before_row(projection, cut.available_ns, row.key.effective_time, cut_seq, &row.operation_key, &manifest.seal.content_hash) { break; }
            observe(
                cut.available_ns,
                cut.session_label.clone(),
                Some(cut.source_row_id.clone()),
                &latest,
                cursor,
            )?;
            cut_index += 1;
        }
        if row.snapshot.account.liquidation_required {
            return Err(invalid("unsupported historical liquidation"));
        }
        if is_wfa && !row.fills.is_empty() && row.key.effective_time >= start {
            let prefix = format!("activate:{}::", manifest.seal.content_hash);
            let event = row.operation_key.strip_prefix(&prefix)
                .ok_or_else(|| invalid("WFA viability fill source identity"))?;
            let parts: Vec<&str> = event.split("::").collect();
            if !(parts.len() == 2 || (parts.len() == 4 && parts[2] == "parent" && parts[3].parse::<u64>().is_ok()))
                || !matches!(parts[0], "open" | "close") {
                return Err(invalid("WFA viability fill event identity"));
            }
            let sequence = parts[1].parse::<u64>().map_err(|_| invalid("WFA viability fill sequence"))?;
            let (label, previous_cut, cut_time) = cut_sequences.get(&sequence)
                .ok_or_else(|| invalid("WFA viability fill has no scored execution row"))?;
            if row.key.effective_time < *previous_cut || row.key.effective_time > *cut_time
                || (parts[0] == "close" && row.key.effective_time != *cut_time) {
                return Err(invalid("WFA viability fill outside execution row"));
            }
            filled_labels.insert(label.clone());
        }
        let mut financial = financial_row(&row.snapshot, candidate);
        financial.extend(BTreeMap::from([
            ("journal_cursor".into(), json!(row.cursor)),
            ("operation_key".into(), json!(row.operation_key)),
            ("event_kind".into(), json!(row.kind)),
            (
                "event_time_ns".into(),
                json!(row.key.effective_time.to_string()),
            ),
            (
                "sequence_decimal".into(),
                json!(row.key.sequence.to_string()),
            ),
            ("canonical_payload".into(), json!(row.payload.to_string())),
        ]));
        history
            .append(&financial)
            .map_err(|e| invalid(e.to_string()))?;
        projection_available &= row.projection_available;
        for order in &row.orders {
            if first_order_ns.is_none() {
                first_order_ns = order.get("submitted_time_ns").and_then(Value::as_str)
                    .and_then(|value| value.parse::<i64>().ok());
            }
            let mut order = order.clone();
            order.insert("Backtest_id".into(), json!(candidate));
            orders
                .append(&order)
                .map_err(|error| invalid(error.to_string()))?;
        }
        let funding_delta = row
            .snapshot
            .account
            .funding_net
            .checked_sub(prior_funding)
            .ok_or_else(|| invalid("cycle funding overflow"))?;
        prior_funding = row.snapshot.account.funding_net;
        if let Some(cycle) = &mut active_cycle {
            cycle.funding = add_atoms(cycle.funding, funding_delta)?;
        }
        for (fill, account_receipt) in row.fills.iter().zip(&row.fill_receipts) {
            if first_fill_ns.is_none() { first_fill_ns = Some(row.key.effective_time); }
            let mut close_cycle_id = None;
            let mut open_cycle_id = None;
            let mut closed_fee_atoms = None;
            let mut open_fee_atoms = None;
            if let Some(receipt) = account_receipt.as_ref().filter(|_| projection_available) {
                let total = receipt
                    .closed_quantity
                    .checked_add(receipt.opened_quantity)
                    .ok_or_else(|| invalid("cycle quantity overflow"))?;
                if total <= 0 || receipt.fee < 0 {
                    return Err(invalid("cycle receipt quantity/fee"));
                }
                let closed_fee = i64::try_from(
                    (receipt.fee as i128) * (receipt.closed_quantity as i128) / (total as i128),
                )
                .map_err(|_| invalid("cycle fee attribution overflow"))?;
                let open_fee = receipt
                    .fee
                    .checked_sub(closed_fee)
                    .ok_or_else(|| invalid("cycle fee attribution overflow"))?;
                closed_fee_atoms = Some(closed_fee.to_string());
                open_fee_atoms = Some(open_fee.to_string());
                if closed_fee.checked_add(open_fee) != Some(receipt.fee) {
                    return Err(invalid("cycle fee attribution reconciliation"));
                }
                if receipt.closed_quantity > 0 {
                    let cycle = active_cycle
                        .as_mut()
                        .ok_or_else(|| invalid("closing receipt lacks original open cycle"))?;
                    close_cycle_id = Some(cycle.id.to_string());
                    cycle.closed = add_atoms(cycle.closed, receipt.closed_quantity)?;
                    cycle.realized = add_atoms(cycle.realized, receipt.realized_delta)?;
                    cycle.fees = add_atoms(cycle.fees, closed_fee)?;
                    if receipt.after.quantity == 0 || receipt.opened_quantity > 0 {
                        let closed = active_cycle.take().unwrap();
                        let values = closed.row(
                            candidate,
                            Some(row.key.effective_time),
                            None,
                            source.account_config(),
                        )?;
                        let net = values["net_realized_atoms"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .map_err(|_| invalid("cycle net atoms"))?;
                        completed_count = completed_count.checked_add(1).ok_or_else(|| invalid("completed count overflow"))?;
                        if net > 0 {
                            winning_count = winning_count.checked_add(1).ok_or_else(|| invalid("winning count overflow"))?;
                            completed_positive = completed_positive.checked_add(i128::from(net)).ok_or_else(|| invalid("positive sum overflow"))?;
                        } else if net < 0 {
                            completed_negative = completed_negative.checked_add(i128::from(net)).ok_or_else(|| invalid("negative sum overflow"))?;
                        }
                        completed_net = add_atoms(completed_net, net)?;
                        cycles
                            .append(&values)
                            .map_err(|error| invalid(error.to_string()))?;
                    }
                }
                if receipt.opened_quantity > 0 {
                    if active_cycle.is_none() {
                        active_cycle = Some(DisplayCycle {
                            id: next_cycle,
                            entry_time: row.key.effective_time,
                            side: if receipt.after.quantity > 0 {
                                "long"
                            } else {
                                "short"
                            },
                            opened: 0,
                            closed: 0,
                            realized: 0,
                            fees: 0,
                            funding: 0,
                        });
                        next_cycle = next_cycle
                            .checked_add(1)
                            .ok_or_else(|| invalid("cycle ID overflow"))?;
                    }
                    let cycle = active_cycle.as_mut().unwrap();
                    open_cycle_id = Some(cycle.id.to_string());
                    cycle.opened = add_atoms(cycle.opened, receipt.opened_quantity)?;
                    cycle.fees = add_atoms(cycle.fees, open_fee)?;
                }
            }
            let mut fill = fill.clone();
            // The original receipt stays in the journal; table rows retain only its cycle links.
            fill.remove("account_receipt");
            fill.insert("Backtest_id".into(), json!(candidate));
            fill.insert("close_cycle_id".into(), json!(close_cycle_id));
            fill.insert("open_cycle_id".into(), json!(open_cycle_id));
            fill.insert("closed_fee_atoms".into(), json!(closed_fee_atoms));
            fill.insert("open_fee_atoms".into(), json!(open_fee_atoms));
            fills.append(&fill)?;
        }
        cursor = row.cursor;
        latest = row.snapshot;
        if cursor.is_multiple_of(1024) {
            progress(cursor as usize);
        }
        Ok(())
    })?;
    while cut_index < cuts.len() {
        let cut = &cuts[cut_index];
        observe(
            cut.available_ns,
            cut.session_label.clone(),
            Some(cut.source_row_id.clone()),
            &latest,
            cursor,
        )?;
        cut_index += 1;
    }
    for label in filled_labels { viability.fill(&label); }
    let wfa_viability = if is_wfa { Some(viability.finish()?) } else { None };
    if cursor != receipt.account_receipt.journal_head.count {
        return Err(invalid("valuation omits terminal journal operations"));
    }
    progress(cursor as usize);
    let open_count = usize::from(active_cycle.is_some());
    if let Some(cycle) = active_cycle {
        cycles
            .append(&cycle.row(
                candidate,
                None,
                Some(&latest.account),
                source.account_config(),
            )?)
            .map_err(|error| invalid(error.to_string()))?;
    }
    let (profit_factor, profit_factor_reason) = completed_profit_factor(completed_count, completed_positive, completed_negative)?;
    let (recovery_factor, recovery_factor_reason) = observed_recovery_factor(observed_opening, observed_terminal, observed_deepest);
    let (cycle_win_rate, cycle_win_reason) = completed_cycle_win_rate(completed_count, winning_count);
    let trade_summary = if projection_available {
        json!({"available":true,"completed_count":completed_count,"open_count":open_count,
        "completed_cycle_win_rate":cycle_win_rate,"completed_cycle_win_rate_reason":cycle_win_reason,"completed_cycle_win_rate_definition":CYCLE_WIN_RATE_DEFINITION,
        "winning_count":winning_count,"completed_net_realized_atoms":completed_net.to_string(),"fee_attribution_policy":CYCLE_FEE_ATTRIBUTION,
        "profit_factor":profit_factor,"profit_factor_reason":profit_factor_reason,"profit_factor_definition":PROFIT_FACTOR_DEFINITION})
    } else {
        json!({"available":false,"reason":"original_account_receipt_projection_unavailable",
            "completed_cycle_win_rate":null,"completed_cycle_win_rate_reason":"original_account_receipt_projection_unavailable","completed_cycle_win_rate_definition":CYCLE_WIN_RATE_DEFINITION,
            "profit_factor":null,"profit_factor_reason":"original_account_receipt_projection_unavailable","profit_factor_definition":PROFIT_FACTOR_DEFINITION})
    };
    let metric_config = &request.outputs.metricstracker;
    let performance = if metric_config
        .get("enable_metrics_analysis")
        .and_then(Value::as_bool)
        == Some(false)
    {
        Value::Null
    } else {
        let time_unit = metric_config
            .get("time_unit")
            .and_then(Value::as_u64)
            .filter(|value| *value > 0)
            .ok_or_else(|| invalid("metrics time_unit required"))?;
        let risk_free = metric_config
            .get("risk_free_rate")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or_else(|| invalid("metrics risk_free_rate required"))?;
        let series = daily.into_values().collect::<Vec<_>>();
        let years = (end as i128 - start as i128) as f64 / 1e9 / (365.25 * 86400.0);
        let metrics = crate::metrics::nav_performance(&series, years, time_unit as f64, risk_free)
            .map_err(|error| invalid(error.to_string()))?;
        json!({"Total_return":metrics.total_return,"Annualized_return (CAGR)":metrics.annualized_return,
            "Max_drawdown":metrics.max_drawdown,"Std":metrics.std,"Annualized_std":metrics.annualized_std,
            "Sharpe":metrics.sharpe,"Sortino":metrics.sortino,"Calmar":metrics.calmar,
            "periods_per_year":time_unit,"risk_free_rate_annual":risk_free,
            "valuation_projection":"last_account_equity_per_source_session_with_opening_cash_anchor.v1",
            "Observed_recovery_factor":recovery_factor,"Observed_recovery_factor_reason":recovery_factor_reason,
            "Observed_recovery_factor_definition":RECOVERY_FACTOR_DEFINITION})
    };
    Ok((
        Tables {
            rows: BTreeMap::from([
                (
                    "perpetual_account_history".into(),
                    history.finish()?,
                ),
                (
                    "perpetual_fills".into(),
                    fills.finish()?,
                ),
                (
                    "perpetual_orders".into(),
                    orders.finish()?,
                ),
                (
                    "perpetual_trade_cycles".into(),
                    cycles.finish()?,
                ),
                (
                    "perpetual_valuation_series".into(),
                    valuation.finish()?,
                ),
                (
                    "execution_equity_curve".into(),
                    equity.finish()?,
                ),
            ]),
            _lease: lease,
            final_equity,
            trade_summary,
            first_order_ns,
            first_fill_ns,
            wfa_viability,
            projection,
        },
        performance,
    ))
}

fn summary(receipt: &PerpetualExecutionReceipt, tables: &Tables, performance: Value) -> Value {
    let mut value = json!({"terminal":receipt.account_receipt.financial_snapshot,"actual_fills":receipt.actual_fills,
        "account_inputs":receipt.account_inputs,"execution_frames":receipt.execution_frames,
        "terminal_decisions":receipt.terminal_decisions,"delayed_open_decisions":receipt.delayed_open_decisions,
        "valuation_count":tables["perpetual_valuation_series"].row_count(),"journal_count":tables["perpetual_account_history"].row_count(),
        "performance":performance,"final_equity":tables.final_equity,"closed_trade_statistics_available":tables.trade_summary["available"],"trade_summary":tables.trade_summary});
    if tables.projection == ProjectionMode::SourceCut { value["valuation_boundary_contract"] = json!(VALUATION_BOUNDARY_V1); }
    if let Some(viability) = &tables.wfa_viability { value["wfa_viability"] = viability.clone(); }
    if let Some(timing) = &receipt.display_timing {
        value["display_timing"] = timing.clone();
        value["display_timing"]["first_order_timestamp"] = tables.first_order_ns.map(timestamp).map(Value::String).unwrap_or(Value::Null);
        value["display_timing"]["first_fill_timestamp"] = tables.first_fill_ns.map(timestamp).map(Value::String).unwrap_or(Value::Null);
    }
    value
}

pub fn produce(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
) -> Result<Value, EngineRuntimeError> {
    produce_with_control(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        &|| false,
        &|_| {},
    )
}

pub fn produce_with_control(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<Value, EngineRuntimeError> {
    produce_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        canceled,
        progress,
        &PhaseObserver::new(None),
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn produce_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observer: &PhaseObserver<'_>,
) -> Result<Value, EngineRuntimeError> {
    Ok(produce_retained_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        canceled,
        progress,
        observer,
        false,
    )?
    .0)
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn produce_retained_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observer: &PhaseObserver<'_>,
    summary_only: bool,
) -> Result<(Value, Option<(Tables, ExecutionJournal)>), EngineRuntimeError> {
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    check_context(request, run_id)?;
    if output.exists() {
        return Err(invalid("existing output cannot be replaced"));
    }
    let execution = observer.run("producer_execution_prepare", None, || {
        observer.prepare(request,manifest,bundle_root,"producer_execution_prepare",canceled,progress)
    })?;
    let expected = observer.run("producer_source_validation_prepare", None, || {
        execution.clone().prepare_source_validation_retained(summary_only)
    })?;
    fs::create_dir_all(output).map_err(|error| invalid(error.to_string()))?;
    let output = artifact_root(output)?;
    let journal = output.join("period.sqlite");
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let (receipt, scan) = observer.run("producer_account_execution", None, || {
        if summary_only {
            execution.execute_scan().map(|(receipt, scan)| (receipt, Some(scan)))
        } else {
            execution.execute_private_run(&journal).map(|receipt| (receipt, None))
        }
    })?;
    let journal_view = scan.as_ref().map(PerpetualJournalView::Scan)
        .unwrap_or(PerpetualJournalView::Durable(&journal));
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let (tables, performance) = observer.run("producer_derive_and_journal_verify", None, || {
        derive_tables(request, manifest, ProjectionMode::SourceCut, &expected, journal_view, &receipt, canceled, progress)
    })?;
    if tables["perpetual_fills"].row_count() != receipt.actual_fills {
        return Err(invalid("fill count differs from source execution"));
    }
    if let Some(scan) = scan {
        let counts = tables
            .rows
            .iter()
            .map(|(role, rows)| (role.clone(), json!(rows.row_count())))
            .collect::<serde_json::Map<_, _>>();
        let result = json!({"schema_version":"perpetual_backtest_result.v1","status":"complete","run_id":run_id,
        "result_materialization":"full","detail_available":true,
            "candidate_id":request.strategy.strategy_id,"request_id":request.request_id,"request_hash":request.request_hash,
            "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
            "execution_spec":request.simulation.perpetual_execution_spec,"receipt":receipt,
            "summary":summary(&receipt,&tables,performance),"artifacts":{},
            "result_materialization":"summary_only","detail_available":false,"table_row_counts":counts,
            "locator_path":native_paths::key(&output.join("candidate_detail_locator.json")),
            "validator":"sealed_perpetual_source_journal_and_tables.v1"});
        return Ok((result, Some((tables, scan))));
    }
    let mut artifacts = serde_json::Map::new();
    let mut paths = BTreeMap::new();
    for (name, rows) in &tables.rows {
        let rows = rows.persisted()?;
        let path = output.join(format!("{name}.parquet"));
        observer.run("producer_table_write_and_readback", Some(name), || {
            write_result_source_parquet(&path, rows, name, canceled, progress).map_err(invalid)
        })?;
        observer.run("producer_table_validate", Some(name), || {
            validate_result_source_parquet(&path, rows, name, canceled, progress).map_err(invalid)
        })?;
        artifacts.insert(
            name.clone(),
            json!({"path":native_paths::key(&path),"row_count":rows.row_count(),"sha256":observer.run("producer_table_hash", Some(name), || hash_file(&path,canceled))?}),
        );
        paths.insert(name.clone(), vec![native_paths::key(&path)]);
    }
    let locator_path = output.join("candidate_detail_locator.json");
    let result = json!({"schema_version":"perpetual_backtest_result.v1","status":"complete","run_id":run_id,
        "candidate_id":request.strategy.strategy_id,"request_id":request.request_id,"request_hash":request.request_hash,
        "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
        "execution_spec":request.simulation.perpetual_execution_spec,"receipt":receipt,
        "summary":summary(&receipt,&tables,performance),"artifacts":artifacts,"journal_path":native_paths::key(&journal),
        "journal_sha256":observer.run("producer_journal_hash", None, || hash_file(&journal,canceled))?,"locator_path":native_paths::key(&locator_path),
        "validator":"sealed_perpetual_source_journal_and_tables.v1"});
    let locator = shared_locator_manifest(
        run_id,
        &paths,
        vec![
            json!({"candidate_id":request.strategy.strategy_id,"candidate_index":0,"tables":artifacts}),
        ],
    );
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    write_new(&locator_path, &locator)?;
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    write_new(&output.join("perpetual_backtest_result.v1.json"), &result)?;
    Ok((result, None))
}

pub fn validate(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
) -> Result<(), EngineRuntimeError> {
    validate_with_control(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        &|| false,
        &|_| {},
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
pub fn validate_with_control(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<(), EngineRuntimeError> {
    validate_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        canceled,
        progress,
        &PhaseObserver::new(None),
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn validate_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observer: &PhaseObserver<'_>,
) -> Result<(), EngineRuntimeError> {
    validate_retained_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        canceled,
        progress,
        observer,
        None,
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn validate_retained_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observer: &PhaseObserver<'_>,
    temporary: Option<(&ExecutionJournal, &Tables)>,
) -> Result<(), EngineRuntimeError> {
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    check_context(request, run_id)?;
    let output = artifact_root(output)?;
    let receipt: PerpetualExecutionReceipt = serde_json::from_value(result["receipt"].clone())
        .map_err(|error| invalid(error.to_string()))?;
    let journal = output.join("period.sqlite");
    let journal_view = temporary.map(|(scan, _)| PerpetualJournalView::Scan(scan))
        .unwrap_or(PerpetualJournalView::Durable(&journal));
    let summary_only = temporary.is_some();
    if summary_only {
        if result["result_materialization"] != "summary_only"
            || result["detail_available"] != false
            || result["artifacts"] != json!({})
            || result.get("journal_path").is_some()
            || result.get("journal_sha256").is_some()
        {
            return Err(invalid("summary retention fields differ"));
        }
    } else if result
        .get("result_materialization")
        .is_some_and(|mode| mode != "full")
        || result
            .get("detail_available")
            .is_some_and(|available| available != true)
    {
        return Err(invalid("Full retention fields differ"));
    }
    if result["schema_version"] != "perpetual_backtest_result.v1"
        || result["status"] != "complete"
        || result["candidate_id"] != request.strategy.strategy_id
        || result["request_id"] != request.request_id
        || result["request_hash"] != request.request_hash
        || result["run_id"] != run_id
        || result["source_bundle_id"] != manifest.bundle_id
        || result["source_content_hash"] != manifest.seal.content_hash
        || result["execution_spec"] != request.simulation.perpetual_execution_spec.clone().unwrap()
        || (!summary_only
            && (!native_paths::matches(&result["journal_path"], &journal)
                || result["journal_sha256"]
                    != observer.run("formal_journal_hash", None, || {
                        hash_file(&journal, canceled)
                    })?))
        || !native_paths::matches(&result["locator_path"], &output.join("candidate_detail_locator.json"))
        || result["validator"] != "sealed_perpetual_source_journal_and_tables.v1"
    {
        return Err(invalid("result identity differs"));
    }
    let expected = observer.run("formal_source_validation_prepare", None, || {
        observer.prepare(request,manifest,bundle_root,"source_validation_prepare",canceled,progress)?
            .prepare_source_validation_retained(summary_only)
    })?;
    let projection = result_projection(&result["summary"])?;
    let (tables, performance) = observer.run("formal_derive_and_journal_verify", None, || {
        derive_tables(request, manifest, projection, &expected, journal_view, &receipt, canceled, progress)
    })?;
    if !summary_matches(&result["summary"], &summary(&receipt, &tables, performance)) {
        return Err(invalid("result summary differs"));
    }
    if let Some((_, original)) = temporary {
        let counts = tables
            .rows
            .iter()
            .map(|(role, rows)| (role.clone(), json!(rows.row_count())))
            .collect::<serde_json::Map<_, _>>();
        if result["table_row_counts"] != json!(counts) {
            return Err(invalid("summary table counts differ"));
        }
        for (role, rows) in &tables.rows {
            let before = &original.rows[role];
            if rows.row_count() != before.row_count()
                || rows.scan_digest().is_none()
                || rows.scan_digest() != before.scan_digest()
            {
                return Err(invalid("independent temporary table values differ"));
            }
        }
        return Ok(());
    }
    if result["artifacts"]
        .as_object()
        .is_none_or(|artifacts| artifacts.len() != ROLES.len())
    {
        return Err(invalid("result summary/roles differ"));
    }
    let mut paths = BTreeMap::new();
    for (name, rows) in &tables.rows {
        let rows = rows.persisted()?;
        let path = output.join(format!("{name}.parquet"));
        let reference = &result["artifacts"][name]["path"];
        if !native_paths::matches(reference,&path) || result["artifacts"][name]
            != json!({"path":reference,"row_count":rows.row_count(),"sha256":observer.run("formal_table_hash", Some(name), || hash_file(&path,canceled))?})
        {
            return Err(invalid("table reference differs"));
        }
        observer.run("formal_table_validate", Some(name), || {
            validate_result_source_parquet(&path, rows, name, canceled, progress).map_err(invalid)
        })?;
        paths.insert(name.clone(), vec![reference.as_str().unwrap().to_owned()]);
    }
    let expected_locator = shared_locator_manifest(
        run_id,
        &paths,
        vec![
            json!({"candidate_id":request.strategy.strategy_id,"candidate_index":0,"tables":result["artifacts"]}),
        ],
    );
    // The normal canonical-index writer consumes this staging document. The
    // existing index reader owns index validation; financial/table verification
    // remains usable after migration and never reconstructs a second index.
    if !output.join("candidate_detail_locator.json").exists() {
        return Ok(());
    }
    let actual_locator: Value = serde_json::from_slice(
        &fs::read(output.join("candidate_detail_locator.json"))
            .map_err(|error| invalid(error.to_string()))?,
    )
    .map_err(|error| invalid(error.to_string()))?;
    if actual_locator != expected_locator {
        return Err(invalid("locator differs from validated tables"));
    }
    Ok(())
}

/// Standard mandatory report, issued only after full owner/source/table checks.
pub fn validation_report(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
) -> Result<crate::result_validator::ResultValidationReport, EngineRuntimeError> {
    validation_report_with_control(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        &|| false,
        &|_| {},
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
pub fn validation_report_with_control(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<crate::result_validator::ResultValidationReport, EngineRuntimeError> {
    validation_report_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        canceled,
        progress,
        &PhaseObserver::new(None),
    )
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
fn validation_report_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    output: &Path,
    run_id: &str,
    result: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observer: &PhaseObserver<'_>,
) -> Result<crate::result_validator::ResultValidationReport, EngineRuntimeError> {
    validate_with_observer(
        request,
        manifest,
        bundle_root,
        output,
        run_id,
        result,
        canceled,
        progress,
        observer,
    )?;
    retained_validation_report(result, canceled, observer)
}

fn retained_validation_report(
    result: &Value,
    canceled: &dyn Fn() -> bool,
    observer: &PhaseObserver<'_>,
) -> Result<crate::result_validator::ResultValidationReport, EngineRuntimeError> {
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    use crate::result_validator::{
        ResultCheckStatus, ResultValidationCheck, ResultValidationReport,
    };
    let bytes = observer.run("formal_result_encoding", None, || {
        serde_jcs::to_vec(result).map_err(|error| invalid(error.to_string()))
    })?;
    let summary_only = result["result_materialization"] == "summary_only";
    let counts = (if summary_only {
        &result["table_row_counts"]
    } else {
        &result["artifacts"]
    })
    .as_object()
    .ok_or_else(|| invalid("table references missing"))?
    .iter()
    .map(|(role, reference)| {
        let count = (if summary_only {
            reference
        } else {
            &reference["row_count"]
        })
        .as_u64()
        .ok_or_else(|| invalid("invalid table row count"))?;
        let count = usize::try_from(count).map_err(|_| invalid("table count overflow"))?;
        Ok((role.clone(), count))
    })
    .collect::<Result<BTreeMap<String, usize>, EngineRuntimeError>>()?;
    Ok(ResultValidationReport {
        schema_version: crate::result_validator::RESULT_VALIDATION_SCHEMA_VERSION.into(),
        status: "valid".into(),
        result_schema_version: "perpetual_backtest_result.v1".into(),
        result_hash: format!("{:x}", Sha256::digest(bytes)),
        table_row_counts: counts,
        checks: [
            "canonical_request_source_identity",
            "complete_sealed_source_coverage",
            "independent_account_journal_replay",
            "exact_source_derived_table_values",
            "historical_liquidation_rejection",
            "shared_account_valuation_and_metrics",
        ]
        .into_iter()
        .map(|name| ResultValidationCheck {
            check_id: name.into(),
            status: ResultCheckStatus::Passed,
            message: "Validated against the owning request and complete sealed execution".into(),
        })
        .collect(),
        errors: vec![],
        warnings: if result["summary"]["closed_trade_statistics_available"] == true {
            vec![]
        } else {
            vec!["Closed trade statistics are not yet materialized".into()]
        },
    })
}

/// Summary changes retention only; the same account execution/source replay is mandatory.
#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
pub(crate) fn execute_summary_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    managed_output: &str,
    run_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observation: Option<&dyn Fn(Value)>,
) -> Result<Value, EngineRuntimeError> {
    let observer = PhaseObserver::new(observation);
    check_context(request, run_id)?;
    let root = Path::new(managed_output);
    if !root.is_dir() {
        return Err(invalid("managed artifact root must exist"));
    }
    let output = root.join(format!("perpetual_{run_id}"));
    let (result, tables) = produce_retained_with_observer(
        request,
        manifest,
        bundle_root,
        &output,
        run_id,
        canceled,
        progress,
        &observer,
        true,
    )?;
    let (tables, journal) = tables.ok_or_else(|| invalid("summary rows unavailable"))?;
    validate_retained_with_observer(
        request,
        manifest,
        bundle_root,
        &output,
        run_id,
        &result,
        canceled,
        progress,
        &observer,
        Some((&journal, &tables)),
    )?;
    let report = retained_validation_report(&result, canceled, &observer)?;
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    write_new(&output.join("perpetual_backtest_result.v1.json"), &result)?;
    let locator = shared_locator_manifest(
        run_id,
        &BTreeMap::new(),
        vec![json!({
        "candidate_id":request.strategy.strategy_id,"candidate_index":0,"tables":{},
        "result_materialization":"summary_only","detail_available":false,
        "summary_path":native_paths::key(&output.join("perpetual_backtest_result.v1.json")),
        "summary_sha256":hash_file(&output.join("perpetual_backtest_result.v1.json"),canceled)?,
        "request_hash":request.request_hash,"source_content_hash":manifest.seal.content_hash,
        "execution_spec":request.simulation.perpetual_execution_spec})],
    );
    let envelope = json!({"schema_version":"engine_request_execution.v1",
        "execution_mode":"perpetual_account","accounting_backend":"rust_perpetual_account",
        "strategy_id":request.strategy.strategy_id,"candidate_count":1,
        "perpetual_backtest_result":result,"result_validation":report,
        "artifact_bundle":{"schema_version":"shared_result_artifact_bundle.v1",
            "run_id":run_id,"candidate_count":1,"locator_path":result["locator_path"]},
        "result_table_kernel":"rust_arrow_parquet_bundle.v1"});
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    write_new(&output.join("candidate_detail_locator.json"), &locator)?;
    write_new(&output.join("normal_execution_result.json"), &envelope)?;
    Ok(envelope)
}

#[expect(clippy::too_many_arguments, reason = "Keep the sealed request, output identity, controls and independent validation inputs explicit")]
pub(crate) fn execute_normal_with_observer(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    managed_output: Option<&str>,
    run_id: Option<&str>,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
    observation: Option<&dyn Fn(Value)>,
) -> Result<Value, EngineRuntimeError> {
    let observer = PhaseObserver::new(observation);
    let (root, run_id) = match (managed_output, run_id) {
        (Some(root), Some(run_id)) if !root.is_empty() && !run_id.is_empty() => (Path::new(root), run_id),
        _ => return Err(EngineRuntimeError::UnsupportedProfile("perpetual_canonical_result_adapter_pending: explicit managed artifact output and run identity required".into())),
    };
    check_context(request, run_id)?;
    if !root.is_dir() {
        return Err(invalid("managed artifact root must exist"));
    }
    let output = root.join(format!("perpetual_{run_id}"));
    let result = produce_with_observer(
        request,
        manifest,
        bundle_root,
        &output,
        run_id,
        canceled,
        progress,
        &observer,
    )?;
    let report = validation_report_with_observer(
        request,
        manifest,
        bundle_root,
        &output,
        run_id,
        &result,
        canceled,
        progress,
        &observer,
    )?;
    let envelope = json!({"schema_version":"engine_request_execution.v1",
        "execution_mode":"perpetual_account", "accounting_backend":"rust_perpetual_account",
        "strategy_id":request.strategy.strategy_id,"candidate_count":1,
        "perpetual_backtest_result":result,"result_validation":report,
        "artifact_bundle":{"schema_version":"shared_result_artifact_bundle.v1",
            "run_id":run_id,"candidate_count":1,"locator_path":result["locator_path"]},
        "result_table_kernel":"rust_arrow_parquet_bundle.v1"});
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    write_new(&output.join("normal_execution_result.json"), &envelope)?;
    Ok(envelope)
}

#[cfg(test)]
mod phase_observer_tests {
    use super::*;
    use std::cell::RefCell;
    #[test]
    fn wfa_viability_scored_sessions_and_legacy_validation() {
        let mut v = WfaViability::new(100.0);
        v.observe("2024-01-01", 100.0, false).unwrap();
        v.fill("2024-01-01"); v.fill("2024-01-01");
        v.observe("2024-01-02", 110.0, true).unwrap();
        v.observe("2024-01-03", 110.0, false).unwrap();
        let result = v.finish().unwrap();
        assert_eq!(result["active_executed_session_count"], 1);
        assert_eq!(result["exposed_session_count"], 2);
        assert_eq!(result["scored_session_count"], 3);
        assert_eq!(result["nonzero_return_days"], 1);
        let mut flat = WfaViability::new(100.0);
        flat.observe("2024-01-01", 100.0, false).unwrap();
        assert_eq!(flat.finish().unwrap()["active_executed_session_count"], 0);
        let expected = json!({"other": 1, "valuation_boundary_contract": VALUATION_BOUNDARY_V1, "wfa_viability": result});
        assert_eq!(result_projection(&json!({"other": 1})).unwrap(), ProjectionMode::Legacy);
        assert!(result_projection(&json!({"other": 1, "wfa_viability": {}})).is_err());
        assert!(result_projection(&json!({"valuation_boundary_contract": "unknown"})).is_err());
        assert!(summary_matches(&expected, &expected));
        assert!(!summary_matches(&json!({"other": 2}), &expected));
        let mut tampered = expected.clone(); tampered["wfa_viability"]["exposed_session_count"] = json!(3);
        assert!(!summary_matches(&tampered, &expected));
    }
    #[test]
    fn wfa_boundary_respects_close_next_open_and_no_open() {
        let seal = "abc";
        assert!(!cut_before_row(ProjectionMode::SourceCut, 10, 10, 102, "activate:abc::close::102::parent::7", seal));
        assert!(cut_before_row(ProjectionMode::SourceCut, 10, 10, 102, "activate:abc::open::103", seal));
        assert!(!cut_before_row(ProjectionMode::SourceCut, 10, 10, 102, "funding:source", seal));
        assert!(cut_before_row(ProjectionMode::SourceCut, 10, 11, 102, "mark:source", seal));
        assert!(!cut_before_row(ProjectionMode::Legacy, 10, 10, 102, "activate:abc::open::103", seal));
        assert!(!cut_before_row(ProjectionMode::SourceCut, 10, 10, 102, "activate:other::open::103", seal));
    }
    #[test]
    fn observation_preserves_values_errors_and_order() {
        let events = RefCell::new(Vec::new());
        let callback = |value| events.borrow_mut().push(value);
        let observer = PhaseObserver::new(Some(&callback));
        assert_eq!(
            observer.run("write", Some("fills"), || Ok::<_, &str>(7)),
            Ok(7)
        );
        assert_eq!(
            observer.run("validate", None, || Err::<(), _>("canceled")),
            Err("canceled")
        );
        let events = events.borrow();
        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["operation_phase"], "write");
        assert_eq!(events[0]["phase_status"], "started");
        assert_eq!(events[1]["phase_status"], "completed");
        assert_eq!(events[1]["table_role"], "fills");
        assert_eq!(events[2]["operation_phase"], "validate");
        assert_eq!(events[3]["phase_status"], "failed");
        for event in events.iter() {
            assert!(event["phase_elapsed_ms"].as_u64().is_some());
            assert!(event["elapsed_ms"].as_u64().is_some());
        }
        assert!(events
            .windows(2)
            .all(|pair| pair[0]["elapsed_ms"].as_u64() <= pair[1]["elapsed_ms"].as_u64()));
    }
    #[test]
    fn absent_observer_has_no_clock_and_preserves_operation() {
        let observer = PhaseObserver::new(None);
        assert!(observer.started.is_none());
        assert_eq!(observer.run("noop", None, || Ok::<_, &str>(9)), Ok(9));
        assert_eq!(
            observer.run("noop", None, || Err::<(), _>("invalid")),
            Err("invalid")
        );
    }
}

#[cfg(test)]
mod formal_ranking_scalar_tests {
    use super::*;
    use crate::perpetual_trade_report::{project_perpetual_trade_report, TradeReportInput, ExpectedTradeSummary, SavedCycle};
    use crate::perpetual_equity_report::{project_perpetual_equity_report, EquityReportInput, ValuationRow};
    #[test]
    fn completed_cycle_win_rate_oracle() {
        assert_eq!(completed_cycle_win_rate(0, 0), (None, Some("no_completed_cycles")));
        assert_eq!(completed_cycle_win_rate(4, 0), (Some(0.0), None));
        assert_eq!(completed_cycle_win_rate(4, 2), (Some(0.5), None));
    }

    #[test]
    fn profit_factor_matches_saved_trade_report_cases() {
        for values in [vec![250i64, -100], vec![10], vec![], vec![-10], vec![0]] {
            let count = values.len() as u64;
            let positive = values.iter().filter(|x| **x > 0).map(|x| i128::from(*x)).sum();
            let negative = values.iter().filter(|x| **x < 0).map(|x| i128::from(*x)).sum();
            let native = completed_profit_factor(count, positive, negative).unwrap();
            let report = project_perpetual_trade_report(TradeReportInput {
                percentage_evidence: None, run_id: "fixture".into(), candidate_id: "candidate".into(),
                source_hash: "a".repeat(64), currency: "USD".into(), money_scale: 0,
                expected_summary: ExpectedTradeSummary { completed_count: count,
                    winning_count: values.iter().filter(|x| **x > 0).count() as u64,
                    completed_net_realized_atoms: values.iter().map(|x| i128::from(*x)).sum::<i128>().to_string() },
                cycles: Some(values.iter().map(|x| SavedCycle { completed: true, net_realized_atoms: x.to_string() }).collect()),
            }).unwrap().statistics.unwrap();
            assert_eq!(native, (report.profit_factor, report.profit_factor_reason));
        }
        assert_eq!(completed_profit_factor(1, 0, -10).unwrap().0, Some(0.0));
        assert!(completed_profit_factor(1, 0, i128::MIN).is_err());
    }
    #[test]
    fn observed_recovery_matches_full_valuation_report() {
        for values in [vec![100i64, 120, 60, 90], vec![100, 80, 100], vec![100, 120], vec![100]] {
            let mut peak = values[0]; let mut deepest = 0.0;
            for value in &values { observe_ranking_equity(*value, &mut peak, &mut deepest); }
            let native = observed_recovery_factor(values[0], *values.last().unwrap(), deepest);
            let report = project_perpetual_equity_report(EquityReportInput {
                score_window: None, position_intervals: None,
                run_id: "fixture".into(), candidate_id: "candidate".into(), source_hash: "a".repeat(64),
                currency: "USD".into(), money_scale: 0,
                valuations: Some(values.iter().enumerate().map(|(i, value)| ValuationRow {
                    observation_time_ns: i.to_string(), session_label: if i == 0 { "2025-12-31" } else { "2026-01-01" }.into(),
                    opening_equity_anchor: i == 0, equity_atoms: value.to_string(),
                }).collect()),
            }).unwrap().statistics.unwrap();
            assert_eq!(native, (report.recovery_factor, report.recovery_factor_reason));
        }
        assert_eq!(observed_recovery_factor(100, 100, -0.2), (Some(0.0), None));
        assert_eq!(observed_recovery_factor(0, 10, -0.2).1, Some("non_positive_opening_equity"));
    }
}

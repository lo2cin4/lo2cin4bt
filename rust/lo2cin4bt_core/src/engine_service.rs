use crate::runtime_coverage::{
    run_market_data_bundle_v3_coverage_probe, MarketDataBundleV3CoverageProbeInput,
};
use crate::{
    execute_engine_request_batch_v3_with_callbacks,
    materialize_execution_timeline_from_ingress, preflight_metrics_parquet,
    project_backtest_detail_bundle, project_plot_bundle,
    run_accounting, run_binance_market_data_ingress, run_binance_market_data_ingress_multi,
    run_binance_market_data_reference_ingress, run_calendar_overlay_batch,
    run_coinbase_market_data_ingress, run_coinbase_market_data_ingress_multi,
    run_coinbase_market_data_reference_ingress, run_csv_market_data_ingress,
    run_daily_rank_accounting, run_daily_rank_accounting_batch, run_metrics_batch,
    run_metrics_parquet, run_metrics_parquet_files, run_parquet_market_data_ingress,
    run_python_connector_ingress, run_rank_selection, run_reset_timer_batch,
    run_single_asset_calendar_same_session_batch, run_single_asset_next_open_signal_batch,
    run_single_asset_next_open_signal_timeline, run_timeline_accounting,
    validate_reference_ingress_artifact, AccountingInput, BacktestDetailProjectionInput,
    BinanceCancellation, BinanceMarketDataIngressInput, BinanceMultiMarketDataIngressInput,
    BinanceReqwestTransport, CalendarOverlayBatchInput, CalendarSameSessionBatchInput,
    CoinbaseCancellation, CoinbaseMarketDataIngressInput, CoinbaseMultiMarketDataIngressInput,
    CoinbaseReqwestTransport, CsvMarketDataIngressInput, DailyRankAccountingInput,
    DailyRankBatchInput, EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input,
    EngineRequestV2, EngineRuntimeError, MarketDataBundleV3AtomicIngressSealInput,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput, MarketDataIngressTimelineInput,
    MetricsBatchInput, MetricsParquetFilesInput, MetricsParquetInput,
    ParquetMarketDataIngressInput, PlotProjectionInput, RankSelectionInput,
    ReferenceIngressValidationInput, ResetTimerBatchInput, SingleAssetNextOpenSignalInput,
    SingleAssetSignalBatchInput, TimelineAccountingInput, MARKET_DATA_BUNDLE_V3_CONTRACT_ID,
    MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub const ENGINE_SERVICE_PROTOCOL_VERSION: &str = "engine_service.v1";
pub const ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES: usize = 64 * 1024 * 1024;
pub const ENGINE_SERVICE_MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
pub const MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct JsonByteCounter {
    bytes: usize,
}

impl Write for JsonByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("serialized JSON byte count overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn serialized_json_size<T: Serialize + ?Sized>(value: &T) -> Result<usize, serde_json::Error> {
    let mut counter = JsonByteCounter::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.bytes)
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineServiceCommand {
    Health,
    Capabilities,
    ValidateEngineRequest,
    CompileStrategyConfig,
    ValidateWfaConfig,
    Prepare,
    BindSealed,
    Execute,
    ExecuteEngineRequest,
    ExecuteEngineRequestBatch,
    Cancel,
    Shutdown,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineOperation {
    StrategyCompositionSavedProjection,
    StrategyCompositionTableView,
    StrategyCompositionFiles,
    StrategyCompositionAnalysisFiles,
    StrategyCompositionBenchmarkFiles,
    Accounting,
    TimelineAccounting,
    SignalTimeline,
    SignalTimelineBatch,
    CalendarSameSessionBatch,
    CalendarOverlayBatch,
    ResetTimerBatch,
    MetricsBatch,
    MetricsParquetPreflight,
    MetricsParquet,
    MetricsParquetFiles,
    RankSelection,
    DailyRankAccounting,
    DailyRankBatch,
    PlotBundle,
    CashPriceSource,
    PerpetualTradeReport,
    PerpetualEquityReport,
    CashAnalysis,
    PerpetualBenchmarkReport,
    MarketPriceReference,
    BacktestDetailBundle,
    CsvMarketDataIngress,
    CompositionBenchmarkImport,
    DesktopCompositionAdmission,
    DesktopCompositionRun,
    DesktopSelectedReplay,
    DesktopMarketDataIngress,
    DesktopBacktestExecute,
    DesktopPerpetualReport,
    DesktopWfaExecute,
    ParquetMarketDataIngress,
    PythonConnectorIngress,
    BinanceMarketDataIngress,
    CoinbaseMarketDataIngress,
    MarketDataIngressTimeline,
    ReferenceIngressValidate,
    MarketDataBundleV3Replay,
    MarketDataBundleV3CoverageProbe,
    MarketDataBundleV3Seal,
    MarketDataBundleV3AtomicIngressSeal,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EngineResourceBudget {
    #[serde(default)]
    pub max_payload_bytes: Option<usize>,
    #[serde(default)]
    pub max_operation_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineServiceRequest {
    pub protocol_version: String,
    pub request_id: String,
    pub command: EngineServiceCommand,
    #[serde(default)]
    pub operation: Option<EngineOperation>,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub deadline_unix_ms: Option<u64>,
    #[serde(default)]
    pub resource_budget: EngineResourceBudget,
}

pub struct MeasuredEngineServiceRequest {
    request: EngineServiceRequest,
    payload_bytes: usize,
}

impl MeasuredEngineServiceRequest {
    pub fn new(request: EngineServiceRequest) -> Result<Self, Box<(EngineServiceRequest, String)>> {
        match serialized_json_size(&request.payload) {
            Ok(payload_bytes) => Ok(Self {
                request,
                payload_bytes,
            }),
            Err(error) => Err(Box::new((request, error.to_string()))),
        }
    }

    pub fn request(&self) -> &EngineServiceRequest {
        &self.request
    }

    pub fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineServiceStatus {
    Progress,
    Ok,
    Error,
    ShuttingDown,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineServiceError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineServiceResponse {
    pub protocol_version: String,
    pub request_id: String,
    pub status: EngineServiceStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<EngineOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<EngineServiceError>,
}

impl EngineServiceResponse {
    pub fn progress(request: &EngineServiceRequest, result: Value) -> Self {
        Self {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: request.request_id.clone(),
            status: EngineServiceStatus::Progress,
            operation: request.operation,
            result: Some(result),
            error: None,
        }
    }

    pub fn success(request: &EngineServiceRequest, result: Value) -> Self {
        Self {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: request.request_id.clone(),
            status: EngineServiceStatus::Ok,
            operation: request.operation,
            result: Some(result),
            error: None,
        }
    }

    pub fn failure(request: &EngineServiceRequest, code: &str, message: String) -> Self {
        Self {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: request.request_id.clone(),
            status: EngineServiceStatus::Error,
            operation: request.operation,
            result: None,
            error: Some(EngineServiceError {
                code: code.to_string(),
                message,
                retryable: false,
            }),
        }
    }
}

struct RequestIdentity {
    request_id: String,
    operation: Option<EngineOperation>,
}

impl RequestIdentity {
    fn progress(&self, result: Value) -> EngineServiceResponse {
        EngineServiceResponse {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: self.request_id.clone(),
            status: EngineServiceStatus::Progress,
            operation: self.operation,
            result: Some(result),
            error: None,
        }
    }

    fn success(&self, result: Value) -> EngineServiceResponse {
        EngineServiceResponse {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: self.request_id.clone(),
            status: EngineServiceStatus::Ok,
            operation: self.operation,
            result: Some(result),
            error: None,
        }
    }

    fn diagnostic(&self, diagnostic:crate::preflight::Diagnostic)->EngineServiceResponse {
        let mut reply=self.failure(diagnostic.code,diagnostic.message.clone());
        reply.result=Some(serde_json::json!({"diagnostics":[diagnostic]}));
        reply
    }

    fn failure(&self, code: &str, message: String) -> EngineServiceResponse {
        EngineServiceResponse {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: self.request_id.clone(),
            status: EngineServiceStatus::Error,
            operation: self.operation,
            result: None,
            error: Some(EngineServiceError {
                code: code.to_string(),
                message,
                retryable: false,
            }),
        }
    }

    fn result_or_failure(&self, result: Result<Value, String>) -> EngineServiceResponse {
        match result {
            Ok(value) => self.success(value),
            Err(message) => self.failure(service_error_code_for_message(&message), message),
        }
    }

    fn runtime_result_or_failure(
        &self,
        result: Result<Value, EngineRuntimeError>,
    ) -> EngineServiceResponse {
        match result {
            Ok(value) => self.success(value),
            Err(error) => self.failure(error.error_code(), error.to_string()),
        }
    }
}

fn service_error_code_for_message(message: &str) -> &'static str {
    if message.contains("negative target weight for ")
        && message.contains("not allowed in long-only timeline accounting")
    {
        "negative_target_short_forbidden"
    } else {
        "operation_failed"
    }
}

fn enforce_post_operation_budget(
    identity: &RequestIdentity,
    response: EngineServiceResponse,
    started: Instant,
    max_operation_ms: Option<u64>,
    deadline_unix_ms: Option<u64>,
) -> EngineServiceResponse {
    if let Some(max_operation_ms) = max_operation_ms {
        if started.elapsed().as_millis() > u128::from(max_operation_ms) {
            return identity.failure(
                "resource_budget_exceeded",
                format!("operation exceeded {max_operation_ms}ms budget"),
            );
        }
    }
    if deadline_unix_ms.is_some_and(|deadline| now_unix_ms() > deadline) {
        return identity.failure(
            "deadline_exceeded",
            "request deadline elapsed during execution".to_string(),
        );
    }
    response
}

fn require_active_engine_request_bundle_contract(
    identity: &RequestIdentity,
    payload: &Value,
) -> Result<(), Box<EngineServiceResponse>> {
    let actual = payload
        .get("market_data_bundle")
        .and_then(|bundle| bundle.get("schema_version"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    if actual != MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION {
        return Err(Box::new(identity.failure(
            "unsupported_contract_version",
            format!(
                "market_data_bundle schema {actual} is unsupported; expected {MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION}"
            ),
        )));
    }
    Ok(())
}

pub fn handle_engine_service_request(request: EngineServiceRequest) -> EngineServiceResponse {
    match MeasuredEngineServiceRequest::new(request) {
        Ok(measured) => handle_measured_engine_service_request(measured),
        Err(error) => EngineServiceResponse::failure(
            &error.0,
            "invalid_request",
            format!("unable to size request payload: {}", error.1),
        ),
    }
}

pub fn handle_measured_engine_service_request(
    measured: MeasuredEngineServiceRequest,
) -> EngineServiceResponse {
    handle_measured_engine_service_request_with_cancellation_and_progress(
        measured,
        || false,
        |_| {},
    )
}

pub fn handle_measured_engine_service_request_with_cancellation<F>(
    measured: MeasuredEngineServiceRequest,
    canceled: F,
) -> EngineServiceResponse
where
    F: Fn() -> bool,
{
    handle_measured_engine_service_request_with_cancellation_and_progress(
        measured,
        canceled,
        |_| {},
    )
}

pub fn handle_measured_engine_service_request_with_cancellation_and_progress<F, P>(
    measured: MeasuredEngineServiceRequest,
    canceled: F,
    progress: P,
) -> EngineServiceResponse
where
    F: Fn() -> bool,
    P: Fn(EngineServiceResponse),
{
    let payload_bytes = measured.payload_bytes;
    let request = measured.request;
    if request.protocol_version != ENGINE_SERVICE_PROTOCOL_VERSION {
        return EngineServiceResponse::failure(
            &request,
            "unsupported_protocol",
            format!("unsupported protocol_version: {}", request.protocol_version),
        );
    }
    if request.request_id.trim().is_empty() {
        return EngineServiceResponse::failure(
            &request,
            "invalid_request",
            "request_id cannot be empty".to_string(),
        );
    }
    if let Some(deadline) = request.deadline_unix_ms {
        if now_unix_ms() > deadline {
            return EngineServiceResponse::failure(
                &request,
                "deadline_exceeded",
                "request deadline elapsed before execution".to_string(),
            );
        }
    }
    if payload_bytes > ENGINE_SERVICE_MAX_PAYLOAD_BYTES {
        return EngineServiceResponse::failure(
            &request,
            "resource_budget_exceeded",
            format!("payload uses {payload_bytes} bytes; server ceiling is {ENGINE_SERVICE_MAX_PAYLOAD_BYTES}"),
        );
    }
    if let Some(max_bytes) = request.resource_budget.max_payload_bytes {
        if max_bytes > ENGINE_SERVICE_MAX_PAYLOAD_BYTES {
            return EngineServiceResponse::failure(
                &request,
                "invalid_request",
                "max_payload_bytes cannot raise the Rust server ceiling".to_string(),
            );
        }
        if payload_bytes > max_bytes {
            return EngineServiceResponse::failure(
                &request,
                "resource_budget_exceeded",
                format!("payload uses {payload_bytes} bytes; budget is {max_bytes}"),
            );
        }
    }
    if matches!(
        request.operation,
        Some(
            EngineOperation::MarketDataBundleV3Replay
                | EngineOperation::MarketDataBundleV3CoverageProbe
                | EngineOperation::MarketDataBundleV3Seal
                | EngineOperation::MarketDataBundleV3AtomicIngressSeal
        )
    ) {
        match request.resource_budget.max_payload_bytes {
            Some(limit) if limit <= MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES => {}
            _ => {
                return EngineServiceResponse::failure(
                    &request,
                    "invalid_request",
                    format!("MarketDataBundle v3 requires max_payload_bytes <= {MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES}"),
                )
            }
        }
    }

    let EngineServiceRequest {
        protocol_version: _,
        request_id,
        command,
        operation,
        payload,
        deadline_unix_ms,
        resource_budget,
    } = request;
    let identity = RequestIdentity {
        request_id,
        operation,
    };

    let deadline_canceled = || deadline_unix_ms.is_some_and(|deadline| now_unix_ms() > deadline);
    let should_cancel = || canceled() || deadline_canceled();

    match command {
        EngineServiceCommand::Health => identity.success(
            serde_json::json!({"ready": true, "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION}),
        ),
        EngineServiceCommand::Capabilities => identity.success(serde_json::json!({
            "strategy_blocks": crate::strategy_compiler::blocks::capabilities(),
            "engine_request_schema_version": crate::engine_request::ENGINE_REQUEST_SCHEMA_VERSION,
            "engine_request_contract_id": crate::engine_request::ENGINE_REQUEST_CONTRACT_ID,
            "market_data_bundle_schema_version": MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION,
            "market_data_bundle_contract_id": MARKET_DATA_BUNDLE_V3_CONTRACT_ID,
            "operations": [
                "strategy_composition_saved_projection",
                "strategy_composition_table_view",
                "strategy_composition_files",
                "strategy_composition_analysis_files",
                "strategy_composition_benchmark_files",
                "accounting", "timeline_accounting", "signal_timeline",
                "signal_timeline_batch", "calendar_same_session_batch",
                "calendar_overlay_batch", "reset_timer_batch", "metrics_batch",
                "metrics_parquet_preflight", "metrics_parquet", "metrics_parquet_files", "rank_selection", "daily_rank_accounting",
                "daily_rank_batch", "plot_bundle", "cash_price_source", "perpetual_trade_report", "perpetual_equity_report", "cash_analysis", "perpetual_benchmark_report", "market_price_reference", "backtest_detail_bundle",
                "csv_market_data_ingress", "parquet_market_data_ingress", "composition_benchmark_import",
                "desktop_composition_admission", "desktop_composition_run", "desktop_selected_replay",
                "desktop_market_data_ingress",
                "python_connector_ingress",
                "market_data_ingress_timeline",
                "reference_ingress_validate",
                "market_data_bundle_v3_replay", "market_data_bundle_v3_seal",
                "market_data_bundle_v3_coverage_probe",
                "market_data_bundle_v3_atomic_ingress_seal"
            ],
            "commands": ["health", "capabilities", "prepare", "bind_sealed", "validate_engine_request", "compile_strategy_config", "validate_wfa_config", "execute", "execute_engine_request", "execute_engine_request_batch", "cancel", "shutdown"]
        })),
        EngineServiceCommand::ValidateWfaConfig => {
            match crate::wfa_planner::validate(&payload) {
                Ok(reference) => identity.success(serde_json::json!({"valid":true,"strategy_run_path":reference})),
                Err(error) => identity.failure("invalid_wfa_config", error),
            }
        }
        EngineServiceCommand::CompileStrategyConfig => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Input {
                content: String,
                #[serde(default)]
                new_account_only: bool,
            }
            let input = match serde_json::from_value::<Input>(payload) {
                Ok(input) => input,
                Err(error) => return identity.failure("invalid_request", error.to_string()),
            };
            use crate::strategy_compiler::{compile, CompileError};
            match compile(input.content.as_bytes(), input.new_account_only) {
                Ok(result) => identity.success(result),
                Err(CompileError::Preflight(error)) => identity.diagnostic(error),
                Err(error @ CompileError::UnsupportedWorkflow) => {
                    identity.failure("unsupported_workflow", error.to_string())
                }
                Err(error @ CompileError::UnsupportedExtension(_)) => {
                    identity.failure("unsupported_extension", error.to_string())
                }
                Err(error) => identity.failure("invalid_strategy_config", error.to_string()),
            }
        }
        EngineServiceCommand::Prepare | EngineServiceCommand::BindSealed => {
            match crate::preflight::command(command == EngineServiceCommand::BindSealed, payload, &should_cancel) {
                Ok(value) => identity.success(value),
                Err(diagnostic) => identity.diagnostic(diagnostic),
            }
        }
        EngineServiceCommand::ValidateEngineRequest => {
            match serde_json::from_value::<EngineRequestV2>(payload) {
                Err(error) => identity.failure("invalid_request", error.to_string()),
                Ok(engine_request) => match engine_request.validate() {
                    Err(error) => {
                        identity.failure(error.error_code(), error.to_string())
                    }
                    Ok(()) => identity.success(serde_json::json!({
                        "valid": true,
                        "request_id": engine_request.request_id,
                        "request_hash": engine_request.request_hash
                    })),
                },
            }
        }
        EngineServiceCommand::Execute => {
            let started = Instant::now();
            let response = match operation {
                Some(operation) => identity.result_or_failure(
                    execute_operation_with_cancellation_and_progress(
                        operation,
                        payload,
                        &should_cancel,
                        &|value| progress(identity.progress(value)),
                    ),
                ),
                None => identity.failure(
                    "invalid_request",
                    "execute command requires operation".to_string(),
                ),
            };
            enforce_post_operation_budget(
                &identity,
                response,
                started,
                resource_budget.max_operation_ms,
                deadline_unix_ms,
            )
        }
        EngineServiceCommand::ExecuteEngineRequest => {
            let started = Instant::now();
            let response = match require_active_engine_request_bundle_contract(&identity, &payload)
            {
                Ok(()) => {
                    let mut payload = payload;
                    let admission = payload.as_object_mut().and_then(|o|o.remove("admission")).map(serde_json::from_value::<crate::preflight::Admission>).transpose();
                    let mode = payload.as_object_mut().and_then(|object|object.remove("result_materialization"));
                    let mode = mode.map(serde_json::from_value::<crate::engine_runtime::ResultMaterializationV1>)
                        .unwrap_or(Ok(crate::engine_runtime::ResultMaterializationV1::Full));
                    match mode {
                        Err(error) => identity.failure("invalid_request",error.to_string()),
                        Ok(mode) => match serde_json::from_value::<EngineRequestExecutionV3Input>(payload) {
                            Err(error) => identity.failure("invalid_request",error.to_string()),
                            Ok(input) => match admission {
                            Err(e)=>identity.failure("invalid_request",e.to_string()),
                            Ok(a)=>match crate::preflight::execution_guard(&input.engine_request,&input.market_data_bundle,a.as_ref()) {
                                Err(d)=>identity.diagnostic(d),
                                Ok(())=>identity.runtime_result_or_failure(
                                crate::engine_runtime::execute_engine_request_v3_retained_with_callbacks(
                                    input,mode,&should_cancel,&|value|progress(identity.progress(value)))),
                            },
                            },
                        }
                    }
                }
                Err(response) => *response,
            };
            enforce_post_operation_budget(
                &identity,
                response,
                started,
                resource_budget.max_operation_ms,
                deadline_unix_ms,
            )
        }
        EngineServiceCommand::ExecuteEngineRequestBatch => {
            let started = Instant::now();
            let response = match require_active_engine_request_bundle_contract(&identity, &payload)
            {
                Ok(()) => {
                    let mut payload=payload;
                    let admissions=payload.as_object_mut().and_then(|o|o.remove("admissions")).map(serde_json::from_value::<Vec<crate::preflight::Admission>>).transpose();
                    match serde_json::from_value::<EngineRequestBatchExecutionV3Input>(payload) {
                        Err(error) => identity.failure("invalid_request", error.to_string()),
                        Ok(input) => match admissions {
                            Err(e)=>identity.failure("invalid_request",e.to_string()),
                            Ok(Some(ref values)) if values.len()!=input.engine_requests.len()=>identity.failure("invalid_request","one admission is required for each candidate".into()),
                            Ok(values)=>match input.engine_requests.iter().enumerate().try_for_each(|(i,request)|crate::preflight::execution_guard(request,&input.market_data_bundle,values.as_ref().map(|v|&v[i]))) {
                                Err(d)=>identity.diagnostic(d),
                                Ok(())=>identity
                            .runtime_result_or_failure(execute_engine_request_batch_v3_with_callbacks(
                                input,
                                &identity.request_id,
                                &should_cancel,
                                &|value| progress(identity.progress(value)),
                            )),
                            },
                        },
                    }
                }
                Err(response) => *response,
            };
            enforce_post_operation_budget(
                &identity,
                response,
                started,
                resource_budget.max_operation_ms,
                deadline_unix_ms,
            )
        }
        EngineServiceCommand::Cancel => {
            let target = payload
                .get("target_request_id")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(str::to_string);
            match target {
                Some(target) => identity.success(
                    serde_json::json!({"accepted": true, "target_request_id": target}),
                ),
                None => identity.failure(
                    "invalid_request",
                    "cancel command requires payload.target_request_id".to_string(),
                ),
            }
        }
        EngineServiceCommand::Shutdown => EngineServiceResponse {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: identity.request_id,
            status: EngineServiceStatus::ShuttingDown,
            operation: None,
            result: Some(serde_json::json!({"accepted": true})),
            error: None,
        },
    }
}

fn parse_and_run<T, R, F>(payload: Value, run: F) -> Result<Value, String>
where
    T: for<'de> Deserialize<'de>,
    R: Serialize,
    F: FnOnce(T) -> Result<R, String>,
{
    let input = serde_json::from_value::<T>(payload).map_err(|exc| exc.to_string())?;
    let output = run(input)?;
    serde_json::to_value(output).map_err(|exc| exc.to_string())
}

fn required_text(payload: &Value, key: &str) -> Result<String, String> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("{key} is required"))
}

fn parse_utc(payload: &Value, key: &str) -> Result<DateTime<Utc>, String> {
    let raw = required_text(payload, key)?;
    DateTime::parse_from_rfc3339(&raw)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|error| format!("{key} must be RFC3339 UTC: {error}"))
}

#[cfg(windows)]
fn is_windows_reparse_point(metadata: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    metadata.file_attributes() & 0x400 != 0
}

#[cfg(not(windows))]
fn is_windows_reparse_point(_metadata: &std::fs::Metadata) -> bool {
    false
}

fn ingress_output_path(payload: &Value) -> Result<PathBuf, String> {
    let raw = required_text(payload, "output_path")?;
    let path = PathBuf::from(raw);
    if !path.is_absolute()
        || path.file_name().is_none()
        || path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err("output_path must be an absolute confined file path without '..'".to_string());
    }
    let Some(parent) = path.parent() else {
        return Err("output_path must have a parent directory".to_string());
    };
    if parent.parent().is_none() {
        return Err("output_path parent directory cannot be a filesystem root".to_string());
    }
    if let Ok(meta) = std::fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() || is_windows_reparse_point(&meta) {
            return Err("output_path cannot target a symlink".to_string());
        }
    }
    let mut nearest_existing_parent = None;
    for ancestor in parent.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        match std::fs::symlink_metadata(ancestor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || is_windows_reparse_point(&meta) {
                    return Err("output_path ancestor contains a symlink".to_string());
                }
                if nearest_existing_parent.is_none() {
                    if !meta.is_dir() {
                        return Err("output_path parent is not a directory".to_string());
                    }
                    nearest_existing_parent = Some(ancestor.to_path_buf());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("output_path ancestor inspect failed: {error}")),
        }
    }
    if let Some(root_raw) = payload.get("output_root").and_then(Value::as_str) {
        let root_path = PathBuf::from(root_raw);
        let root_canon = root_path
            .canonicalize()
            .map_err(|error| format!("output_root cannot be resolved: {error}"))?;
        let existing_parent = nearest_existing_parent
            .ok_or_else(|| "output_path has no existing ancestor".to_string())?;
        let parent_canon = existing_parent
            .canonicalize()
            .map_err(|error| format!("output_path parent cannot be resolved: {error}"))?;
        if !parent_canon.starts_with(&root_canon) {
            return Err("output_path escapes declared output_root".to_string());
        }
    }
    Ok(path)
}

fn validate_native_provider_request(
    payload: &Value,
    provider_id: &str,
    connector_id: &str,
    schema_version: &str,
) -> Result<(), String> {
    if required_text(payload, "schema_version")? != schema_version {
        return Err(format!("schema_version must be {schema_version}"));
    }
    if required_text(payload, "provider_id")? != provider_id
        || required_text(payload, "connector_id")? != connector_id
    {
        return Err("provider and connector identity do not match the native route".to_string());
    }
    let cancellation = payload
        .get("cancellation")
        .ok_or_else(|| "cancellation is required".to_string())?;
    let token_id = required_text(cancellation, "token_id")?;
    if token_id.len() > 256 || required_text(cancellation, "checkpoint")? != "between_batches" {
        return Err(
            "cancellation requires a bounded token and between_batches checkpoint".to_string(),
        );
    }
    Ok(())
}

pub(crate) fn run_binance_market_data_ingress_service(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    validate_native_provider_request(
        &payload,
        "binance",
        "binance_rust_v1",
        "binance_market_data_ingress_request.v1",
    )?;
    let cancellation = payload
        .get("cancellation")
        .ok_or_else(|| "cancellation is required".to_string())?;
    let symbols = payload
        .get("symbols")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .filter(|values| !values.is_empty())
        .unwrap_or_else(|| vec![required_text(&payload, "symbol").unwrap_or_default()]);
    if symbols.iter().any(|symbol| symbol.is_empty()) {
        return Err("symbol is required".to_string());
    }
    let source_identity = required_text(&payload, "source_identity")?;
    let market: crate::binance_market_data_ingress::BinanceMarket = match payload.get("market_type")
    {
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| "unsupported Binance market_type".to_string())?,
        None => Default::default(),
    };
    let account_config = payload
        .get("account_inputs")
        .map(|value| {
            serde_json::from_value::<crate::perpetual_account_data::AccountInputConfig>(
                value.clone(),
            )
        })
        .transpose()
        .map_err(|e| format!("account_inputs invalid: {e}"))?;
    if let Some(config) = &account_config {
        config.interval_ms()?;
        if market != crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual
            || payload.get("stream_role").and_then(Value::as_str) != Some("execution")
        {
            return Err("account_inputs requires perpetual execution".into());
        }
    }
    if market == crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual
        && (payload.get("cash_execution_evidence").is_some()
            || payload.get("stream_role").and_then(Value::as_str) != Some("execution"))
    {
        return Err("perpetual ingress requires execution role without cash evidence; account model pending".into());
    }
    let start = parse_utc(&payload, "start")?;
    let end = parse_utc(&payload, "end")?;
    let interval = required_text(&payload, "interval")?;
    let batch_rows = payload
        .get("batch_rows")
        .and_then(Value::as_u64)
        .ok_or_else(|| "batch_rows is required".to_string())? as usize;
    let max_live_bytes = payload
        .get("max_live_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| "max_live_bytes is required".to_string())? as usize;
    let max_attempts = payload
        .get("max_attempts")
        .and_then(Value::as_u64)
        .ok_or_else(|| "max_attempts is required".to_string())? as usize;
    let cancellation = BinanceCancellation {
        token_id: required_text(cancellation, "token_id")?,
        checkpoint: required_text(cancellation, "checkpoint")?,
    };
    let output_path = ingress_output_path(&payload)?;
    let cash_evidence_request = payload.get("cash_execution_evidence");
    let cash_evidence_metadata = if let Some(cash_request) = cash_evidence_request {
        if payload.get("stream_role").and_then(Value::as_str) != Some("execution") {
            return Err(
                "cash execution evidence opt-in requires execution stream_role".to_string(),
            );
        }
        let session_windows = payload
            .get("session_windows")
            .ok_or_else(|| "cash evidence session_windows is required".to_string())?;
        let calendar_rules_version = required_text(&payload, "calendar_rules_version")?;
        crate::binance_market_data_ingress::validate_binance_cash_evidence_request(
            cash_request,
            &source_identity,
            "binance_rust_v1",
            session_windows,
            &calendar_rules_version,
        )?;
        Some((session_windows.clone(), calendar_rules_version))
    } else {
        None
    };
    let mut transport =
        BinanceReqwestTransport::for_market(market).map_err(|error| error.to_string())?;
    let contract_spec = if market == crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual {
        let digest = required_text(&payload, "archived_contract_spec_sha256")?;
        transport.bind_archived_contract_spec(&digest, &symbols)?;
        progress(serde_json::json!({"stage":"dataloader","provider":"binance","unit":"contract_spec","sha256":digest}));
        Some(digest)
    } else {
        if payload.get("archived_contract_spec_sha256").is_some() {
            return Err("Binance archived contract spec requires USDT perpetual ingress".into());
        }
        None
    };
    if symbols.len() > 1 {
        let input = BinanceMultiMarketDataIngressInput {
            market,
            symbols: symbols.clone(),
            source_identity: source_identity.clone(),
            start,
            end,
            interval: interval.clone(),
            batch_rows,
            max_live_bytes,
            max_attempts,
            cancellation,
        };
        let result = run_binance_market_data_ingress_multi(
            input,
            &mut transport,
            |item| {
                progress(serde_json::json!({
                    "stage": "dataloader",
                    "provider": "binance",
                    "unit": "page",
                    "pages_completed": item.pages_completed,
                    "total_pages": item.total_pages,
                    "rows_completed": item.rows_completed,
                }));
                canceled()
            },
            output_path,
        )
        .map_err(|error| error.to_string())?;
        let mut response = serde_json::json!({
            "schema_version": "binance_market_data_ingress_result.v1",
            "contract_id": "lo2cin4bt.binance_market_data_ingress_result.v1",
            "trust_state": "rust_validated",
            "status": "sealed",
            "provider_id": result.provider_id,
            "connector_id": result.connector_id,
            "output_contract": result.output_contract,
            "ingress_path": result.ingress_path,
            "atomic_publish": result.atomic_publish,
            "source_identity": result.source_identity,
            "market_type": market,
            "symbols": result.symbols,
            "pages_completed": result.pages_completed,
            "rows_completed": result.rows_completed,
            "batch_count": result.batch_count,
            "attempts_total": result.attempts_total,
            "peak_live_bytes": result.peak_live_bytes,
            "source_hash": result.source_hash,
            "logical_rows_hash": result.logical_rows_hash,
            "cancellation": {"token_id": result.cancellation.token_id, "checkpoint": result.cancellation.checkpoint},
            "validation_state": result.validation_state,
        });
        if let Some(digest) = &contract_spec {
            response["archived_contract_spec_sha256"] = serde_json::json!(digest);
        }
        if let (Some(cash_request), Some((session_windows, calendar_rules_version))) =
            (cash_evidence_request, cash_evidence_metadata.as_ref())
        {
            let execution_path = result.ingress_path.as_deref().ok_or_else(|| {
                "native Binance ingress did not publish its execution artifact".to_string()
            })?;
            response["cash_execution_evidence_artifact"] = tee_binance_cash_artifact_or_cleanup(
                execution_path,
                cash_request,
                &source_identity,
                "binance_rust_v1",
                session_windows,
                calendar_rules_version,
                &interval,
                canceled,
            )?;
        }
        attach_binance_account_inputs(
            &mut response,
            &mut transport,
            account_config.as_ref(),
            &symbols,
            start,
            end,
            canceled,
        )?;
        return Ok(response);
    }
    let input = BinanceMarketDataIngressInput {
        market,
        symbol: symbols[0].clone(),
        source_identity: source_identity.clone(),
        start,
        end,
        interval: interval.clone(),
        batch_rows,
        max_live_bytes,
        max_attempts,
        cancellation,
    };
    if payload.get("stream_role").and_then(Value::as_str) == Some("reference") {
        transport.use_public_spot_reference_endpoint();
        let feature_id = required_text(&payload, "feature_id")?;
        let result = run_binance_market_data_reference_ingress(
            input,
            feature_id,
            &mut transport,
            |item| {
                progress(serde_json::json!({
                    "stage": "dataloader",
                    "provider": "binance",
                    "unit": "page",
                    "pages_completed": item.pages_completed,
                    "total_pages": item.total_pages,
                    "rows_completed": item.rows_completed,
                }));
                canceled()
            },
            output_path,
        )
        .map_err(|error| error.to_string())?;
        let ingress_path = result.ingress_path.clone().ok_or_else(|| {
            "native Binance reference ingress did not publish an artifact".to_string()
        })?;
        return Ok(serde_json::json!({
            "schema_version": "binance_market_data_ingress_result.v1",
            "contract_id": "lo2cin4bt.binance_market_data_ingress_result.v1",
            "trust_state": "rust_validated",
            "status": "sealed",
            "provider_id": result.provider_id,
            "connector_id": result.connector_id,
            "output_contract": result.output_contract,
            "ingress_path": ingress_path,
            "atomic_publish": result.atomic_publish,
            "source_identity": result.source_identity,
            "pages_completed": result.pages_completed,
            "rows_completed": result.rows_completed,
            "batch_count": result.batch_count,
            "attempts_total": result.attempts_total,
            "peak_live_bytes": result.peak_live_bytes,
            "source_hash": result.source_hash,
            "logical_rows_hash": result.logical_rows_hash,
            "cancellation": {"token_id": result.cancellation.token_id, "checkpoint": result.cancellation.checkpoint},
            "validation_state": result.validation_state,
        }));
    }
    let result = run_binance_market_data_ingress(
        input,
        &mut transport,
        |item| {
            progress(serde_json::json!({
                "stage": "dataloader",
                "provider": "binance",
                "unit": "page",
                "pages_completed": item.pages_completed,
                "total_pages": item.total_pages,
                "rows_completed": item.rows_completed,
            }));
            canceled()
        },
        output_path,
    )
    .map_err(|error| error.to_string())?;
    let ingress_path = result
        .ingress_path
        .clone()
        .ok_or_else(|| "native Binance ingress did not publish an artifact".to_string())?;
    let mut response = serde_json::json!({
        "schema_version": "binance_market_data_ingress_result.v1",
        "contract_id": "lo2cin4bt.binance_market_data_ingress_result.v1",
        "trust_state": "rust_validated",
        "status": "sealed",
        "provider_id": result.provider_id,
        "connector_id": result.connector_id,
        "output_contract": result.output_contract,
        "ingress_path": ingress_path,
        "atomic_publish": result.atomic_publish,
        "source_identity": result.source_identity,
        "market_type": market,
        "pages_completed": result.pages_completed,
        "rows_completed": result.rows_completed,
        "batch_count": result.batch_count,
        "attempts_total": result.attempts_total,
        "peak_live_bytes": result.peak_live_bytes,
        "source_hash": result.source_hash,
        "logical_rows_hash": result.logical_rows_hash,
        "cancellation": {
            "token_id": result.cancellation.token_id,
            "checkpoint": result.cancellation.checkpoint
        },
        "validation_state": result.validation_state,
    });
    if let Some(digest) = &contract_spec {
        response["archived_contract_spec_sha256"] = serde_json::json!(digest);
    }
    if let (Some(cash_request), Some((session_windows, calendar_rules_version))) =
        (cash_evidence_request, cash_evidence_metadata.as_ref())
    {
        let execution_path = result.ingress_path.as_deref().ok_or_else(|| {
            "native Binance ingress did not publish its execution artifact".to_string()
        })?;
        response["cash_execution_evidence_artifact"] = tee_binance_cash_artifact_or_cleanup(
            execution_path,
            cash_request,
            &source_identity,
            "binance_rust_v1",
            session_windows,
            calendar_rules_version,
            &interval,
            canceled,
        )?;
    }
    attach_binance_account_inputs(
        &mut response,
        &mut transport,
        account_config.as_ref(),
        &symbols,
        start,
        end,
        canceled,
    )?;
    Ok(response)
}

fn attach_binance_account_inputs(
    response: &mut Value,
    transport: &mut BinanceReqwestTransport,
    config: Option<&crate::perpetual_account_data::AccountInputConfig>,
    symbols: &[String],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    if let Some(config) = config {
        let path = PathBuf::from(required_text(response, "ingress_path")?);
        let root = path
            .parent()
            .ok_or_else(|| "account_inputs output root missing".to_string())?;
        let descriptor = match transport.account_inputs(
            config,
            symbols,
            start.timestamp_millis(),
            end.timestamp_millis(),
            root,
            canceled,
        ) {
            Ok(descriptor) => descriptor,
            Err(error) => {
                let _ = std::fs::remove_file(&path);
                return Err(error);
            }
        };
        response["account_inputs"] = match serde_json::to_value(descriptor) {
            Ok(value) => value,
            Err(error) => {
                let _ = std::fs::remove_file(&path);
                return Err(error.to_string());
            }
        };
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn tee_binance_cash_artifact_or_cleanup(
    execution_path: &str,
    cash_request: &Value,
    source_identity: &str,
    connector_id: &str,
    session_windows: &Value,
    calendar_rules_version: &str,
    interval: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    match crate::binance_market_data_ingress::tee_binance_cash_execution_evidence_v2(
        execution_path,
        cash_request,
        source_identity,
        connector_id,
        session_windows,
        calendar_rules_version,
        interval,
        canceled,
    ) {
        Ok(descriptor) => Ok(descriptor),
        Err(error) => {
            // This exact parent artifact was created by this call under the
            // allocator-issued provider root. If the opt-in tee fails, remove
            // it so the caller cannot mistake a half-completed request for a
            // usable execution bundle.
            let _ = std::fs::remove_file(PathBuf::from(execution_path));
            Err(error)
        }
    }
}

pub(crate) fn run_coinbase_market_data_ingress_service(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    validate_native_provider_request(
        &payload,
        "coinbase",
        "coinbase_rust_v1",
        "coinbase_market_data_ingress_request.v1",
    )?;
    let cancellation = payload
        .get("cancellation")
        .ok_or_else(|| "cancellation is required".to_string())?;
    let product_ids = payload
        .get("product_ids")
        .or_else(|| payload.get("symbols"))
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .filter(|values| !values.is_empty())
        .unwrap_or_else(|| vec![required_text(&payload, "product_id").unwrap_or_default()]);
    if product_ids.iter().any(|product_id| product_id.is_empty()) {
        return Err("product_id is required".to_string());
    }
    let source_identity = required_text(&payload, "source_identity")?;
    let start = parse_utc(&payload, "start")?;
    let end = parse_utc(&payload, "end")?;
    let granularity_seconds = payload
        .get("granularity_seconds")
        .and_then(Value::as_i64)
        .ok_or_else(|| "granularity_seconds is required".to_string())?;
    let batch_rows = payload
        .get("batch_rows")
        .and_then(Value::as_u64)
        .ok_or_else(|| "batch_rows is required".to_string())? as usize;
    let max_live_bytes = payload
        .get("max_live_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| "max_live_bytes is required".to_string())? as usize;
    let max_attempts = payload
        .get("max_attempts")
        .and_then(Value::as_u64)
        .ok_or_else(|| "max_attempts is required".to_string())? as usize;
    let cancellation = CoinbaseCancellation {
        token_id: required_text(cancellation, "token_id")?,
        checkpoint: required_text(cancellation, "checkpoint")?,
    };
    let output_path = ingress_output_path(&payload)?;
    let cash_evidence_request = payload.get("cash_execution_evidence");
    let cash_evidence_metadata = if let Some(cash_request) = cash_evidence_request {
        if product_ids.len() > 1 {
            return Err(
                "Coinbase cash execution evidence is not supported for multi-product requests"
                    .to_string(),
            );
        }
        if payload.get("stream_role").and_then(Value::as_str) == Some("reference") {
            return Err(
                "cash execution evidence opt-in requires execution stream_role".to_string(),
            );
        }
        if granularity_seconds != 86400 {
            return Err("Coinbase cash currently requires daily declared bars".to_string());
        }
        let windows = payload
            .get("session_windows")
            .ok_or_else(|| "cash session windows missing".to_string())?;
        let rules = required_text(&payload, "calendar_rules_version")?;
        crate::binance_market_data_ingress::validate_binance_cash_evidence_request(
            cash_request,
            &source_identity,
            "coinbase_rust_v1",
            windows,
            &rules,
        )?;
        Some((windows.clone(), rules))
    } else {
        None
    };
    let mut transport = CoinbaseReqwestTransport::new().map_err(|error| error.to_string())?;
    if product_ids.len() > 1 {
        let input = CoinbaseMultiMarketDataIngressInput {
            product_ids,
            source_identity,
            start,
            end,
            granularity_seconds,
            batch_rows,
            max_live_bytes,
            max_attempts,
            cancellation,
        };
        let result = run_coinbase_market_data_ingress_multi(
            input,
            &mut transport,
            |item| {
                progress(serde_json::json!({
                    "stage": "dataloader",
                    "provider": "coinbase",
                    "unit": "page",
                    "pages_completed": item.pages_completed,
                    "total_pages": item.total_pages,
                    "rows_completed": item.rows_completed,
                }));
                canceled()
            },
            output_path,
        )
        .map_err(|error| error.to_string())?;
        return Ok(serde_json::json!({
            "schema_version": "coinbase_market_data_ingress_result.v1",
            "contract_id": "lo2cin4bt.coinbase_market_data_ingress_result.v1",
            "trust_state": "rust_validated",
            "status": "sealed",
            "provider_id": result.provider_id,
            "connector_id": result.connector_id,
            "output_contract": result.output_contract,
            "ingress_path": result.ingress_path,
            "atomic_publish": result.atomic_publish,
            "source_identity": result.source_identity,
            "product_ids": result.product_ids,
            "pages_completed": result.pages_completed,
            "rows_completed": result.rows_completed,
            "batch_count": result.batch_count,
            "attempts_total": result.attempts_total,
            "peak_live_bytes": result.peak_live_bytes,
            "source_hash": result.source_hash,
            "logical_rows_hash": result.logical_rows_hash,
            "cancellation": {"token_id": result.cancellation.token_id, "checkpoint": result.cancellation.checkpoint},
            "validation_state": result.validation_state,
        }));
    }
    let input = CoinbaseMarketDataIngressInput {
        product_id: product_ids[0].clone(),
        source_identity,
        start,
        end,
        granularity_seconds,
        batch_rows,
        max_live_bytes,
        max_attempts,
        cancellation,
    };
    if payload.get("stream_role").and_then(Value::as_str) == Some("reference") {
        let feature_id = required_text(&payload, "feature_id")?;
        let result = run_coinbase_market_data_reference_ingress(
            input,
            feature_id,
            &mut transport,
            |item| {
                progress(serde_json::json!({
                    "stage": "dataloader",
                    "provider": "coinbase",
                    "unit": "page",
                    "pages_completed": item.pages_completed,
                    "total_pages": item.total_pages,
                    "rows_completed": item.rows_completed,
                }));
                canceled()
            },
            output_path,
        )
        .map_err(|error| error.to_string())?;
        let ingress_path = result.ingress_path.clone().ok_or_else(|| {
            "native Coinbase reference ingress did not publish an artifact".to_string()
        })?;
        return Ok(serde_json::json!({
            "schema_version": "coinbase_market_data_ingress_result.v1",
            "contract_id": "lo2cin4bt.coinbase_market_data_ingress_result.v1",
            "trust_state": "rust_validated",
            "status": "sealed",
            "provider_id": result.provider_id,
            "connector_id": result.connector_id,
            "output_contract": result.output_contract,
            "ingress_path": ingress_path,
            "atomic_publish": result.atomic_publish,
            "source_identity": result.source_identity,
            "pages_completed": result.pages_completed,
            "rows_completed": result.rows_completed,
            "batch_count": result.batch_count,
            "attempts_total": result.attempts_total,
            "peak_live_bytes": result.peak_live_bytes,
            "source_hash": result.source_hash,
            "logical_rows_hash": result.logical_rows_hash,
            "cancellation": {"token_id": result.cancellation.token_id, "checkpoint": result.cancellation.checkpoint},
            "validation_state": result.validation_state,
        }));
    }
    let result = run_coinbase_market_data_ingress(
        input,
        &mut transport,
        |item| {
            progress(serde_json::json!({
                "stage": "dataloader",
                "provider": "coinbase",
                "unit": "page",
                "pages_completed": item.pages_completed,
                "total_pages": item.total_pages,
                "rows_completed": item.rows_completed,
            }));
            canceled()
        },
        output_path,
    )
    .map_err(|error| error.to_string())?;
    let ingress_path = result
        .ingress_path
        .clone()
        .ok_or_else(|| "native Coinbase ingress did not publish an artifact".to_string())?;
    let mut response = serde_json::json!({
        "schema_version": "coinbase_market_data_ingress_result.v1",
        "contract_id": "lo2cin4bt.coinbase_market_data_ingress_result.v1",
        "trust_state": "rust_validated",
        "status": "sealed",
        "provider_id": result.provider_id,
        "connector_id": result.connector_id,
        "output_contract": result.output_contract,
        "ingress_path": ingress_path,
        "atomic_publish": result.atomic_publish,
        "source_identity": result.source_identity,
        "pages_completed": result.pages_completed,
        "rows_completed": result.rows_completed,
        "batch_count": result.batch_count,
        "attempts_total": result.attempts_total,
        "peak_live_bytes": result.peak_live_bytes,
        "source_hash": result.source_hash,
        "logical_rows_hash": result.logical_rows_hash,
        "cancellation": {
            "token_id": result.cancellation.token_id,
            "checkpoint": result.cancellation.checkpoint
        },
        "validation_state": result.validation_state,
    });
    if let (Some(cash), Some((windows, rules))) =
        (cash_evidence_request, cash_evidence_metadata.as_ref())
    {
        response["cash_execution_evidence_artifact"] = tee_binance_cash_artifact_or_cleanup(
            &ingress_path,
            cash,
            &result.source_identity,
            "coinbase_rust_v1",
            windows,
            rules,
            "1d",
            canceled,
        )?;
    }
    Ok(response)
}

fn execute_operation_with_cancellation_and_progress(
    operation: EngineOperation,
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    if operation == EngineOperation::ParquetMarketDataIngress {
        debug_assert_eq!(
            serde_json::to_value(operation)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string)),
            Some("parquet_market_data_ingress".to_string())
        );
    }
    match operation {
        EngineOperation::StrategyCompositionSavedProjection => parse_and_run::<crate::composition_files::projection::SavedProjectionRequest, _, _>(payload, |input| crate::composition_files::projection::run(input, canceled)),
        EngineOperation::StrategyCompositionTableView => parse_and_run::<crate::composition_files::table_view::Request, _, _>(payload, |input| crate::composition_files::table_view::run(input, canceled)),
        EngineOperation::StrategyCompositionFiles => {
            parse_and_run::<crate::composition_files::CompositionFileRequest, _, _>(
                payload,
                |input| crate::composition_files::run_composition_files(input, canceled, progress),
            )
        }
        EngineOperation::StrategyCompositionAnalysisFiles
        | EngineOperation::StrategyCompositionBenchmarkFiles => parse_and_run::<
            crate::composition_files::CompositionAnalysisRequest,
            _,
            _,
        >(payload, |input| {
            crate::composition_files::run_composition_analysis_files(input, canceled, progress)
        }),
        EngineOperation::Accounting => parse_and_run::<AccountingInput, _, _>(payload, |input| {
            run_accounting(input).map_err(|exc| exc.to_string())
        }),
        EngineOperation::TimelineAccounting => {
            parse_and_run::<TimelineAccountingInput, _, _>(payload, |input| {
                run_timeline_accounting(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::SignalTimeline => {
            parse_and_run::<SingleAssetNextOpenSignalInput, _, _>(payload, |input| {
                run_single_asset_next_open_signal_timeline(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::SignalTimelineBatch => {
            parse_and_run::<SingleAssetSignalBatchInput, _, _>(payload, |input| {
                run_single_asset_next_open_signal_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::CalendarSameSessionBatch => {
            parse_and_run::<CalendarSameSessionBatchInput, _, _>(payload, |input| {
                run_single_asset_calendar_same_session_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::CalendarOverlayBatch => {
            parse_and_run::<CalendarOverlayBatchInput, _, _>(payload, |input| {
                run_calendar_overlay_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::ResetTimerBatch => {
            parse_and_run::<ResetTimerBatchInput, _, _>(payload, |input| {
                run_reset_timer_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::MetricsBatch => {
            parse_and_run::<MetricsBatchInput, _, _>(payload, |input| {
                run_metrics_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::MetricsParquetPreflight => {
            parse_and_run::<MetricsParquetInput, _, _>(payload, |input| {
                Ok(preflight_metrics_parquet(input))
            })
        }
        EngineOperation::MetricsParquet => {
            parse_and_run::<MetricsParquetInput, _, _>(payload, |input| {
                run_metrics_parquet(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::MetricsParquetFiles => {
            parse_and_run::<MetricsParquetFilesInput, _, _>(payload, |input| {
                run_metrics_parquet_files(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::RankSelection => {
            parse_and_run::<RankSelectionInput, _, _>(payload, |input| {
                run_rank_selection(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::DailyRankAccounting => {
            parse_and_run::<DailyRankAccountingInput, _, _>(payload, |input| {
                run_daily_rank_accounting(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::DailyRankBatch => {
            parse_and_run::<DailyRankBatchInput, _, _>(payload, |input| {
                run_daily_rank_accounting_batch(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::CashPriceSource => {
            parse_and_run::<crate::plot::CashPriceSourceInput, _, _>(payload, |input| crate::plot::project_cash_price_source_with_cancellation(input, canceled))
        }
        EngineOperation::PlotBundle => {
            parse_and_run::<PlotProjectionInput, _, _>(payload, |input| {
                project_plot_bundle(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::PerpetualTradeReport => {
            parse_and_run::<crate::perpetual_trade_report::TradeReportInput, _, _>(
                payload, crate::perpetual_trade_report::project_perpetual_trade_report,
            )
        }
        EngineOperation::CashAnalysis => {
            parse_and_run::<crate::cash_analysis::CashAnalysisInput, _, _>(payload, crate::cash_analysis::project)
        }
        EngineOperation::PerpetualEquityReport => {
            parse_and_run::<crate::perpetual_equity_report::EquityReportInput, _, _>(
                payload, crate::perpetual_equity_report::project_perpetual_equity_report,
            )
        }
        EngineOperation::PerpetualBenchmarkReport => {
            parse_and_run::<crate::perpetual_benchmark_report::PairInput, _, _>(payload, crate::perpetual_benchmark_report::project)
        }
        EngineOperation::MarketPriceReference => {
            parse_and_run::<crate::market_price_reference::MarketPriceReferenceInput, _, _>(
                payload, crate::market_price_reference::project_market_price_reference,
            )
        }
        EngineOperation::BacktestDetailBundle => {
            if payload.get("columnar_source").is_some() {
                parse_and_run::<crate::detail::ColumnarDetailInput, _, _>(
                    payload,
                    crate::detail::project_columnar_backtest_detail,
                )
            } else {
                parse_and_run::<BacktestDetailProjectionInput, _, _>(payload, |input| {
                    project_backtest_detail_bundle(input).map_err(|exc| exc.to_string())
                })
            }
        }
        EngineOperation::CsvMarketDataIngress => {
            parse_and_run::<CsvMarketDataIngressInput, _, _>(payload, |input| {
                run_csv_market_data_ingress(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::CompositionBenchmarkImport => {
            crate::composition_files::benchmark_import::run(payload)
        }
        EngineOperation::DesktopCompositionAdmission => {
            crate::composition_files::desktop::admit(payload)
        }
        EngineOperation::DesktopCompositionRun => {
            crate::composition_files::desktop::run(payload, canceled, progress)
        }
        EngineOperation::DesktopSelectedReplay => {
            crate::desktop_runner::selected_replay::run(payload, canceled, progress)
        }
        EngineOperation::DesktopMarketDataIngress => {
            crate::desktop_runner::market_data_ingress::run(payload, canceled, progress)
        }
        EngineOperation::DesktopBacktestExecute => {
            crate::desktop_runner::backtest::run(payload, canceled, progress)
        }
        EngineOperation::DesktopPerpetualReport => {
            crate::desktop_runner::perpetual_reports::run(payload, canceled)
        }
        EngineOperation::DesktopWfaExecute => crate::desktop_runner::wfa::run(payload, canceled, progress),
        EngineOperation::ParquetMarketDataIngress => {
            parse_and_run::<ParquetMarketDataIngressInput, _, _>(payload, |input| {
                run_parquet_market_data_ingress(input).map_err(|exc| exc.to_string())
            })
        }
        EngineOperation::PythonConnectorIngress => {
            run_python_connector_ingress(payload).map_err(|error| error.to_string())
        }
        EngineOperation::BinanceMarketDataIngress => {
            run_binance_market_data_ingress_service(payload, canceled, progress)
        }
        EngineOperation::CoinbaseMarketDataIngress => {
            run_coinbase_market_data_ingress_service(payload, canceled, progress)
        }
        EngineOperation::MarketDataIngressTimeline => {
            parse_and_run::<MarketDataIngressTimelineInput, _, _>(payload, |input| {
                materialize_execution_timeline_from_ingress(input)
            })
        }
        EngineOperation::ReferenceIngressValidate => {
            parse_and_run::<ReferenceIngressValidationInput, _, _>(payload, |input| {
                validate_reference_ingress_artifact(input)
            })
        }
        EngineOperation::MarketDataBundleV3Replay => {
            parse_and_run::<MarketDataBundleV3ReplayInput, _, _>(payload, |input| {
                crate::market_data_kernel::replay_market_data_bundle_v3_with_cancellation(input, canceled)
            })
        }
        EngineOperation::MarketDataBundleV3CoverageProbe => {
            parse_and_run::<MarketDataBundleV3CoverageProbeInput, _, _>(payload, |input| {
                run_market_data_bundle_v3_coverage_probe(input)
            })
        }
        EngineOperation::MarketDataBundleV3Seal => {
            parse_and_run::<MarketDataBundleV3SealInput, _, _>(payload, |input| {
                crate::market_data_kernel::seal_market_data_bundle_v3_with_cancellation(
                    input, canceled,
                )
            })
        }
        EngineOperation::MarketDataBundleV3AtomicIngressSeal => {
            parse_and_run::<MarketDataBundleV3AtomicIngressSealInput, _, _>(payload, |input| {
                crate::market_data_kernel::seal_market_data_bundle_v3_atomic_ingress_with_cancellation(
                    input, canceled,
                )
            })
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(
        command: EngineServiceCommand,
        operation: Option<EngineOperation>,
        payload: Value,
    ) -> EngineServiceRequest {
        EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "request-1".to_string(),
            command,
            operation,
            payload,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        }
    }

    #[test]
    fn health_uses_versioned_response_envelope() {
        let response =
            handle_engine_service_request(request(EngineServiceCommand::Health, None, Value::Null));
        assert_eq!(response.status, EngineServiceStatus::Ok);
        assert_eq!(response.request_id, "request-1");
    }

    #[test]
    fn metrics_ingress_and_sharpe_bits_reject_float_roundtrip_feature_drift() {
        let raw_request = r#"{
            "protocol_version":"engine_service.v1",
            "request_id":"wfa-f64-ingress-golden",
            "command":"execute",
            "operation":"metrics_batch",
            "payload":{
                "time_unit":252,
                "risk_free_rate":0.04,
                "backtest_ids":["golden_wfa_probe:walk_forward_analysis:lookback_2"],
                "equity":[100.70671378091875,101.06007067137811,101.41342756183747,101.76678445229683,102.12014134275618,102.47349823321555,102.82685512367493,103.1802120141343,103.53356890459368,103.88692579505303],
                "bah_equity":[100.70671378091875,101.06007067137811,101.41342756183747,101.76678445229683,102.12014134275618,102.47349823321555,102.82685512367493,103.1802120141343,103.53356890459368,103.88692579505303],
                "session_labels":["2023-02-20","2023-02-21","2023-02-22","2023-02-23","2023-02-24","2023-02-27","2023-02-28","2023-03-01","2023-03-02","2023-03-03"],
                "group_start":[0],
                "group_end":[10]
            },
            "resource_budget":{"max_operation_ms":60000}
        }"#;
        let parsed: EngineServiceRequest = serde_json::from_str(raw_request).unwrap();
        let equity = parsed.payload["equity"].as_array().unwrap();
        let ingress_bits = equity
            .iter()
            .map(|value| value.as_f64().unwrap().to_bits())
            .collect::<Vec<_>>();
        assert_eq!(
            ingress_bits,
            vec![
                // IEEE-754 nearest values of the decimal JSON literals,
                // independently checked with CPython's correctly rounded parser.
                0x40592d3acc702b6d,
                0x405943d832a84123,
                0x40595a7598e056d8,
                0x40597112ff186c8e,
                0x405987b065508243,
                0x40599e4dcb8897f9,
                0x4059b4eb31c0adb0,
                0x4059cb8897f8c366,
                0x4059e225fe30d91d,
                0x4059f8c36468eed2,
            ]
        );

        let response = handle_engine_service_request(parsed);
        assert_eq!(response.status, EngineServiceStatus::Ok);
        let result = response.result.unwrap();
        assert_eq!(
            result["metrics"][0]["Sharpe"].as_f64().unwrap().to_bits(),
            0x4098f8dc77a6f9fa
        );
    }

    #[test]
    fn capabilities_advertise_engine_request_v2_only() {
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Capabilities,
            None,
            Value::Null,
        ));
        let result = response.result.unwrap();

        assert_eq!(result["engine_request_schema_version"], "engine_request.v2");
        assert_eq!(
            result["engine_request_contract_id"],
            "lo2cin4bt.engine_request.v2"
        );
        assert!(result["operations"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(
                "market_data_bundle_v3_atomic_ingress_seal"
            )));
    }

    #[test]
    fn validate_engine_request_rejects_v1_payloads() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
        ))
        .unwrap();
        let mut payload = fixture["requests"][0].clone();
        payload["schema_version"] = serde_json::json!("engine_request.v1");
        payload["contract_id"] = serde_json::json!("lo2cin4bt.engine_request.v1");
        let response = handle_engine_service_request(request(
            EngineServiceCommand::ValidateEngineRequest,
            None,
            payload,
        ));

        assert_eq!(response.status, EngineServiceStatus::Error);
    }

    #[test]
    fn execute_requires_an_operation() {
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Execute,
            None,
            Value::Null,
        ));
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "invalid_request");
    }

    #[test]
    fn native_binance_incomplete_payload_fails_before_connector_construction() {
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::BinanceMarketDataIngress),
            serde_json::json!({
                "schema_version": "binance_market_data_ingress_request.v1",
                "provider_id": "binance",
                "connector_id": "binance_rust_v1",
                "cancellation": {"token_id": "token", "checkpoint": "between_batches"}
            }),
        ));
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert!(response
            .error
            .unwrap()
            .message
            .contains("symbol is required"));
    }

    #[test]
    fn expired_deadline_fails_before_kernel_execution() {
        let mut input = request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::RankSelection),
            Value::Null,
        );
        input.deadline_unix_ms = Some(1);
        let response = handle_engine_service_request(input);
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "deadline_exceeded");
    }

    #[test]
    fn mdb_v3_payload_accepts_exact_server_budget_before_typed_parse() {
        for payload_bytes in [
            MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES - 1,
            MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES,
        ] {
            let empty_overhead = serde_json::to_vec(&serde_json::json!({"blob": ""}))
                .unwrap()
                .len();
            let payload = serde_json::json!({
                "blob": "x".repeat(payload_bytes - empty_overhead)
            });
            assert_eq!(serde_json::to_vec(&payload).unwrap().len(), payload_bytes);
            let mut input = request(
                EngineServiceCommand::Execute,
                Some(EngineOperation::MarketDataBundleV3Replay),
                payload,
            );
            input.resource_budget.max_payload_bytes = Some(MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES);
            let response = handle_engine_service_request(input);
            assert_eq!(response.status, EngineServiceStatus::Error);
            assert_eq!(response.error.unwrap().code, "operation_failed");
        }
    }

    #[test]
    fn generic_payload_accepts_exact_64_mib_ceiling_before_typed_parse() {
        let empty_overhead = serde_json::to_vec(&serde_json::json!({"blob": ""}))
            .unwrap()
            .len();
        let payload = serde_json::json!({
            "blob": "x".repeat(ENGINE_SERVICE_MAX_PAYLOAD_BYTES - empty_overhead)
        });
        assert_eq!(
            serde_json::to_vec(&payload).unwrap().len(),
            ENGINE_SERVICE_MAX_PAYLOAD_BYTES
        );
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::RankSelection),
            payload,
        ));
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "operation_failed");
    }

    #[test]
    fn generic_payload_rejects_one_byte_over_64_mib_ceiling() {
        let empty_overhead = serde_json::to_vec(&serde_json::json!({"blob": ""}))
            .unwrap()
            .len();
        let payload = serde_json::json!({
            "blob": "x".repeat(ENGINE_SERVICE_MAX_PAYLOAD_BYTES + 1 - empty_overhead)
        });
        assert_eq!(
            serde_json::to_vec(&payload).unwrap().len(),
            ENGINE_SERVICE_MAX_PAYLOAD_BYTES + 1
        );
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::RankSelection),
            payload,
        ));
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "resource_budget_exceeded");
    }

    #[test]
    fn mdb_v3_payload_rejects_one_byte_over_server_budget() {
        let payload_bytes = MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES + 1;
        let empty_overhead = serde_json::to_vec(&serde_json::json!({"blob": ""}))
            .unwrap()
            .len();
        let payload = serde_json::json!({
            "blob": "x".repeat(payload_bytes - empty_overhead)
        });
        assert_eq!(serde_json::to_vec(&payload).unwrap().len(), payload_bytes);
        let mut input = request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::MarketDataBundleV3Replay),
            payload,
        );
        input.resource_budget.max_payload_bytes = Some(MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES);
        let response = handle_engine_service_request(input);
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "resource_budget_exceeded");
    }

    #[test]
    fn mdb_v3_caller_cannot_raise_server_payload_ceiling() {
        let mut input = request(
            EngineServiceCommand::Execute,
            Some(EngineOperation::MarketDataBundleV3Replay),
            serde_json::json!({}),
        );
        input.resource_budget.max_payload_bytes = Some(MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES + 1);
        let response = handle_engine_service_request(input);
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "invalid_request");
    }

    #[test]
    fn cancel_requires_target_request_id() {
        let response = handle_engine_service_request(request(
            EngineServiceCommand::Cancel,
            None,
            serde_json::json!({}),
        ));
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert_eq!(response.error.unwrap().code, "invalid_request");

        let response = handle_engine_service_request(request(
            EngineServiceCommand::Cancel,
            None,
            serde_json::json!({"target_request_id": "request-running"}),
        ));
        assert_eq!(response.status, EngineServiceStatus::Ok);
        assert_eq!(
            response.result.unwrap()["target_request_id"],
            "request-running"
        );
    }

    #[test]
    fn m11_ingress_output_path_rejects_relative_parent_traversal_and_root_escape() {
        let tmp = tempfile::tempdir().unwrap();
        let nested = tmp.path().join("sub");
        std::fs::create_dir_all(&nested).unwrap();
        let valid_out = nested.join("out.parquet");
        assert!(ingress_output_path(&serde_json::json!({
            "output_path": valid_out.to_string_lossy(),
            "output_root": tmp.path().to_string_lossy()
        }))
        .is_ok());
        // Relative path rejected
        assert!(ingress_output_path(&serde_json::json!({"output_path": "rel/out.parquet"})).is_err());
        // ParentDir traversal rejected
        let traversal = nested.join("..").join("escape.parquet");
        assert!(
            ingress_output_path(&serde_json::json!({"output_path": traversal.to_string_lossy()}))
                .is_err()
        );
        // Escape outside declared output_root rejected
        let other = tempfile::tempdir().unwrap();
        assert!(ingress_output_path(&serde_json::json!({
            "output_path": other.path().join("x.parquet").to_string_lossy(),
            "output_root": tmp.path().to_string_lossy()
        }))
        .is_err());
    }

    #[test]
    fn m11_coinbase_cash_validates_granularity_and_multi_product_before_network() {
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("cb.parquet");
        let base_payload = |product_ids: serde_json::Value, granularity: i64| {
            serde_json::json!({
                "schema_version": "coinbase_market_data_ingress_request.v1",
                "provider_id": "coinbase",
                "connector_id": "coinbase_rust_v1",
                "stream_role": "execution",
                "product_ids": product_ids,
                "source_identity": "cb_spot",
                "start": "2024-01-01T00:00:00Z",
                "end": "2024-01-02T00:00:00Z",
                "granularity_seconds": granularity,
                "batch_rows": 10,
                "max_live_bytes": 64 * 1024 * 1024,
                "max_attempts": 1,
                "cancellation": {"token_id": "tok", "checkpoint": "between_batches"},
                "output_path": out.to_string_lossy(),
                "cash_execution_evidence": {"schema_version": "cash_execution_evidence.v2"}
            })
        };
        let multi_err = run_coinbase_market_data_ingress_service(
            base_payload(serde_json::json!(["BTC-USD", "ETH-USD"]), 86400),
            &|| false,
            &|_| {},
        )
        .unwrap_err();
        assert!(multi_err.contains("multi-product"), "{multi_err}");

        let gran_err = run_coinbase_market_data_ingress_service(
            base_payload(serde_json::json!(["BTC-USD"]), 3600),
            &|| false,
            &|_| {},
        )
        .unwrap_err();
        assert!(gran_err.contains("daily"), "{gran_err}");
    }
}

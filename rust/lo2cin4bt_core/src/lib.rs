//! Deterministic Rust core for lo2cin4bt.
//!
//! The first slice keeps Rust independent from the Python runtime. Python can
//! keep orchestrating data loading and UI payloads while this crate owns typed
//! contracts and the sequential accounting state machine.

#![recursion_limit = "256"]

mod arrow_table;
mod native_paths;
#[path = "../../strategy_sources.rs"]
mod strategy_sources;
#[path = "../../saved_result_path.rs"]
mod saved_result_path;
pub mod accounting;
pub mod rebalance_policy;
mod artifact_tables;
pub mod bar_aggregation;
pub mod binance_market_data_ingress;
pub mod candidate_identity;
pub mod cash_quantity;
pub mod stock_margin;
pub mod idle_cash_interest;
mod stock_margin_source;
pub use cash_quantity::cash_wallet;
pub mod cash_quantity_contract;
pub mod coinbase_market_data_ingress;
pub mod composition;
pub mod composition_files;
pub mod computed_fields;
mod formula_indicator;
pub mod config;
pub mod csv_market_data_ingress;
pub mod daily_rank;
pub mod detail;
mod desktop_runner;
pub mod engine_request;
pub mod engine_runtime;
pub mod engine_service;
mod preflight;
#[cfg(test)]
mod invariant_property_tests;
mod fill_terms;
pub(crate) mod calendar_schedule;
pub mod exchange_calendar;
pub use cash_quantity::cash_event_sink;
pub mod cash_execution_matcher;
pub mod cash_financial_artifact_writer;
pub mod cash_runtime_audit;
pub mod file_market_data_ingress;
pub mod market_data_kernel;
mod market_data_logical_hash;
pub mod metrics;
pub mod metrics_parquet;
pub mod parquet_market_data_ingress;
pub mod unified_ledger;
mod expiring_futures;
mod perpetual_portfolio;
mod futures_lot_rank;
mod unified_target_intent;
pub mod perpetual_account;
pub mod perpetual_account_data;
pub mod perpetual_execution_contract;
pub mod perpetual_request_contract;
pub mod perpetual_result_artifacts;
pub mod perpetual_trade_report;
pub mod perpetual_equity_report;
pub mod market_price_reference;
pub mod plot;
pub mod provider_authority;
pub mod python_connector_ingress;
pub mod result_validator;
pub mod risk;
pub(crate) mod runtime_coverage;
pub(crate) mod runtime_input_roles;
pub(crate) mod runtime_market_data_view;
pub(crate) mod runtime_projection_interval;
mod runtime_route;
pub mod selection;
mod cross_sectional;
pub mod panel_pit;
pub mod pit_pipeline;
pub mod factor_store;
pub mod factor_eval;
pub mod ml_alpha;
pub mod execution_policy;
pub mod session_labels;
mod session_progress;
pub mod signal_timeline;
pub mod simulation;
pub mod statistics;
pub mod timeline;
pub mod trade_ledger;

pub use accounting::{
    run_accounting, AccountingConfig, AccountingEvent, AccountingInput, AccountingRiskGateConfig,
    AccountingSummary, CheckpointInput,
};
pub use bar_aggregation::{
    aggregate_time_bars, next_eligible_execution_bar, AggregationRequest, BarAggregationError,
    BarAlignment, BarSpec, BarUnit, DerivedBar, DerivedBarLineage, EventOrderingKey,
    ExecutionBarIndex, LifecycleStage, PartialBarPolicy, SessionWindow, SourceBar,
};
pub use binance_market_data_ingress::{
    decode_binance_kline_page, interval_seconds, plan_binance_kline_windows,
    raise_for_status as raise_binance_http_status, run_binance_market_data_ingress,
    run_binance_market_data_ingress_multi, run_binance_market_data_ingress_with_observer,
    run_binance_market_data_reference_ingress, BinanceCancellation, BinanceHttpError,
    BinanceHttpResponse, BinanceIngressError, BinanceIngressProgress, BinanceKline,
    BinanceKlineError, BinanceKlineTransport, BinanceKlineWindow, BinanceMarketDataIngressInput,
    BinanceMarketDataIngressResult, BinanceMultiMarketDataIngressInput,
    BinanceMultiMarketDataIngressResult, BinanceReqwestTransport, BINANCE_BATCH_ROWS,
    BINANCE_CONNECTOR_ID, BINANCE_INGRESS_CONTRACT, BINANCE_INGRESS_SCHEMA, BINANCE_KLINE_FIELDS,
    BINANCE_MAX_ATTEMPTS, BINANCE_MAX_LIVE_BYTES, BINANCE_PROVIDER_ID, MAX_KLINES_PER_REQUEST,
};
pub use candidate_identity::{
    canonical_parameter_suffix, parse_candidate_id, validate_base_strategy_id,
    FIXED_PARAMETER_SUFFIX,
};
pub use coinbase_market_data_ingress::{
    decode_coinbase_candle_page, plan_coinbase_candle_windows, raise_for_status,
    run_coinbase_market_data_ingress, run_coinbase_market_data_ingress_multi,
    run_coinbase_market_data_ingress_with_observer, run_coinbase_market_data_reference_ingress,
    CoinbaseCancellation, CoinbaseCandle, CoinbaseCandleError, CoinbaseCandleTransport,
    CoinbaseCandleWindow, CoinbaseHttpError, CoinbaseHttpResponse, CoinbaseIngressError,
    CoinbaseIngressProgress, CoinbaseMarketDataIngressInput, CoinbaseMarketDataIngressResult,
    CoinbaseMultiMarketDataIngressInput, CoinbaseMultiMarketDataIngressResult,
    CoinbaseReqwestTransport, COINBASE_BATCH_ROWS, COINBASE_CANDLE_FIELDS, COINBASE_CONNECTOR_ID,
    COINBASE_GRANULARITIES_SECONDS, COINBASE_INGRESS_CONTRACT, COINBASE_INGRESS_SCHEMA,
    COINBASE_MAX_ATTEMPTS, COINBASE_MAX_LIVE_BYTES, COINBASE_PROVIDER_ID, MAX_CANDLES_PER_REQUEST,
};
pub use computed_fields::returns::{
    period_return_series, session_return_series, PeriodReturnSeries, ReturnSeriesError,
    SessionReturnSeries,
};
pub use config::{
    FactorCompositeMethod, FactorPreprocessOp, StrategyModeId, StrategyPresetId, StrategyProfileId,
    WorkflowId,
};
pub use csv_market_data_ingress::{
    run_csv_market_data_ingress, run_csv_market_data_ingress_with_checkpoint,
    CsvMarketDataIngressError, CsvMarketDataIngressInput, CsvMarketDataIngressResult,
};
pub use daily_rank::{
    run_daily_rank_accounting, run_daily_rank_accounting_batch, DailyRankAccountingInput,
    DailyRankAccountingSummary, DailyRankBatchCandidateInput, DailyRankBatchInput,
    DailyRankBatchSummary, DailyRankConditionInput, DailyRankFeatureSpec,
};
pub use detail::{
    project_backtest_detail_bundle, BacktestDetailBundle, BacktestDetailProjectionError,
    BacktestDetailProjectionInput, BACKTEST_DETAIL_SCHEMA_VERSION,
};
pub use engine_request::{
    AccountRequestV1, AccountType, AggregationEngineV1, BalanceMode, BarAggregationKindV1,
    BarAvailabilityPolicyV1, BarClockV1, BarIntervalBoundaryV1, BarOrderingV1, BarPriceBasisV1,
    BarPriceModelV1, BarPriceTypeV1, BarSessionModelV1, BarSessionScopeV1, BarStreamRoleV1,
    BarStreamSourceV1, BarStreamV1, BarTimeContractV1, BarTimeStandardV1, BarTimestampConventionV1,
    BarTimestampModelV1, BarTimestampPrecisionV1, BarTimestampSemanticsV1, BookType, ClockMode,
    ClockRequestV1, ContractBarAlignmentV1, ContractBarSpecV1, ContractBarUnitV1,
    CorporateActionPolicyV1, DataRequirementsV2, DecisionPlanV1, DuplicateTimePolicy,
    EmptyBarPolicyV1, EngineRequestV2, EventOrdering, EventTieBreaker, ExternalFeatureAlignmentV1,
    ExternalFeatureAvailabilityV1, ExternalFeatureBarSpecV1, ExternalFeatureOrderCutoffV1,
    ExternalFeatureProviderWindowV1, ExternalFeatureSourceV1, ExternalFeatureTimeV1,
    ExternalFeatureValidatorReplayV1, FinalPartialBarPolicyV1, MarketDataExecutionRoleV2,
    MarketDataExecutionStreamV2, MarketDataExternalSourceKindV2, MarketDataExternalSourceV2,
    MarketDataIndexKind, MarketDataLineageV2, MarketDataMissingValuePolicyV2,
    MarketDataOhlcvBindingsV2, MarketDataOutOfOrderPolicyV2, MarketDataQualityV2, MarketDataRoleV2,
    MarketDataSessionWindowV2, MarketDataTableV2, MarketDataTimestampSemanticsV2,
    MarketDataTransportV2, NonSessionBarPolicyV1, OperationId, OutputRequestV1, PartialBarPolicyV1,
    PositionMode, RequestLineageV1, RequestWindowV1, RoutingMode, RunScopeId, SessionLabelPolicy,
    SimulationRequestV2, StaleValuePolicy, StrategyRequestV2, StrategyStreamBindingV1,
    TimelineActionId, VenueRequestV1, WorkflowRequestV1, EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON,
    EXTERNAL_FEATURE_TIME_CONTRACT_ID, EXTERNAL_FEATURE_TIME_SCHEMA_VERSION,
};
pub use engine_runtime::{
    execute_engine_request_batch_v3, execute_engine_request_batch_v3_with_callbacks,
    execute_engine_request_v3, EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input,
    EngineRuntimeError,
};
pub use engine_service::{
    handle_engine_service_request, handle_measured_engine_service_request,
    handle_measured_engine_service_request_with_cancellation,
    handle_measured_engine_service_request_with_cancellation_and_progress, serialized_json_size,
    EngineOperation, EngineResourceBudget, EngineServiceCommand, EngineServiceError,
    EngineServiceRequest, EngineServiceResponse, EngineServiceStatus, MeasuredEngineServiceRequest,
    ENGINE_SERVICE_MAX_PAYLOAD_BYTES, ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES,
    ENGINE_SERVICE_PROTOCOL_VERSION, MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES,
};
pub use exchange_calendar::{
    canonical_calendars_cache_key, easter_sunday, parse_strict_iso_date, resolve_asset_calendars,
    validate_data_requirements_calendars, CalendarOverrideV1, ExchangeCalendar, ExchangeCalendarId,
    SUPPORTED_CALENDAR_IDS,
};
pub use file_market_data_ingress::FileIngressEvent;
pub use market_data_kernel::{
    materialize_execution_timeline_from_ingress, replay_market_data_bundle_v3,
    seal_market_data_bundle_v3, validate_market_data_bundle_v3_atomic_ingress_request,
    validate_reference_ingress_artifact, AtomicIngressAggregateMetadata,
    AtomicIngressArtifactDescriptor, AtomicIngressMetadataAccounting, MarketDataBundleV3,
    MarketDataBundleV3AtomicIngressSealInput, MarketDataBundleV3AtomicIngressSealRequest,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3ReplayReport, MarketDataBundleV3SealInput,
    MarketDataBundleV3SealReport, MarketDataIngressTimelineInput, MarketDataIngressTimelineResult,
    MarketDataTableReplayReport, ReferenceIngressValidationInput, ReferenceIngressValidationResult,
    MARKET_DATA_BUNDLE_V3_CONTRACT_ID, MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION,
};
pub use metrics::{run_metrics_batch, EquityMetricRow, MetricsBatchInput, MetricsBatchSummary};
pub use metrics_parquet::{preflight_metrics_parquet, run_metrics_parquet, run_metrics_parquet_files, MetricsParquetInput, MetricsParquetFilesInput};
pub use parquet_market_data_ingress::{
    run_parquet_market_data_ingress, run_parquet_market_data_ingress_with_checkpoint,
    run_parquet_market_data_ingress_with_observer, ParquetMarketDataIngressError,
    ParquetMarketDataIngressInput, ParquetMarketDataIngressResult,
};
pub use plot::{
    project_plot_bundle, PlotAxes, PlotBundle, PlotInputSeries, PlotProjectionError,
    PlotProjectionInput, PlotSeries, PLOT_BUNDLE_SCHEMA_VERSION,
};
pub use python_connector_ingress::{
    run_python_connector_ingress, run_python_connector_ingress_with_checkpoint,
    run_python_connector_ingress_with_observer, PythonConnectorIngressError,
};
pub use result_validator::{
    validate_bar_time_audit, validate_result_tables, BarTimeExpectedAggregationLineage,
    BarTimeExpectedDecisionEvidence, BarTimeTrustedActionEvidence, BarTimeValidationContext,
    ResultCheckStatus, ResultTableView, ResultValidationCheck, ResultValidationError,
    ResultValidationReport, RESULT_VALIDATION_SCHEMA_VERSION,
};
pub use risk::{
    canonical_stateful_action, RiskControlError, RiskControlState, RiskRunMode, FLATTEN_ACTION,
    PERMANENT_STOP_ACTION, SHADOW_ACTION, SHADOW_RECOVERY_ARMED_ACTION,
    SHADOW_RECOVERY_RESUMED_ACTION,
};
pub use selection::{run_rank_selection, RankSelectionInput, RankSelectionSummary};
pub use signal_timeline::{
    run_calendar_overlay_batch, run_reset_timer_batch,
    run_single_asset_calendar_same_session_batch,
    run_single_asset_next_open_position_decision_batch, run_single_asset_next_open_signal_batch,
    run_single_asset_next_open_signal_timeline, run_single_asset_position_decision_batch,
    CalendarOverlayBatchInput, CalendarSameSessionBatchInput, CalendarSameSessionCandidateInput,
    ResetTimerBatchInput, ResetTimerCandidateInput, SingleAssetNextOpenSignalInput,
    SingleAssetPositionDecisionBatchInput, SingleAssetPositionDecisionCandidateInput,
    SingleAssetSignalBatchInput, SingleAssetSignalBatchSummary, SingleAssetSignalCandidateInput,
    SingleAssetSignalCompactResult,
};
pub use simulation::{
    execute_target_weight_orders, maintenance_margin_breached, OrderStatus, SettlementEvent,
    SettlementInstruction, SettlementLedger, SettlementStatus, SimulatedAccountConfig,
    SimulatedAccountType, SimulatedExecutionResult, SimulatedOrderEvent, SimulatedVenueConfig,
    SimulationError, TimeInForce,
};
pub use timeline::{
    run_timeline_accounting, TimelineAccountingConfig, TimelineAccountingInput,
    TimelineAccountingSummary, TimelineActionEvent, TimelineActionInput, TimelineCheckpointEvent,
    TimelineCheckpointInput, TimelineDailyEvent, TimelinePositionPolicy,
};

pub mod perpetual_benchmark_report;
pub mod cash_analysis;
pub mod static_exchange_calendars;
pub mod strategy_compiler;
pub mod wfa_planner;
pub mod yahoo_market_data_ingress;

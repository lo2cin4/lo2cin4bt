"""Build the versioned request consumed by the unified Rust backtest service."""

from __future__ import annotations

import hashlib
import json
import re
from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal, InvalidOperation
from copy import deepcopy
from datetime import date, datetime, timezone
from typing import Any, Dict, Mapping, Optional


from backtester.ops.registry import build_registry
from backtester.ops.support_checker import SUPPORTED_TIMELINE_ACTIONS
from backtester.StrategyRunConfig_backtester import (
    DATA_CALENDAR_FIELDS,
    WORKFLOW_IDS,
    normalize_strategy_run_document,
    plan_strategy_execution,
)
from runtime_contracts.provider_authority import canonical_provider_id
from runtime_contracts.request_coverage import (
    REQUEST_COVERAGE_CONTRACT_VERSION as REQUEST_COVERAGE_CONTRACT_VERSION,
    build_window_identity as build_window_identity,
    build_materialized_coverage as build_materialized_coverage,
)
from runtime_contracts.timeframe_contracts import (
    validate_bar_time_contract,
)

ENGINE_REQUEST_SCHEMA_VERSION = "engine_request.v2"
ENGINE_REQUEST_CONTRACT_ID = "lo2cin4bt.engine_request.v2"
MARKET_DATA_BUNDLE_SCHEMA_VERSION = "market_data_bundle.v3"
RESULT_VALIDATION_SCHEMA_VERSION = "result_validation_report.v1"
CANDIDATE_ID_FIXED_SUFFIX = "fixed"
CANDIDATE_ID_COMPONENT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
RUN_SCOPE_IDS = {
    "single",
    "matrix_batch",
    "validation_train_window",
    "validation_test_window",
    "statistics",
}
ENGINE_REQUEST_TOP_LEVEL_FIELDS = {
    "schema_version",
    "contract_id",
    "request_id",
    "request_hash",
    "strategy",
    "workflow",
    "data_requirements",
    "simulation",
    "outputs",
    "lineage",
}
def build_engine_request(
    raw_config: Mapping[str, Any],
    *,
    request_id: str = "",
    run_scope: str = "",
    resolved_parameters: Optional[Mapping[str, Any]] = None,
    window: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compile a canonical strategy config into one engine-neutral request."""

    if "tradable_benchmark" in _dict(raw_config.get("data")):
        from backtester.PerpetualBenchmark_backtester import (
            validate_declaration,
            primary_config,
        )

        validate_declaration(raw_config)
        raw_config = primary_config(raw_config)

    raw_data = _dict(raw_config.get("data"))
    _reject_legacy_time_fields(raw_data, allow_month_end_calendar=True)
    bar_time = _dict(raw_data.get("bar_time"))
    if not bar_time:
        raise ValueError(
            "EngineRequest v2 requires data.bar_time; legacy frequency mapping is not supported"
        )
    stream_binding = _validate_stream_binding(
        _dict(raw_data.get("stream_binding")),
        bar_time,
        provider=str(raw_data.get("provider") or raw_data.get("source") or "").strip(),
    )
    validate_bar_time_contract(bar_time)

    normalized = normalize_strategy_run_document(raw_config)
    from backtester.StockPriceBasisConfig_backtester import validate_new_stock_quantity_grid

    validate_new_stock_quantity_grid(
        _dict(_dict(normalized.get("simulation")).get("cash_quantity_capability"))
    )
    execution_plan = plan_strategy_execution(normalized)
    platform = _dict(normalized.get("platform"))
    data = _dict(normalized.get("data"))
    universe = _dict(normalized.get("universe"))
    metadata = _dict(normalized.get("metadata"))
    simulation = _dict(normalized.get("simulation"))
    _validate_external_provider_window(data)
    profile_id = str(platform.get("strategy_profile_id") or "").strip()
    if not profile_id:
        raise ValueError("EngineRequest requires an explicit strategy_profile_id")

    workflow_id = str(platform.get("workflow_id") or "").strip()
    resolved_scope = str(run_scope or _default_run_scope(workflow_id)).strip()
    if resolved_scope not in RUN_SCOPE_IDS:
        raise ValueError(f"Unknown EngineRequest run_scope: {resolved_scope}")

    configured_evaluation_window = data.get("evaluation_window")
    resolved_window = window
    if configured_evaluation_window is not None:
        supported_window = (
            workflow_id == "single_backtest" and resolved_scope == "single"
        ) or (
            workflow_id == "parameter_matrix"
            and resolved_scope == "matrix_batch"
            and "perpetual_execution_config" in simulation
        ) or (
            workflow_id == "parameter_matrix"
            and resolved_scope == "matrix_batch"
            and "perpetual_execution_config" not in simulation
            and (
                not simulation.get("cash_quantity_capability")
                or (
                    _dict(simulation.get("cash_quantity_capability")).get("schema_version")
                    == "cash_quantity_execution.v4"
                    and _dict(_dict(normalized.get("fill_model")).get("position_policy"))
                    .get("on_entry_signal_while_holding") == "reset_timer"
                )
            )
            and _dict(data.get("evaluation_policy")).get("start_mode") == "cold_start"
            and any(
                _dict(_dict(feature).get("alignment")).get("policy_version")
                == "asof_available.v1"
                for feature in data.get("external_features", [])
            )
        )
        if not supported_window:
            raise ValueError(
                "data.evaluation_window requires a supported single or Matrix workflow; "
                "other Matrix and WFA windows remain explicitly unsupported"
            )
        configured_window = {
            "history_start": configured_evaluation_window["history_start"],
            "start": configured_evaluation_window["score_start"],
            "end": configured_evaluation_window["score_end"],
        }
        if window is not None and _window_payload(window) != _window_payload(
            configured_window
        ):
            raise ValueError(
                "explicit EngineRequest window conflicts with data.evaluation_window"
            )
        resolved_window = configured_window

    parameter_domains = _dict(normalized.get("parameter_domains"))
    resolved_params = deepcopy(dict(resolved_parameters or {}))
    unknown_parameters = sorted(set(resolved_params) - set(parameter_domains))
    if unknown_parameters:
        raise ValueError(
            "Resolved parameters are not declared in parameter_domains: "
            + ", ".join(unknown_parameters)
        )

    decision_plan = _decision_plan(normalized)
    base_strategy_id = validate_base_strategy_id(metadata.get("strategy_id"))
    parameter_suffix = canonical_parameter_suffix(resolved_params)
    strategy_id = canonical_candidate_id(
        base_strategy_id,
        workflow_id,
        parameter_suffix,
    )
    resolved_request_id = str(request_id or strategy_id).strip()
    if not resolved_request_id:
        raise ValueError("EngineRequest request_id must not be empty")

    external_features = deepcopy(list(data.get("external_features") or []))
    benchmark_reference = _external_benchmark_reference_feature(
        data,
        bar_time=bar_time,
        external_features=external_features,
    )
    if benchmark_reference is not None:
        external_features.append(benchmark_reference)

    request: Dict[str, Any] = {
        "schema_version": ENGINE_REQUEST_SCHEMA_VERSION,
        "contract_id": ENGINE_REQUEST_CONTRACT_ID,
        "request_id": resolved_request_id,
        "request_hash": "",
        "strategy": {
            "base_strategy_id": base_strategy_id,
            "strategy_id": strategy_id,
            "strategy_mode_id": str(platform.get("strategy_mode_id") or ""),
            "strategy_profile_id": profile_id,
            "strategy_preset_id": str(platform.get("strategy_preset_id") or "").strip()
            or None,
            "plan_hash": str(execution_plan.get("plan_hash") or ""),
            "profile_contract": deepcopy(
                _dict(execution_plan.get("canonical_runtime_plan")).get(
                    "profile_contract", {}
                )
            ),
            "decision_plan": decision_plan,
            "stream_binding": deepcopy(stream_binding),
        },
        "workflow": {
            "workflow_id": workflow_id,
            "run_scope": resolved_scope,
            "parameter_domains": deepcopy(parameter_domains),
            "resolved_parameters": resolved_params,
            "combo_guard": deepcopy(_dict(execution_plan.get("combo_guard"))),
            "window": _window_payload(resolved_window),
        },
        "data_requirements": {
            "bundle_schema_version": MARKET_DATA_BUNDLE_SCHEMA_VERSION,
            "provider": str(data.get("provider") or data.get("source") or "").strip(),
            "symbols": list(universe.get("symbols") or []),
            "provider_config": _provider_config(data),
            "universe_config": deepcopy(universe),
            "bar_time": deepcopy(bar_time),
            "start_date": str(data.get("start_date") or "").strip() or None,
            "end_date": str(data.get("end_date") or "").strip() or None,
            "start_policy": str(data.get("start_policy") or "").strip() or None,
            "external_features": external_features,
            "benchmark": deepcopy(data.get("benchmark")),
        },
        "simulation": {
            "account": deepcopy(_dict(simulation.get("account"))),
            "venue": deepcopy(_dict(simulation.get("venue"))),
            "clock": deepcopy(_dict(simulation.get("clock"))),
            "fill_model": deepcopy(_dict(normalized.get("fill_model"))),
            "risk": deepcopy(_dict(normalized.get("risk"))),
        },
        "outputs": {
            "result_contract": "canonical_result_bundle.v1",
            "validation_contract": RESULT_VALIDATION_SCHEMA_VERSION,
            "requested": deepcopy(_dict(normalized.get("outputs"))),
            "metricstracker": deepcopy(_dict(normalized.get("metricstracker"))),
            "statanalyser": deepcopy(_dict(normalized.get("statanalyser"))),
        },
        "lineage": {
            "source_schema_version": str(normalized.get("schema_version") or ""),
            "source_config_hash": _stable_hash(normalized),
            "plan_hash": str(execution_plan.get("plan_hash") or ""),
        },
    }
    if "cash_quantity_capability" in simulation:
        request["simulation"]["cash_quantity_capability"] = deepcopy(
            simulation["cash_quantity_capability"]
        )
    if "instrument_terms" in simulation:
        request["simulation"]["instrument_terms"] = deepcopy(
            simulation["instrument_terms"]
        )
    if "cash_quantity_capability" in simulation:
        account = request["simulation"]["account"]
        capability = simulation["cash_quantity_capability"]
        account["starting_balance_atoms"] = _starting_balance_atoms(
            account.get("starting_balance"), capability.get("money_scale")
        )
    if "perpetual_execution_config" in simulation:
        from backtester.PerpetualConfig_backtester import bind_model

        symbols = request["data_requirements"]["symbols"]
        if len(symbols) != 1:
            raise ValueError("perpetual_config: one instrument per account required")
        model = simulation["perpetual_execution_config"]
        account = request["simulation"]["account"]
        wallet = _starting_balance_atoms(
            _dict(_dict(raw_config.get("simulation")).get("account")).get(
                "starting_balance"
            ),
            model["account"]["scales"]["money_scale"],
        )
        account["starting_balance_atoms"] = wallet
        request["simulation"]["perpetual_execution_spec"] = bind_model(
            model,
            resolved_request_id,
            strategy_id,
            account["base_currency"],
            symbols[0],
            wallet,
        )
    if data.get("request_coverage") is not None:
        request["data_requirements"]["request_coverage"] = deepcopy(
            data["request_coverage"]
        )
    if "evaluation_policy" in data:
        request["data_requirements"]["evaluation_policy"] = deepcopy(
            data["evaluation_policy"]
        )
    for field in DATA_CALENDAR_FIELDS:
        if field in data:
            request["data_requirements"][field] = deepcopy(data[field])
    request["request_hash"] = engine_request_hash(request)
    validate_engine_request(request)
    return request


def _starting_balance_atoms(starting_balance: Any, money_scale: Any) -> str:
    """Convert the public cash amount to exact integer money atoms."""
    try:
        amount = Decimal(str(starting_balance))
        scale = int(money_scale)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(
            "cash starting_balance and money_scale must be exact decimal values"
        ) from exc
    if (
        isinstance(money_scale, bool)
        or scale < 0
        or scale > 9
        or not amount.is_finite()
    ):
        raise ValueError("cash starting_balance or money_scale is invalid")
    atoms = amount * (Decimal(10) ** scale)
    integral_atoms = atoms.to_integral_value()
    if atoms != integral_atoms:
        raise ValueError(
            "cash starting_balance is not exactly representable at the declared money_scale"
        )
    atom_value = int(integral_atoms)
    if atom_value <= 0 or atom_value > 9_223_372_036_854_775_807:
        raise ValueError(
            "cash starting_balance_atoms is outside the supported integer range"
        )
    return str(atom_value)


def _external_benchmark_reference_feature(
    data: Mapping[str, Any],
    *,
    bar_time: Mapping[str, Any],
    external_features: list[Any],
) -> Dict[str, Any] | None:
    """Compile a configured benchmark into the formal reference-stream contract.

    A benchmark is reporting context, not a tradable universe member.  It
    always receives its own typed provider request and sealed reference-stream
    identity, including when provider and symbol match the execution stream.
    This keeps benchmark loading on the shared provider route without changing
    portfolio symbols or borrowing execution rows as benchmark data.
    """

    raw_benchmark = data.get("benchmark")
    if raw_benchmark is None:
        return None
    benchmark = (
        dict(raw_benchmark)
        if isinstance(raw_benchmark, Mapping)
        else {"symbol": str(raw_benchmark)}
    )
    symbol = str(benchmark.get("symbol") or "").strip()
    if not symbol:
        return None
    benchmark_provider = str(
        benchmark.get("provider")
        or benchmark.get("provider_id")
        or data.get("provider")
        or data.get("source")
    ).strip()
    execution_stream_id = str(
        dict(data.get("stream_binding") or {}).get("execution_stream_id") or ""
    ).strip()
    streams = list(dict(bar_time).get("streams") or [])
    execution_stream = next(
        (
            dict(stream)
            for stream in streams
            if isinstance(stream, Mapping)
            and str(stream.get("stream_id") or "") == execution_stream_id
        ),
        None,
    )
    session_model = dict(dict(bar_time).get("session_model") or {})
    if not execution_stream or not session_model:
        raise ValueError(
            "external benchmark reference requires the typed execution stream"
        )
    start_raw = str(data.get("start_date") or "").strip()
    end_raw = str(data.get("end_date") or "").strip()
    if not start_raw or not end_raw:
        raise ValueError(
            "external benchmark reference requires explicit start_date and end_date"
        )
    start = _benchmark_reference_timestamp(start_raw)
    end = _benchmark_reference_timestamp(end_raw)

    feature_id = "benchmark_" + re.sub(r"[^a-z0-9]+", "_", symbol.lower()).strip("_")
    if not feature_id or feature_id == "benchmark_":
        raise ValueError("external benchmark symbol cannot produce a feature identity")
    existing_ids = {
        str(item.get("feature_id") or "")
        for item in external_features
        if isinstance(item, Mapping)
    }
    if feature_id in existing_ids:
        raise ValueError(
            "external benchmark reference feature_id conflicts with an existing "
            f"external feature: {feature_id}"
        )

    stream_bar = dict(execution_stream.get("bar_spec") or {})
    bar_spec = {
        "aggregation": "time",
        "step": stream_bar.get("step"),
        "unit": stream_bar.get("unit"),
        "price_type": "last",
        "partial_final_bar_policy": "omit",
    }
    calendar_id = str(session_model.get("calendar_id") or "")
    timezone = str(session_model.get("timezone") or "")
    if not calendar_id or not timezone or not benchmark_provider:
        raise ValueError(
            "external benchmark reference requires provider, calendar_id and timezone"
        )
    availability = _benchmark_reference_availability(stream_bar, symbol)
    return {
        "feature_id": feature_id,
        "schema_version": "external_feature_time.v1",
        "contract_id": "lo2cin4bt.external_feature_time.v1",
        "source": {
            "kind": "provider_bars",
            "provider_id": benchmark_provider,
            "symbol": symbol,
            "window": {"start": start, "end_exclusive": end},
        },
        "field": "close",
        "bar_spec": bar_spec,
        "calendar_id": calendar_id,
        "timezone": timezone,
        "availability": availability,
        "alignment": {
            "destination_execution_stream_id": execution_stream_id,
            "destination_calendar_id": calendar_id,
            "destination_timezone": timezone,
            "session_relation": "same_official_session_label",
            "carry_policy": "forbidden",
            "order_cutoff": {
                "model": "explicit_utc_timestamp_evidence",
                "timestamp_field": "order_cutoff_timestamp",
                "destination_open_field": "destination_open_timestamp",
                "comparison": "available_time <= order_cutoff < destination_session_open",
            },
            "close_action": "pre_scheduled_destination_session_close",
            "missing_destination_close": "fail_run",
        },
        "validator_replay": {
            "source": "raw_market_data_bundle_v3_tables",
            "policy": "non_circular_recompute",
            "evidence_fields": [
                "source_row_id",
                "value",
                "event_timestamp",
                "available_timestamp",
                "source_session_label",
                "destination_session_label",
                "order_cutoff_timestamp",
                "destination_open_timestamp",
                "scheduled_close_timestamp",
            ],
        },
    }


def _benchmark_reference_availability(
    bar_spec: Mapping[str, Any], symbol: str
) -> Dict[str, str]:
    """Compile benchmark availability without changing an existing model's meaning."""

    unit = str(bar_spec.get("unit") or "").strip().lower()
    try:
        step = int(bar_spec.get("step"))
    except (TypeError, ValueError) as error:
        raise ValueError(
            "external benchmark bar_spec.step must be a positive integer"
        ) from error
    if step <= 0:
        raise ValueError("external benchmark bar_spec.step must be a positive integer")
    if unit == "minute":
        model = "provider_bar_close_plus_assumed_lag"
        identity_component = "benchmark_bar_close"
        display_value = f"{symbol} benchmark source-bar close"
        max_age = f"PT{step}M"
    elif unit == "hour":
        model = "provider_bar_close_plus_assumed_lag"
        identity_component = "benchmark_bar_close"
        display_value = f"{symbol} benchmark source-bar close"
        max_age = f"PT{step}H"
    else:
        model = "provider_session_close_plus_assumed_lag"
        identity_component = "benchmark_session_close"
        display_value = f"{symbol} benchmark source-session close"
        max_age = f"P{step}D" if unit == "day" else "P1D"
    return {
        "model": model,
        "lag": "PT0S",
        "lag_semantics": "fixture_assumption_not_historical_provider_fact",
        "identity_component": identity_component,
        "display_value": display_value,
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp",
        "max_age": max_age,
    }


def _benchmark_reference_timestamp(value: str) -> str:
    """Canonicalize a benchmark window boundary to an RFC3339 UTC instant."""

    text = str(value or "").strip()
    try:
        if len(text) == 10:
            parsed = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        else:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            else:
                parsed = parsed.astimezone(timezone.utc)
    except ValueError as exc:
        raise ValueError(
            f"external benchmark reference window boundary is invalid: {value}"
        ) from exc
    return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")


def canonical_candidate_id(
    base_strategy_id: str,
    workflow_id: str,
    parameter_suffix: str = CANDIDATE_ID_FIXED_SUFFIX,
) -> str:
    base_id = validate_base_strategy_id(base_strategy_id)
    workflow = _validate_candidate_id_component(workflow_id, field="workflow_id")
    if workflow not in WORKFLOW_IDS:
        raise ValueError(f"Unknown canonical candidate workflow_id: {workflow}")
    suffix = _validate_candidate_id_component(
        parameter_suffix,
        field="parameter_suffix",
    )
    candidate_id = f"{base_id}:{workflow}:{suffix}"
    return candidate_id


def canonical_parameter_suffix(parameters: Mapping[str, Any]) -> str:
    if not parameters:
        return CANDIDATE_ID_FIXED_SUFFIX
    parts = []
    for raw_key, raw_value in sorted(parameters.items(), key=lambda item: str(item[0])):
        key = _slug_candidate_component(raw_key)
        value = _slug_candidate_component(raw_value)
        parts.append(f"{key}_{value}")
    return _validate_candidate_id_component(
        "_".join(parts),
        field="parameter_suffix",
    )


def validate_base_strategy_id(value: Any) -> str:
    return _validate_candidate_id_component(value, field="base_strategy_id")


def validate_canonical_candidate_id(
    candidate_id: Any,
    *,
    base_strategy_id: Any = "",
    workflow_id: Any = "",
    parameter_suffix: Any = "",
) -> str:
    text = str(candidate_id or "").strip()
    parts = text.split(":")
    if len(parts) != 3:
        raise ValueError(
            "candidate_id must use base_strategy_id:workflow_id:parameter_suffix"
        )
    parsed_base, parsed_workflow, parsed_suffix = parts
    expected = canonical_candidate_id(parsed_base, parsed_workflow, parsed_suffix)
    if text != expected:
        raise ValueError("candidate_id is not canonical")
    if str(base_strategy_id or "").strip() and parsed_base != validate_base_strategy_id(
        base_strategy_id
    ):
        raise ValueError("candidate_id base_strategy_id does not match EngineRequest")
    if str(workflow_id or "").strip() and parsed_workflow != str(workflow_id).strip():
        raise ValueError("candidate_id workflow_id does not match EngineRequest")
    if (
        str(parameter_suffix or "").strip()
        and parsed_suffix != str(parameter_suffix).strip()
    ):
        raise ValueError(
            "candidate_id parameter_suffix does not match resolved parameters"
        )
    return text


def _validate_candidate_id_component(value: Any, *, field: str) -> str:
    text = str(value or "").strip()
    if not text or not CANDIDATE_ID_COMPONENT_PATTERN.fullmatch(text):
        raise ValueError(
            f"{field} must start with an alphanumeric character and contain only "
            "letters, numbers, '.', '_' or '-'"
        )
    return text


def _slug_candidate_component(value: Any) -> str:
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, (dict, list, tuple)):
        text = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        )
    else:
        text = str(value).strip().lower()
    text = text.replace("-", "m").replace(".", "p")
    text = re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_")
    if not text:
        raise ValueError("parameter values must produce a non-empty canonical suffix")
    return text


def engine_request_hash(request: Mapping[str, Any]) -> str:
    payload = deepcopy(dict(request or {}))
    payload.pop("request_hash", None)
    return _stable_hash(payload)


_matrix_validation_registry = ContextVar("matrix_validation_registry", default=None)


@contextmanager
def matrix_request_validation_scope():
    """Reuse native admissions for identical request bytes during one matrix read."""
    token = _matrix_validation_registry.set(set())
    try:
        yield
    finally:
        _matrix_validation_registry.reset(token)


def validate_engine_request(request: Mapping[str, Any]) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import prepare_native

    checked = _matrix_validation_registry.get()
    if checked is None:
        prepare_native(request, compilation=True)
        return
    # Include the supplied digest and the computed content. An edited payload
    # cannot reuse the validation of a previous request carrying the same ID.
    key = (request.get("request_hash"), engine_request_hash(request))
    if key not in checked:
        prepare_native(request, compilation=True)
        checked.add(key)


def strategy_run_from_engine_request(request: Mapping[str, Any]) -> Dict[str, Any]:
    """Materialize the current Python engine input while Rust migration is in progress."""

    validate_engine_request(request)
    payload = deepcopy(dict(request))
    strategy = _dict(payload.get("strategy"))
    workflow = _dict(payload.get("workflow"))
    data_requirements = _dict(payload.get("data_requirements"))
    decision = _dict(strategy.get("decision_plan"))
    simulation = _dict(payload.get("simulation"))
    request_account = deepcopy(_dict(simulation.get("account")))
    # Integer atoms are an EngineRequest/Rust boundary field derived from the
    # public decimal starting_balance. They do not belong in StrategyRunConfig.
    request_account.pop("starting_balance_atoms", None)
    outputs = _dict(payload.get("outputs"))

    platform = {
        "strategy_mode_id": strategy.get("strategy_mode_id"),
        "strategy_profile_id": strategy.get("strategy_profile_id"),
        "workflow_id": workflow.get("workflow_id"),
    }
    if workflow.get("run_scope") in {
        "validation_train_window",
        "validation_test_window",
    }:
        # One validation window is one resolved engine run; the outer validation
        # workflow remains authoritative in EngineRequest.workflow.
        platform["workflow_id"] = "single_backtest"
    if strategy.get("strategy_preset_id"):
        platform["strategy_preset_id"] = strategy["strategy_preset_id"]
    config: Dict[str, Any] = {
        "schema_version": "strategy_run",
        "platform": platform,
        "data": deepcopy(_dict(data_requirements.get("provider_config"))),
        "universe": deepcopy(_dict(data_requirements.get("universe_config"))),
        "factor_pipeline": deepcopy(_dict(decision.get("factor_pipeline"))),
        "computed_fields": deepcopy(list(decision.get("computed_fields") or [])),
        "signals": deepcopy(_dict(decision.get("signals"))),
        "selection": deepcopy(_dict(decision.get("selection"))),
        "allocation": deepcopy(_dict(decision.get("allocation"))),
        "rebalance": deepcopy(_dict(decision.get("rebalance"))),
        "simulation": {
            "account": request_account,
            "venue": deepcopy(_dict(simulation.get("venue"))),
            "clock": deepcopy(_dict(simulation.get("clock"))),
        },
        "fill_model": deepcopy(_dict(simulation.get("fill_model"))),
        "risk": deepcopy(_dict(simulation.get("risk"))),
        "parameter_domains": deepcopy(_dict(workflow.get("parameter_domains"))),
        "combo_limits": deepcopy(_dict(workflow.get("combo_guard"))),
        "metricstracker": deepcopy(_dict(outputs.get("metricstracker"))),
        "statanalyser": deepcopy(_dict(outputs.get("statanalyser"))),
        "outputs": deepcopy(_dict(outputs.get("requested"))),
        "metadata": {
            "strategy_id": validate_base_strategy_id(strategy.get("base_strategy_id"))
        },
    }
    if workflow.get("run_scope") in {"validation_train_window", "validation_test_window"}:
        config["combo_limits"].pop("execution_selection", None)
    if "cash_quantity_capability" in simulation:
        config["simulation"]["cash_quantity_capability"] = deepcopy(
            simulation["cash_quantity_capability"]
        )
    if "instrument_terms" in simulation:
        config["simulation"]["instrument_terms"] = deepcopy(
            simulation["instrument_terms"]
        )
    if "perpetual_execution_spec" in simulation:
        from backtester.PerpetualConfig_backtester import authoring_model

        config["simulation"]["perpetual_execution_config"] = authoring_model(
            simulation["perpetual_execution_spec"]
        )
    config["data"]["bar_time"] = deepcopy(_dict(data_requirements.get("bar_time")))
    config["data"]["stream_binding"] = deepcopy(_dict(strategy.get("stream_binding")))
    for field in DATA_CALENDAR_FIELDS:
        if field in data_requirements:
            config["data"][field] = deepcopy(data_requirements[field])
    resolved_parameters = _dict(workflow.get("resolved_parameters"))
    if resolved_parameters:
        config = _replace_parameter_refs(config, resolved_parameters)
        if not (
            platform["workflow_id"] == "parameter_matrix"
            and (
                simulation.get("cash_quantity_capability") is not None
                or _dict(simulation.get("perpetual_execution_spec")).get(
                    "schema_version"
                )
                == "perpetual_execution_request.v2"
            )
        ):
            config["parameter_domains"] = {}
    window = workflow.get("window")
    if isinstance(window, Mapping):
        config["data"]["start_date"] = str(window.get("start") or "")
        config["data"]["end_date"] = str(window.get("end") or "")
    # The native check above used the original workflow window and request identity.
    return normalize_strategy_run_document(config)


def _reject_legacy_time_fields(
    payload: Mapping[str, Any], *, allow_month_end_calendar: bool = False
) -> None:
    legacy_time_fields = {"frequency", "interval", "timezone"}
    if not allow_month_end_calendar:
        legacy_time_fields.add("calendar")
    legacy_fields = sorted(set(payload) & legacy_time_fields)
    if legacy_fields:
        raise ValueError(
            "data.bar_time is the only time contract; legacy frequency fields are not "
            "supported: " + ", ".join(legacy_fields)
        )


def _validate_external_provider_window(data: Mapping[str, Any]) -> None:
    provider_raw = str(data.get("provider") or data.get("source") or "").strip()
    try:
        canonical_provider_id(provider_raw)
    except ValueError:
        return
    for field in ("start_date", "end_date"):
        if not str(data.get(field) or "").strip():
            raise ValueError(
                f"external provider data requires explicit {field}; "
                "connectors never resolve an implicit current time"
            )


def _provider_config(data: Mapping[str, Any]) -> Dict[str, Any]:
    provider_config = {
        key: deepcopy(value)
        for key, value in data.items()
        if key
        not in {
            "bar_time",
            "stream_binding",
            "evaluation_window",
            *DATA_CALENDAR_FIELDS,
        }
    }
    if provider_config.get("provider") == "binance":
        options = provider_config.get("provider_options")
        if isinstance(options, dict) and options.get("market_type") == "usdt_perpetual":
            from dataloader.binance_contract_spec import verified_contract_spec_pin

            options["archived_contract_spec_sha256"] = verified_contract_spec_pin(
                options.get("archived_contract_spec_sha256")
            )
    legacy_paths = _legacy_time_field_paths(provider_config)
    if legacy_paths:
        raise ValueError(
            "EngineRequest provider_config must not contain legacy time fields: "
            + ", ".join(legacy_paths)
        )
    return provider_config


def _legacy_time_field_paths(value: Any, prefix: str = "data") -> list[str]:
    paths: list[str] = []
    if isinstance(value, Mapping):
        for key, item in value.items():
            path = f"{prefix}.{key}"
            if key in {"frequency", "interval", "calendar", "timezone"}:
                # External feature contracts carry their own source calendar and
                # timezone.  Those are typed, point-in-time reference metadata,
                # not the retired top-level execution-time fields.
                if ".external_features[" not in prefix:
                    paths.append(path)
            else:
                paths.extend(_legacy_time_field_paths(item, path))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            paths.extend(_legacy_time_field_paths(item, f"{prefix}[{index}]"))
    return paths


def _validate_stream_binding(
    binding: Mapping[str, Any],
    bar_time: Mapping[str, Any],
    *,
    provider: str,
) -> Dict[str, str]:
    expected_fields = {"execution_stream_id", "decision_stream_id"}
    unknown_fields = sorted(set(binding) - expected_fields)
    missing_fields = sorted(expected_fields - set(binding))
    if unknown_fields or missing_fields:
        raise ValueError(
            "data.stream_binding fields are invalid: "
            f"missing={missing_fields}, unknown={unknown_fields}"
        )
    streams = {
        str(stream.get("stream_id") or ""): stream
        for stream in list(bar_time.get("streams") or [])
        if isinstance(stream, Mapping)
    }
    execution_stream_id = str(binding.get("execution_stream_id") or "").strip()
    decision_stream_id = str(binding.get("decision_stream_id") or "").strip()
    execution_stream = streams.get(execution_stream_id)
    if execution_stream is None or execution_stream.get("role") != "execution":
        raise ValueError(
            "data.stream_binding.execution_stream_id must reference the declared "
            "execution stream"
        )
    execution_source = _dict(execution_stream.get("source"))
    if execution_source.get("kind") != "external":
        raise ValueError(
            "data.stream_binding.execution_stream_id must reference an external stream"
        )
    if str(execution_source.get("provider_id") or "").strip() != provider:
        raise ValueError(
            "data.stream_binding.execution_stream_id provider_id must match data.provider"
        )
    if decision_stream_id not in streams:
        raise ValueError(
            "data.stream_binding.decision_stream_id must reference a declared stream"
        )
    decision_stream = streams[decision_stream_id]
    if (
        decision_stream_id != execution_stream_id
        and decision_stream.get("role") != "decision"
    ):
        raise ValueError(
            "data.stream_binding.decision_stream_id must reference a decision stream "
            "or the execution stream"
        )
    current_stream_id = decision_stream_id
    visited: set[str] = set()
    while current_stream_id != execution_stream_id:
        if current_stream_id in visited:
            raise ValueError("data.stream_binding decision lineage contains a cycle")
        visited.add(current_stream_id)
        current = streams[current_stream_id]
        source = _dict(current.get("source"))
        if source.get("kind") != "derived":
            raise ValueError(
                "data.stream_binding.decision_stream_id must derive from "
                "execution_stream_id"
            )
        current_stream_id = str(source.get("parent_stream_id") or "")
        if current_stream_id not in streams:
            raise ValueError(
                "data.stream_binding.decision_stream_id has an undeclared parent stream"
            )
    return {
        "execution_stream_id": execution_stream_id,
        "decision_stream_id": decision_stream_id,
    }


def _decision_plan(config: Mapping[str, Any]) -> Dict[str, Any]:
    operations = _required_operations(config)
    actions = _required_actions(config)
    return {
        "factor_pipeline": deepcopy(_dict(config.get("factor_pipeline"))),
        "computed_fields": deepcopy(list(config.get("computed_fields") or [])),
        "signals": deepcopy(_dict(config.get("signals"))),
        "selection": deepcopy(_dict(config.get("selection"))),
        "allocation": deepcopy(_dict(config.get("allocation"))),
        "rebalance": deepcopy(_dict(config.get("rebalance"))),
        "required_operations": operations,
        "required_actions": actions,
    }


def _required_operations(config: Mapping[str, Any]) -> list[str]:
    registry = build_registry()
    discovered: set[str] = set()
    for section_name in (
        "factor_pipeline",
        "computed_fields",
        "signals",
        "selection",
        "rebalance",
    ):
        for raw_op in _walk_named_values(config.get(section_name), "op"):
            spec = registry.resolve(str(raw_op))
            if spec is None:
                raise ValueError(f"Unsupported Strategy Building Block op: {raw_op}")
            discovered.add(str(spec["canonical_id"]))
    return sorted(discovered)


def _required_actions(config: Mapping[str, Any]) -> list[str]:
    actions = []
    for item in list(_dict(config.get("fill_model")).get("actions") or []):
        if not isinstance(item, Mapping):
            continue
        action = str(item.get("action") or "").strip()
        if not action:
            continue
        if action not in SUPPORTED_TIMELINE_ACTIONS:
            raise ValueError(f"Unsupported timeline action: {action}")
        actions.append(action)
    return sorted(set(actions))


def _walk_named_values(value: Any, key_name: str) -> list[Any]:
    values: list[Any] = []
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key == key_name:
                values.append(item)
            else:
                values.extend(_walk_named_values(item, key_name))
    elif isinstance(value, list):
        for item in value:
            values.extend(_walk_named_values(item, key_name))
    return values


def _replace_parameter_refs(value: Any, parameters: Mapping[str, Any]) -> Any:
    if isinstance(value, Mapping):
        if set(value) == {"param_ref"}:
            reference = str(value.get("param_ref") or "")
            if reference not in parameters:
                raise ValueError(f"Missing resolved parameter: {reference}")
            return deepcopy(parameters[reference])
        return {
            key: _replace_parameter_refs(item, parameters)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_replace_parameter_refs(item, parameters) for item in value]
    return deepcopy(value)


def _window_payload(window: Optional[Mapping[str, Any]]) -> Optional[Dict[str, str]]:
    if window is None:
        return None
    fields = ("history_start", "start", "end")
    expected = set(fields)
    missing = sorted(expected - set(window))
    unknown = sorted(set(window) - expected)
    if missing or unknown:
        raise ValueError(
            "EngineRequest window requires exactly history_start, start and end; "
            f"missing={missing}, unknown={unknown}"
        )
    payload = {field: str(window.get(field) or "").strip() for field in fields}
    parsed: Dict[str, date] = {}
    for field in ("history_start", "start", "end"):
        try:
            parsed[field] = date.fromisoformat(payload[field])
        except ValueError as exc:
            raise ValueError(
                f"EngineRequest window.{field} must be canonical YYYY-MM-DD"
            ) from exc
        if parsed[field].isoformat() != payload[field]:
            raise ValueError(
                f"EngineRequest window.{field} must be canonical YYYY-MM-DD"
            )
    if not parsed["history_start"] <= parsed["start"] <= parsed["end"]:
        raise ValueError("EngineRequest window requires history_start <= start <= end")
    return payload


def _default_run_scope(workflow_id: str) -> str:
    return {
        "single_backtest": "single",
        "parameter_matrix": "matrix_batch",
        "walk_forward_analysis": "validation_train_window",
        "rolling_validation": "validation_test_window",
        "statanalyser": "statistics",
    }.get(workflow_id, "")


def _stable_hash(value: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _dict(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}

"""Unified strategy run config normalizer and execution planner.

This module is the contract bridge for the unified backtest direction.  It
does not replace the existing engines yet; it gives autorunner, WFA, app
payloads, and tests one normalized view of single-asset and multi-asset runs.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import date, timedelta
import hashlib
import itertools
from decimal import Decimal, InvalidOperation
import json
import math
import re
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Mapping, Optional, Sequence

from backtester.ops.support_checker import (
    StrategyBuildingBlockSupportError,
    timeline_action_has_sealed_pre_session_proof,
    timeline_action_has_deferred_asof_reference_dependency,
    timeline_action_is_pre_session_known,
    timeline_action_is_sealed_same_session_flatten,
    validate_strategy_run_support,
)
from backtester.ops.registry import build_registry, materialize_operation_defaults
from backtester.RuntimeContracts_backtester import build_normalized_strategy_plan
from runtime_contracts.timeframe_contracts import (
    parse_external_feature_max_age_ns,
    validate_calendar_window_start,
    validate_bar_time_contract,
)


SCHEMA_VERSION = "strategy_run"
WFA_SCHEMA_VERSION = "wfa_run"

STRATEGY_MODE_IDS = {
    "multi_asset_portfolio",
}

WORKFLOW_IDS = {
    "single_backtest",
    "parameter_matrix",
    "walk_forward_analysis",
    "rolling_validation",
    "statanalyser",
}

VALIDATION_WORKFLOW_IDS = {
    "walk_forward_analysis",
    "rolling_validation",
}

PORTFOLIO_MODE_IDS = {
    "multi_asset_portfolio",
}

STRATEGY_PROFILE_IDS = {
    "",
    "selection_timing_portfolio",
    "allocation_portfolio",
    "rotation_portfolio",
    "calendar_event_portfolio",
    "pair_spread_portfolio",
    "multi_leg_event_portfolio",
}

STRATEGY_PRESET_IDS = {
    "",
    "single_asset_signal",
}

EVALUATION_POLICY_CONTRACT_VERSION = "evaluation-policy.v1"
EVALUATION_START_MODES = {"prehistory", "cold_start"}

ALLOCATION_METHOD_IDS = {
    "",
    "equal_weight",
    "equal_weight_long_short",
    "fixed_weights",
    "position_state",
    "calendar_event_overlay",
}

RISK_GATE_ACTION_IDS = {
    "",
    "flatten",
    "permanent_stop",
    "shadow_until_recovery",
    "block_new_orders",
    "reduce_exposure",
}

SIMULTANEOUS_SIGNAL_POLICY_IDS = {
    "reject",
    "entry_priority",
    "exit_priority",
}

LEGACY_DATA_TIME_FIELDS = {
    "frequency",
    "interval",
    "calendar",
    "timezone",
}

SUPPORTED_EXCHANGE_CALENDAR_IDS: tuple[str, ...] = (
    "CRYPTO_24_7",
    "XNYS",
    "XHKG",
    "WEEKDAY_ONLY",
    "EXPLICIT",
)
_SUPPORTED_EXCHANGE_CALENDAR_ID_SET = frozenset(SUPPORTED_EXCHANGE_CALENDAR_IDS)
DATA_CALENDAR_FIELDS = ("calendar", "asset_calendars", "calendar_overrides")
_STRICT_ISO_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")

COMPUTED_FIELD_SOURCE_KEYS = (
    "source",
    "right_source",
    "true_source",
    "false_source",
    "high_source",
    "high",
    "low_source",
    "low",
    "close_source",
)

STRATEGY_RUN_TOP_LEVEL_FIELDS = {
    "schema_version",
    "platform",
    "data",
    "universe",
    "factor_pipeline",
    "computed_fields",
    "signals",
    "selection",
    "allocation",
    "rebalance",
    "simulation",
    "fill_model",
    "risk",
    "parameter_domains",
    "combo_limits",
    "metricstracker",
    "statanalyser",
    "outputs",
    "metadata",
}


class StrategyRunConfigError(ValueError):
    """Raised when a strategy run config cannot be normalized or planned."""

    def __init__(self, message: str, *, error_code: Optional[str] = None) -> None:
        super().__init__(message)
        self.error_code = error_code


@dataclass(frozen=True)
class ExecutionPlan:
    """Decision-complete execution plan for a normalized strategy run config."""

    schema_version: str
    strategy_mode_id: str
    strategy_profile_id: str
    strategy_preset_id: str
    workflow_id: str
    result_type: str
    universe_size: int
    uses_factor_pipeline: bool
    vector_precompute: bool
    accounting_backend: str
    execution_backend: str
    requires_portfolio_accounting: bool
    can_optimize_parameters: bool
    is_rolling_validation: bool
    stages: List[Dict[str, Any]]
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "strategy_mode_id": self.strategy_mode_id,
            "strategy_profile_id": self.strategy_profile_id,
            "strategy_preset_id": self.strategy_preset_id,
            "workflow_id": self.workflow_id,
            "result_type": self.result_type,
            "universe_size": self.universe_size,
            "uses_factor_pipeline": self.uses_factor_pipeline,
            "vector_precompute": self.vector_precompute,
            "accounting_backend": self.accounting_backend,
            "execution_backend": self.execution_backend,
            "requires_portfolio_accounting": self.requires_portfolio_accounting,
            "can_optimize_parameters": self.can_optimize_parameters,
            "is_rolling_validation": self.is_rolling_validation,
            "stages": deepcopy(self.stages),
            "reason": self.reason,
        }


def normalize_strategy_run_config(
    raw_config: Mapping[str, Any],
    *,
    source_path: Optional[Path | str] = None,
    repo_root: Optional[Path | str] = None,
) -> Dict[str, Any]:
    """Normalize current run configs into the canonical Strategy Run Config.

    Supported inputs:
    - already-normalized canonical schema
    """

    normalized = normalize_strategy_run_document(raw_config)
    simulation = normalized["simulation"]
    if "perpetual_execution_config" in simulation or "idle_cash_interest_policy" in simulation["account"]:
        from backtester.EngineRequest_backtester import build_engine_request

        # Standalone authoring callers receive the same native decision as execution.
        workflow = normalized["platform"]["workflow_id"]
        scope = "single" if workflow in {"walk_forward_analysis", "rolling_validation"} else ""
        build_engine_request(raw_config, run_scope=scope)
    return normalized


def new_strategy_account_defaults(raw_config: Mapping[str, Any]) -> Dict[str, Any]:
    """Resolve a newly authored run from its explicit execution contract."""
    raw = deepcopy(dict(raw_config))
    simulation = _dict(raw.get("simulation"))
    account = _dict(simulation.get("account"))
    perpetual = "perpetual_execution_config" in simulation
    cash = "cash_quantity_capability" in simulation
    if perpetual == cash or account.get("balance_mode", "cash") != "cash":
        raise StrategyRunConfigError(
            "normalized_equity_new_run_retired: declare one cash, margin or perpetual execution contract for a new run"
        )
    account.setdefault("balance_mode", "cash")
    if perpetual:
        account.setdefault("account_type", "usdt_perpetual")
    simulation["account"] = account
    raw["simulation"] = simulation
    return raw


def normalize_strategy_run_document(raw_config: Mapping[str, Any]) -> Dict[str, Any]:
    """Normalize the public document before constructing the canonical request."""
    from backtester.PerpetualConfig_backtester import validate_authoring

    validate_authoring(raw_config)
    from backtester.StockPriceBasisConfig_backtester import (
        validate_authoring as validate_stock_authoring,
    )

    validate_stock_authoring(raw_config)
    raw = deepcopy(dict(raw_config or {}))
    if is_strategy_run_schema_version(
        raw.get("schema_version")
    ) and _looks_like_current_strategy_run(raw):
        return _finalize_normalized(raw)
    raise StrategyRunConfigError(
        "Unsupported strategy run config; expected a canonical strategy run config."
    )


def normalize_wfa_run_config(
    raw_config: Mapping[str, Any],
    *,
    source_path: Optional[Path | str] = None,
    repo_root: Optional[Path | str] = None,
) -> Dict[str, Any]:
    """Validate and normalize a canonical WFA run shell."""

    del source_path, repo_root
    raw = deepcopy(dict(raw_config or {}))
    if is_wfa_run_schema_version(raw.get("schema_version")):
        return _finalize_wfa(raw)
    raise StrategyRunConfigError(
        "Unsupported WFA config; expected a canonical wfa_run config."
    )


def resolve_wfa_strategy_run_path(
    raw_config: Mapping[str, Any],
    *,
    source_path: Optional[Path | str] = None,
    repo_root: Optional[Path | str] = None,
) -> str:
    """Return the canonical strategy_run_path for a WFA workflow config."""

    normalized = normalize_wfa_run_config(
        raw_config,
        source_path=source_path,
        repo_root=repo_root,
    )
    return str(normalized.get("strategy_run_path") or "").strip()


def validate_repo_relative_json_path(
    path_text: Any, *, field_name: str = "path"
) -> str:
    """Validate a repo-relative JSON config reference.

    Runtime callers use this in addition to JSON Schema because some paths are
    resolved after loading and may bypass schema validation.
    """

    text = str(path_text or "").strip()
    if not text:
        return ""
    path = Path(text)
    normalized = text.replace("\\", "/")
    parts = PurePosixPath(normalized).parts
    if (
        path.is_absolute()
        or normalized.startswith("/")
        or re.match(r"^[A-Za-z]:", normalized)
    ):
        raise StrategyRunConfigError(f"{field_name} must be a repo-relative JSON path")
    if any(part == ".." for part in parts):
        raise StrategyRunConfigError(
            f"{field_name} must not contain parent-directory segments"
        )
    if not normalized.lower().endswith(".json"):
        raise StrategyRunConfigError(f"{field_name} must point to a JSON config")
    return text


def is_strategy_run_schema_version(value: Any) -> bool:
    return str(value or "") == SCHEMA_VERSION


def is_wfa_run_schema_version(value: Any) -> bool:
    return str(value or "") == WFA_SCHEMA_VERSION


def _looks_like_current_strategy_run(config: Mapping[str, Any]) -> bool:
    return all(
        isinstance(config.get(key), Mapping) for key in ("platform", "data", "universe")
    )


def plan_strategy_execution(config: Mapping[str, Any]) -> Dict[str, Any]:
    """Return a vector-hybrid execution plan for a canonical strategy_run config."""

    normalized = (
        normalize_strategy_run_config(config)
        if not (
            is_strategy_run_schema_version(dict(config or {}).get("schema_version"))
            and _looks_like_current_strategy_run(dict(config or {}))
        )
        else _finalize_normalized(dict(config))
    )
    platform = normalized["platform"]
    universe = normalized["universe"]
    mode_id = platform["strategy_mode_id"]
    profile_id = str(platform.get("strategy_profile_id") or "").strip()
    preset_id = str(platform.get("strategy_preset_id") or "").strip()
    workflow_id = platform["workflow_id"]
    symbols = list(universe.get("symbols") or [])
    result_type = (
        "portfolio"
        if mode_id in PORTFOLIO_MODE_IDS or len(symbols) > 1
        else "single_asset"
    )
    if len(symbols) == 1 and preset_id == "single_asset_signal":
        result_type = "single_asset"
    has_computed_fields = bool(normalized.get("computed_fields"))
    has_factor_pipeline = bool(normalized.get("factor_pipeline"))
    has_signals = bool(normalized.get("signals"))
    has_selection = bool(normalized.get("selection"))
    has_rebalance = bool(normalized.get("rebalance"))
    parameter_domains = _dict(normalized.get("parameter_domains"))
    can_optimize = bool(parameter_domains)
    is_rolling_validation = workflow_id == "rolling_validation"

    stages = [
        {
            "id": "factor_data_preparation",
            "backend": "vector",
            "enabled": has_factor_pipeline,
            "outputs": ["factor_input_frame", "data_quality"],
        },
        {
            "id": "factor_construction",
            "backend": "vector",
            "enabled": has_factor_pipeline,
            "outputs": ["factor_frame"],
        },
        {
            "id": "factor_preprocessing",
            "backend": "vector",
            "enabled": has_factor_pipeline,
            "outputs": ["clean_factor_frame"],
        },
        {
            "id": "factor_composite",
            "backend": "vector",
            "enabled": has_factor_pipeline,
            "outputs": ["factor_score_frame"],
        },
        {
            "id": "indicator_precompute",
            "backend": "vector",
            "enabled": has_computed_fields
            or has_factor_pipeline
            or has_signals
            or has_selection,
            "outputs": ["indicator_frame"],
        },
        {
            "id": "signal_or_selection",
            "backend": "vector",
            "enabled": has_signals or has_selection,
            "outputs": ["signal_frame", "target_candidates"],
        },
        {
            "id": "target_weight_generation",
            "backend": "vector",
            "enabled": has_signals or has_selection or has_rebalance,
            "outputs": ["target_weight_frame"],
        },
        {
            "id": "portfolio_accounting",
            "backend": "sequential",
            "enabled": True,
            "outputs": [
                "equity_curve",
                "trade_or_rebalance_events",
                "holdings",
                "asset_contribution",
            ],
        },
    ]

    reason = (
        "vector-hybrid: vector precompute for factors/indicators/signals/ranking, sequential "
        "accounting for cash, costs, turnover, holdings, and portfolio state"
    )
    execution_plan = ExecutionPlan(
        schema_version="execution_plan.v1",
        strategy_mode_id=mode_id,
        strategy_profile_id=profile_id,
        strategy_preset_id=preset_id,
        workflow_id=workflow_id,
        result_type=result_type,
        universe_size=len(symbols),
        uses_factor_pipeline=has_factor_pipeline,
        vector_precompute=any(
            stage["enabled"] and stage["backend"] == "vector" for stage in stages
        ),
        accounting_backend="sequential",
        execution_backend="vector_hybrid",
        requires_portfolio_accounting=True,
        can_optimize_parameters=can_optimize,
        is_rolling_validation=is_rolling_validation,
        stages=stages,
        reason=reason,
    ).to_dict()
    execution_plan["resolved_strategy_snapshot"] = _resolved_strategy_snapshot(
        normalized
    )
    execution_plan["engine_capability_requirements"] = _engine_capability_requirements(
        normalized,
        execution_plan=execution_plan,
    )
    execution_plan["canonical_runtime_plan"] = _canonical_runtime_plan(
        normalized,
        execution_plan=execution_plan,
    )
    execution_plan["param_axes"] = _param_axes(normalized)
    execution_plan["combo_guard"] = _combo_guard(normalized)
    execution_plan["plan_hash"] = _plan_hash(execution_plan)
    execution_plan["normalized_strategy_plan"] = build_normalized_strategy_plan(
        execution_plan
    )
    return execution_plan


def validate_strategy_run_config(config: Mapping[str, Any]) -> None:
    _finalize_normalized(dict(config or {}))


def validate_evaluation_policy_contract(payload: Any) -> None:
    """Validate the optional evaluation start policy without inferring defaults."""

    if not isinstance(payload, Mapping):
        raise StrategyRunConfigError(
            "data.evaluation_policy must be an object when supplied"
        )
    expected = {"contract_version", "start_mode"}
    unknown = sorted(set(payload) - expected)
    missing = sorted(expected - set(payload))
    if unknown or missing:
        raise StrategyRunConfigError(
            "data.evaluation_policy fields are invalid: "
            f"missing={missing}, unknown={unknown}"
        )
    if (
        not isinstance(payload["contract_version"], str)
        or payload["contract_version"] != EVALUATION_POLICY_CONTRACT_VERSION
    ):
        raise StrategyRunConfigError(
            "data.evaluation_policy.contract_version must be "
            f"{EVALUATION_POLICY_CONTRACT_VERSION}"
        )
    if (
        not isinstance(payload["start_mode"], str)
        or payload["start_mode"] not in EVALUATION_START_MODES
    ):
        raise StrategyRunConfigError(
            "data.evaluation_policy.start_mode must be one of: cold_start, prehistory"
        )


def validate_evaluation_window_contract(
    payload: Any, *, data: Mapping[str, Any], policy: Mapping[str, Any] | None
) -> None:
    """Validate explicit scoring bounds against acquisition and session identity."""

    if not isinstance(payload, Mapping):
        raise StrategyRunConfigError(
            "data.evaluation_window must be an object when supplied"
        )
    expected = {"history_start", "score_start", "score_end"}
    unknown = sorted(set(payload) - expected)
    missing = sorted(expected - set(payload))
    if unknown or missing:
        raise StrategyRunConfigError(
            "data.evaluation_window fields are invalid: "
            f"missing={missing}, unknown={unknown}"
        )
    if policy is None:
        raise StrategyRunConfigError(
            "data.evaluation_window requires data.evaluation_policy"
        )

    parsed: Dict[str, date] = {}
    for field in ("history_start", "score_start", "score_end"):
        value = payload.get(field)
        if not isinstance(value, str):
            raise StrategyRunConfigError(
                f"data.evaluation_window.{field} must be canonical YYYY-MM-DD"
            )
        try:
            parsed[field] = date.fromisoformat(value)
        except ValueError as exc:
            raise StrategyRunConfigError(
                f"data.evaluation_window.{field} must be canonical YYYY-MM-DD"
            ) from exc
        if parsed[field].isoformat() != value:
            raise StrategyRunConfigError(
                f"data.evaluation_window.{field} must be canonical YYYY-MM-DD"
            )

    acquisition: Dict[str, date] = {}
    for field in ("start_date", "end_date"):
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            raise StrategyRunConfigError(
                f"data.evaluation_window requires explicit data.{field}"
            )
        try:
            acquisition[field] = date.fromisoformat(value)
        except ValueError as exc:
            raise StrategyRunConfigError(
                f"data.{field} must be canonical YYYY-MM-DD when evaluation_window is supplied"
            ) from exc
        if acquisition[field].isoformat() != value:
            raise StrategyRunConfigError(
                f"data.{field} must be canonical YYYY-MM-DD when evaluation_window is supplied"
            )

    history_start = parsed["history_start"]
    score_start = parsed["score_start"]
    score_end = parsed["score_end"]
    if not (
        acquisition["start_date"]
        <= history_start
        <= score_start
        <= score_end
        < acquisition["end_date"]
    ):
        raise StrategyRunConfigError(
            "data.evaluation_window requires data.start_date <= history_start "
            "<= score_start <= score_end < data.end_date"
        )

    start_mode = policy.get("start_mode")
    if start_mode == "cold_start" and history_start != score_start:
        raise StrategyRunConfigError(
            "cold_start requires evaluation_window.history_start == score_start"
        )
    if start_mode == "prehistory" and history_start >= score_start:
        raise StrategyRunConfigError(
            "prehistory requires evaluation_window.history_start < score_start"
        )

    session_model = _dict(_dict(data.get("bar_time")).get("session_model"))
    calendar_id = str(session_model.get("calendar_id") or "").strip()
    if not calendar_id:
        raise StrategyRunConfigError(
            "data.evaluation_window requires a declared session calendar"
        )
    from runtime_contracts.calendar_windows import resolve_calendar_window

    for field, session_date in parsed.items():
        try:
            resolution = resolve_calendar_window(
                calendar_id,
                session_date.isoformat(),
                (session_date + timedelta(days=1)).isoformat(),
            )
        except ValueError as exc:
            raise StrategyRunConfigError(
                f"data.evaluation_window.{field} is invalid for declared calendar "
                f"{calendar_id}: {exc}"
            ) from exc
        if not any(
            item.session_label == session_date.isoformat()
            for item in resolution.sessions
        ):
            raise StrategyRunConfigError(
                f"data.evaluation_window.{field} must be a {calendar_id} session label"
            )


def _finalize_normalized(config: Dict[str, Any]) -> Dict[str, Any]:
    out = deepcopy(config)
    out["schema_version"] = SCHEMA_VERSION
    out["platform"] = _dict(out.get("platform"))
    out["data"] = _dict(out.get("data"))
    workflow_id = str(out["platform"].get("workflow_id") or "").strip().lower()
    if workflow_id not in WORKFLOW_IDS:
        raise StrategyRunConfigError(f"Unknown workflow_id: {workflow_id}")
    out["platform"]["workflow_id"] = workflow_id
    if "tradable_benchmark" in out["data"]:
        from backtester.PerpetualBenchmark_backtester import validate_declaration

        validate_declaration(out)
    if "evaluation_policy" in out["data"]:
        validate_evaluation_policy_contract(out["data"]["evaluation_policy"])
    if "sealed_bundle_reuse" in out["data"]:
        _validate_sealed_bundle_reuse_contract(out["data"]["sealed_bundle_reuse"])
    _validate_data_time_contract(out["data"])
    if "evaluation_window" in out["data"]:
        validate_evaluation_window_contract(
            out["data"]["evaluation_window"],
            data=out["data"],
            policy=(
                out["data"].get("evaluation_policy")
                if isinstance(out["data"].get("evaluation_policy"), Mapping)
                else None
            ),
        )
    out["universe"] = _dict(out.get("universe"))
    if _dict(out.get("factor_pipeline")):
        raise StrategyRunConfigError(
            "factor_pipeline is retired because it performed result-changing "
            "calculations in Python. Express supported factor inputs with "
            "computed_fields[] so the shared Rust engine owns the calculation; "
            "unsupported factor operations require a reviewed Rust building block."
        )
    out["factor_pipeline"] = _dict(out.get("factor_pipeline"))
    computed_fields = list(out.get("computed_fields") or [])
    if (
        "features" in out
        or "indicators" in out
        or (
            isinstance(out.get("metadata"), dict)
            and "legacy_backtester" in out["metadata"]
        )
    ):
        raise StrategyRunConfigError(
            "Current strategy_run configs must use computed_fields[] and must not include metadata.legacy_backtester."
        )
    out["computed_fields"] = computed_fields
    out["signals"] = _dict(out.get("signals"))
    out["selection"] = _dict(out.get("selection"))
    out["allocation"] = _dict(out.get("allocation"))
    out["rebalance"] = _dict(out.get("rebalance"))
    raw_simulation = _dict(out.get("simulation"))
    raw_account = _dict(raw_simulation.get("account"))
    account_type_explicit = "account_type" in raw_account
    leverage_limit_explicit = "leverage_limit" in raw_account
    out["simulation"] = _materialize_simulation(raw_simulation)
    fill_model = _dict(out.get("fill_model"))
    if "execution" in out:
        raise StrategyRunConfigError(
            "Current strategy_run configs must use fill_model{} and must not include execution{}."
        )
    unknown_fields = sorted(set(out) - STRATEGY_RUN_TOP_LEVEL_FIELDS)
    if unknown_fields:
        raise StrategyRunConfigError(
            "Unknown strategy_run top-level fields: " + ", ".join(unknown_fields)
        )
    out["fill_model"] = fill_model
    out["risk"] = _dict(out.get("risk"))
    if "gates" in out["risk"]:
        raise StrategyRunConfigError(
            "Current strategy_run configs must place risk controls directly under risk{}; "
            "risk.gates{} is not accepted."
        )
    gate_action = str(out["risk"].get("gate_action") or "").strip().lower()
    if gate_action not in RISK_GATE_ACTION_IDS:
        raise StrategyRunConfigError(
            "Unknown risk.gate_action: "
            f"{gate_action}. Use flatten, permanent_stop, shadow_until_recovery, "
            "block_new_orders, or reduce_exposure."
        )
    if gate_action:
        out["risk"]["gate_action"] = gate_action
    out["parameter_domains"] = _dict(out.get("parameter_domains"))
    out["combo_limits"] = _dict(out.get("combo_limits"))
    _validate_execution_selection(out)
    out["metricstracker"] = _dict(out.get("metricstracker"))
    out["statanalyser"] = _dict(out.get("statanalyser"))
    out["outputs"] = _dict(out.get("outputs"))
    out["metadata"] = _dict(out.get("metadata"))
    _apply_strategy_preset(out)
    _apply_strategy_profile_defaults(out)
    registry = build_registry()
    out["computed_fields"] = [
        materialize_operation_defaults(field, registry=registry)
        for field in out["computed_fields"]
    ]
    validate_computed_field_evaluation_domains(
        out["computed_fields"],
        out["data"].get("external_features"),
    )
    validate_rank_and_rebalance_parameters(
        _dict(out.get("selection")), _dict(out.get("rebalance")),
        _dict(out.get("allocation")).get("method"), _dict(out.get("simulation")), out["computed_fields"],
    )
    validate_event_window(out, _dict(out.get("fill_model")), _dict(out.get("universe")).get("symbols", []),
                          _dict(out.get("data")).get("external_features") or [], _dict(out.get("simulation")),
                          _dict(out.get("platform")).get("workflow_id"), _dict(out.get("platform")).get("strategy_profile_id"))
    _validate_long_short_rotation_contract(out)
    _materialize_runtime_execution_defaults(out)
    _align_simulated_account_with_risk(
        out,
        account_type_explicit=account_type_explicit,
        leverage_limit_explicit=leverage_limit_explicit,
    )
    if "perpetual_execution_config" not in out["simulation"]:
        margin = _dict(_dict(out.get("fill_model")).get("margin"))
        account = _dict(_dict(out.get("simulation")).get("account"))
        margin.setdefault(
            "maintenance_margin_ratio",
            1.0 if account.get("account_type") == "cash" else 0.25,
        )
        out["fill_model"]["margin"] = margin

    allocation_method = str(out["allocation"].get("method") or "").strip().lower()
    if allocation_method not in ALLOCATION_METHOD_IDS:
        raise StrategyRunConfigError(f"Unknown allocation.method: {allocation_method}")
    if allocation_method:
        out["allocation"]["method"] = allocation_method

    platform = out["platform"]
    platform["strategy_mode_id"] = str(platform.get("strategy_mode_id") or "").strip()
    platform["strategy_profile_id"] = str(
        platform.get("strategy_profile_id") or ""
    ).strip()
    platform["strategy_preset_id"] = str(
        platform.get("strategy_preset_id") or ""
    ).strip()
    if platform["strategy_mode_id"] not in STRATEGY_MODE_IDS:
        raise StrategyRunConfigError(
            f"Unknown strategy_mode_id: {platform['strategy_mode_id']}"
        )
    if platform["strategy_profile_id"] not in STRATEGY_PROFILE_IDS:
        raise StrategyRunConfigError(
            f"Unknown strategy_profile_id: {platform['strategy_profile_id']}"
        )
    if platform["strategy_preset_id"] not in STRATEGY_PRESET_IDS:
        raise StrategyRunConfigError(
            f"Unknown strategy_preset_id: {platform['strategy_preset_id']}"
        )
    if (
        platform["workflow_id"] == "walk_forward_analysis"
        and not out["parameter_domains"]
    ):
        raise StrategyRunConfigError("walk_forward_analysis requires parameter_domains")
    symbols = out["universe"].get("symbols")
    if not isinstance(symbols, list) or not [
        item for item in symbols if str(item).strip()
    ]:
        raise StrategyRunConfigError("Strategy Run Config requires universe.symbols")
    out["universe"]["symbols"] = [
        str(item).strip().upper() for item in symbols if str(item).strip()
    ]
    validate_data_calendar_config(
        out["data"],
        out["universe"]["symbols"],
        field_prefix="data",
        error_type=StrategyRunConfigError,
    )
    if "perpetual_execution_config" not in out["simulation"]:
        runtime_cost = _dict(_dict(out.get("fill_model")).get("cost"))
        runtime_cost.setdefault("short_borrow_rate_annual", 0.0)
        runtime_cost.setdefault("borrow_day_count", 252)
        out["fill_model"]["cost"] = runtime_cost
    _validate_strategy_profile(out)
    _validate_position_decision_contract(out)
    _validate_timeline_target_action_contract(out)
    _validate_simultaneous_signal_policy(out)
    try:
        validate_strategy_run_support(out, registry=registry)
    except StrategyBuildingBlockSupportError as exc:
        raise StrategyRunConfigError(str(exc)) from exc
    return out


def _validate_strict_iso_date(value: Any, *, field_path: str, error_type: type[Exception]) -> str:
    if not isinstance(value, str) or not _STRICT_ISO_DATE_RE.fullmatch(value):
        raise error_type(f"{field_path} must be a strict YYYY-MM-DD date string, got {value!r}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise error_type(f"{field_path} is not a valid calendar date: {value!r}") from exc
    if parsed.isoformat() != value:
        raise error_type(f"{field_path} must be a strict YYYY-MM-DD date string, got {value!r}")
    return value


def validate_data_calendar_config(
    data: Mapping[str, Any],
    symbols: Sequence[str],
    *,
    field_prefix: str = "data",
    error_type: type[Exception] = StrategyRunConfigError,
) -> None:
    """Validate optional month-end calendars against the canonical symbol list."""
    known_symbols = set(symbols)
    if "calendar" in data:
        calendar = data["calendar"]
        if not isinstance(calendar, str) or calendar not in _SUPPORTED_EXCHANGE_CALENDAR_ID_SET:
            raise error_type(f"{field_prefix}.calendar unsupported calendar id {calendar!r}")

    if "asset_calendars" in data:
        asset_calendars = data["asset_calendars"]
        if not isinstance(asset_calendars, Mapping):
            raise error_type(f"{field_prefix}.asset_calendars must be an object")
        for raw_symbol, raw_cal in asset_calendars.items():
            if not isinstance(raw_symbol, str) or not raw_symbol.strip():
                raise error_type(
                    f"{field_prefix}.asset_calendars contains an empty symbol key"
                )
            if raw_symbol not in known_symbols:
                raise error_type(
                    f"{field_prefix}.asset_calendars references unknown symbol {raw_symbol!r}"
                )
            if not isinstance(raw_cal, str) or raw_cal not in _SUPPORTED_EXCHANGE_CALENDAR_ID_SET:
                raise error_type(
                    f"{field_prefix}.asset_calendars[{raw_symbol!r}] unsupported calendar id {raw_cal!r}; "
                    f"supported: {', '.join(SUPPORTED_EXCHANGE_CALENDAR_IDS)}"
                )

    if "calendar_overrides" in data:
        overrides = data["calendar_overrides"]
        if not isinstance(overrides, Mapping):
            raise error_type(f"{field_prefix}.calendar_overrides must be an object")
        allowed_override_fields = {"extra_holidays", "extra_trading_days"}
        for raw_key, raw_spec in overrides.items():
            if not isinstance(raw_key, str) or not raw_key.strip():
                raise error_type(
                    f"{field_prefix}.calendar_overrides contains an empty key"
                )
            is_known_cal = raw_key in _SUPPORTED_EXCHANGE_CALENDAR_ID_SET
            is_known_sym = raw_key in known_symbols
            if not is_known_cal and not is_known_sym:
                raise error_type(
                    f"{field_prefix}.calendar_overrides[{raw_key!r}] must be a supported calendar id or declared symbol"
                )
            if not isinstance(raw_spec, Mapping):
                raise error_type(
                    f"{field_prefix}.calendar_overrides[{raw_key!r}] must be an object"
                )
            unknown_keys = sorted(set(raw_spec) - allowed_override_fields)
            if unknown_keys:
                raise error_type(
                    f"{field_prefix}.calendar_overrides[{raw_key!r}] contains unsupported fields: "
                    + ", ".join(unknown_keys)
                )
            seen_holidays: set[str] = set()
            seen_trading: set[str] = set()
            for list_field, target_set in (
                ("extra_holidays", seen_holidays),
                ("extra_trading_days", seen_trading),
            ):
                if list_field not in raw_spec or raw_spec[list_field] is None:
                    continue
                entries = raw_spec[list_field]
                if not isinstance(entries, list):
                    raise error_type(
                        f"{field_prefix}.calendar_overrides[{raw_key!r}].{list_field} must be a list"
                    )
                for idx, entry in enumerate(entries):
                    normalized_date = _validate_strict_iso_date(
                        entry,
                        field_path=f"{field_prefix}.calendar_overrides[{raw_key!r}].{list_field}[{idx}]",
                        error_type=error_type,
                    )
                    target_set.add(normalized_date)
            overlap = sorted(seen_holidays & seen_trading)
            if overlap:
                raise error_type(
                    f"{field_prefix}.calendar_overrides[{raw_key!r}] cannot declare dates in both "
                    f"extra_holidays and extra_trading_days: {', '.join(overlap)}"
                )


def _validate_sealed_bundle_reuse_contract(payload: Any) -> None:
    if not isinstance(payload, Mapping):
        raise StrategyRunConfigError("data.sealed_bundle_reuse must be an object")
    expected = {"source_run_id", "bundle_id", "content_hash"}
    unknown = sorted(set(payload) - expected)
    missing = sorted(expected - set(payload))
    if unknown or missing:
        raise StrategyRunConfigError(
            "data.sealed_bundle_reuse fields are invalid: "
            f"missing={missing}, unknown={unknown}"
        )
    source_run_id = payload.get("source_run_id")
    bundle_id = payload.get("bundle_id")
    content_hash = payload.get("content_hash")
    if not isinstance(source_run_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,80}", source_run_id
    ):
        raise StrategyRunConfigError(
            "data.sealed_bundle_reuse.source_run_id is invalid"
        )
    if not isinstance(bundle_id, str) or not re.fullmatch(
        r"mdbv3-sha256-[0-9a-f]{64}", bundle_id
    ):
        raise StrategyRunConfigError("data.sealed_bundle_reuse.bundle_id is invalid")
    if not isinstance(content_hash, str) or not re.fullmatch(
        r"[0-9a-f]{64}", content_hash
    ):
        raise StrategyRunConfigError("data.sealed_bundle_reuse.content_hash is invalid")


def _validate_timeline_target_action_contract(config: Mapping[str, Any]) -> None:
    """Fail closed on same-bar dependencies and forbidden static targets."""

    fill_model = _dict(config.get("fill_model"))
    if str(fill_model.get("timing") or "").strip().lower() != "timeline":
        return
    actions = list(fill_model.get("actions") or [])
    risk = _dict(config.get("risk"))
    allow_short = bool(risk.get("allow_short", False))

    if not allow_short and _has_negative_target_weights(actions):
        raise StrategyRunConfigError(
            "Negative target weights require risk.allow_short=true.",
            error_code="negative_target_short_forbidden",
        )

    for action in actions:
        if not isinstance(action, Mapping):
            continue
        raw_offset = action.get("offset_bars")
        if isinstance(raw_offset, Mapping):
            continue
        if not isinstance(raw_offset, (str, int, float)):
            continue
        try:
            offset = int(raw_offset)
        except (TypeError, ValueError):
            continue
        if (
            offset == 0
            and not timeline_action_is_pre_session_known(action, config)
            and not timeline_action_has_sealed_pre_session_proof(action, config)
            and not timeline_action_has_deferred_asof_reference_dependency(action, config)
            and not timeline_action_is_sealed_same_session_flatten(action, config)
        ):
            raise StrategyRunConfigError(
                "A data-dependent offset_bars=0 action requires a sealed "
                "pre-session dependency proof.",
                error_code="pre_session_dependency_proof_invalid",
            )


def _validate_simultaneous_signal_policy(config: Mapping[str, Any]) -> None:
    """Validate optional same-bar entry/exit resolution without changing defaults."""

    fill_model = _dict(config.get("fill_model"))
    position_policy = _dict(fill_model.get("position_policy"))
    raw_policy = position_policy.get("simultaneous_signal_policy")
    if raw_policy in (None, ""):
        return
    policy = str(raw_policy).strip().lower()
    if policy not in SIMULTANEOUS_SIGNAL_POLICY_IDS:
        allowed = ", ".join(sorted(SIMULTANEOUS_SIGNAL_POLICY_IDS))
        raise StrategyRunConfigError(
            "fill_model.position_policy.simultaneous_signal_policy must be one of: "
            f"{allowed}",
            error_code="simultaneous_signal_policy_invalid",
        )
    position_policy["simultaneous_signal_policy"] = policy


def _validate_position_decision_contract(config: Mapping[str, Any]) -> None:
    """Keep data, strategy intent, and execution scheduling as separate layers."""

    signals = _dict(config.get("signals"))
    raw_decision = signals.get("position_decision")
    if raw_decision is None:
        return
    if not isinstance(raw_decision, Mapping):
        raise StrategyRunConfigError("signals.position_decision must be an object")

    retired_direct_target_field = "_".join(("target", "weight", "field"))
    legacy_fields = sorted(
        field
        for field in ("entry", "exit", retired_direct_target_field, "target_weight")
        if field in signals
    )
    if legacy_fields:
        raise StrategyRunConfigError(
            "signals.position_decision cannot be combined with legacy direct-target "
            "or entry/exit routes: " + ", ".join(legacy_fields)
        )

    kind = raw_decision.get("kind")
    if kind not in ("long_short_flat", "long_flat"):
        raise StrategyRunConfigError("signals.position_decision.kind is unsupported")
    long_flat = kind == "long_flat"
    expected = {
        "kind": kind,
        "positive": "long",
        "negative": "flat" if long_flat else "short",
        "missing": "no_action",
    }
    known_fields = {"field", "same_target_policy", "zero"} | set(expected)
    unknown = sorted(set(raw_decision) - known_fields)
    missing = sorted(({"field", "zero"} | set(expected)) - set(raw_decision))
    if unknown or missing:
        raise StrategyRunConfigError(
            "signals.position_decision fields are invalid: "
            f"missing={missing}, unknown={unknown}"
        )
    for field, required in expected.items():
        if str(raw_decision.get(field) or "").strip() != required:
            raise StrategyRunConfigError(
                f"signals.position_decision.{field} must be {required}"
            )
    if raw_decision["zero"] not in ("flat", "no_action"):
        raise StrategyRunConfigError(
            "signals.position_decision.zero must be flat or no_action"
        )
    same_target_policy = raw_decision.get("same_target_policy", "reapply_target")
    if same_target_policy not in ("reapply_target", "hold_until_change"):
        raise StrategyRunConfigError(
            "signals.position_decision.same_target_policy must be reapply_target or hold_until_change"
        )
    source_field = str(raw_decision.get("field") or "").strip()
    computed_names = {
        str(item.get("name") or "").strip()
        for item in list(config.get("computed_fields") or [])
        if isinstance(item, Mapping)
    }
    if not source_field or source_field not in computed_names:
        raise StrategyRunConfigError(
            "signals.position_decision.field must reference a computed_fields name"
        )

    allocation = _dict(config.get("allocation"))
    if str(allocation.get("method") or "").strip() != "position_state":
        raise StrategyRunConfigError(
            "signals.position_decision requires allocation.method=position_state"
        )
    required_weights = {
        "long_weight": lambda value: value > 0.0,
        "flat_weight": lambda value: value == 0.0,
    }
    if long_flat:
        if "short_weight" in allocation:
            raise StrategyRunConfigError(
                "long_flat must not declare allocation.short_weight"
            )
    else:
        required_weights["short_weight"] = lambda value: value < 0.0
    for name, predicate in required_weights.items():
        raw_value = allocation.get(name)
        if not isinstance(raw_value, (int, float)) or isinstance(raw_value, bool):
            raise StrategyRunConfigError(
                f"allocation.{name} must be numeric for position_decision"
            )
        try:
            value = float(raw_value)
        except (TypeError, ValueError) as exc:
            raise StrategyRunConfigError(
                f"allocation.{name} must be numeric for position_decision"
            ) from exc
        if not math.isfinite(value) or not predicate(value):
            raise StrategyRunConfigError(
                f"allocation.{name} has an invalid long/short/flat value"
            )
    if not long_flat and not bool(_dict(config.get("risk")).get("allow_short", False)):
        raise StrategyRunConfigError(
            "position_decision with a negative short_weight requires "
            "risk.allow_short=true",
            error_code="negative_target_short_forbidden",
        )

    actions = list(_dict(config.get("fill_model")).get("actions") or [])
    same_session_actions = [
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "open",
            "action": "apply_position_decision",
        },
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "close",
            "action": "flatten",
        },
    ]
    next_open_actions = [
        {
            "signal": "position_decision",
            "offset_bars": 1,
            "price": "open",
            "action": "apply_position_decision",
        }
    ]
    preopen_actions = [same_session_actions[0]]
    preopen_persistent = actions == preopen_actions and (
        timeline_action_has_sealed_pre_session_proof(actions[0], config)
        or timeline_action_has_deferred_asof_reference_dependency(actions[0], config)
    )
    if actions not in (same_session_actions, next_open_actions) and not preopen_persistent:
        raise StrategyRunConfigError(
            "position_decision requires either same-session open/close actions "
            "or one next-open apply_position_decision action"
        )
    if same_target_policy == "hold_until_change" and actions != next_open_actions and not preopen_persistent:
        raise StrategyRunConfigError(
            "signals.position_decision.same_target_policy=hold_until_change requires next-open actions"
        )
    capability = _dict(_dict(config.get("simulation")).get("cash_quantity_capability"))
    if (
        capability
        and capability.get("schema_version") != "cash_quantity_execution.v5"
        and (
            capability.get("schema_version") != "cash_quantity_execution.v3"
            or not long_flat
            or same_target_policy != "hold_until_change"
            or actions != next_open_actions
            or allocation.get("long_weight") != 1
        )
    ):
        raise StrategyRunConfigError(
            "cash position_decision requires v3 long_flat, hold_until_change, next-open and long_weight=1"
        )


def _validate_data_time_contract(data: Mapping[str, Any]) -> None:
    legacy_fields = sorted((set(data) & LEGACY_DATA_TIME_FIELDS) - {"calendar"})
    if legacy_fields:
        raise StrategyRunConfigError(
            "data.bar_time is the only time contract; legacy time fields are not "
            "supported: " + ", ".join(legacy_fields)
        )
    for section_name in ("benchmark", "market_data"):
        section = data.get(section_name)
        if not isinstance(section, Mapping):
            continue
        nested_legacy_fields = sorted(set(section) & LEGACY_DATA_TIME_FIELDS)
        if nested_legacy_fields:
            raise StrategyRunConfigError(
                f"data.{section_name} must use the bound execution stream; legacy "
                "time fields are not supported: " + ", ".join(nested_legacy_fields)
            )

    bar_time = data.get("bar_time")
    if not isinstance(bar_time, Mapping) or not bar_time:
        raise StrategyRunConfigError("Strategy Run Config requires data.bar_time")
    try:
        validate_bar_time_contract(bar_time)
    except ValueError as exc:
        raise StrategyRunConfigError(f"Invalid data.bar_time: {exc}") from exc

    binding = data.get("stream_binding")
    if not isinstance(binding, Mapping):
        raise StrategyRunConfigError("Strategy Run Config requires data.stream_binding")
    expected_fields = {"execution_stream_id", "decision_stream_id"}
    missing_fields = sorted(expected_fields - set(binding))
    unknown_fields = sorted(set(binding) - expected_fields)
    if missing_fields or unknown_fields:
        raise StrategyRunConfigError(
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
        raise StrategyRunConfigError(
            "data.stream_binding.execution_stream_id must reference the declared "
            "execution stream"
        )
    decision_stream = streams.get(decision_stream_id)
    if decision_stream is None:
        raise StrategyRunConfigError(
            "data.stream_binding.decision_stream_id must reference a declared stream"
        )
    if (
        decision_stream_id != execution_stream_id
        and decision_stream.get("role") != "decision"
    ):
        raise StrategyRunConfigError(
            "data.stream_binding.decision_stream_id must reference a decision stream "
            "or the execution stream"
        )
    _validate_external_feature_time_contract(data)


def _validate_external_feature_time_contract(data: Mapping[str, Any]) -> None:
    """Require every external feature to carry explicit availability evidence.

    A reference value is not executable merely because it has a timestamp.  The
    strategy config must say when that value became usable; otherwise a later
    loader could accidentally treat a future close as known at the destination
    open.  The detailed schema is enforced by the runtime contract, while this
    early check gives the user a deterministic configuration error.
    """

    raw_features = data.get("external_features")
    if raw_features is None:
        return
    if not isinstance(raw_features, list):
        raise StrategyRunConfigError("data.external_features must be a list")
    session_model = _dict(_dict(data.get("bar_time")).get("session_model"))
    try:
        validate_calendar_window_start(
            data.get("start_date"),
            session_model.get("calendar_id"),
            field="data.start_date",
        )
    except ValueError as exc:
        raise StrategyRunConfigError(str(exc)) from exc
    for index, feature in enumerate(raw_features):
        if not isinstance(feature, Mapping):
            raise StrategyRunConfigError(
                f"data.external_features[{index}] must be an object"
            )
        schema_version = str(feature.get("schema_version") or "").strip()
        if schema_version != "external_feature_time.v1":
            raise StrategyRunConfigError(
                f"data.external_features[{index}] requires schema_version "
                "external_feature_time.v1 before available_time can be trusted"
            )
        availability = feature.get("availability")
        if not isinstance(availability, Mapping):
            raise StrategyRunConfigError(
                f"data.external_features[{index}] requires explicit "
                "available_time semantics"
            )
        try:
            parse_external_feature_max_age_ns(availability.get("max_age"))
        except ValueError as exc:
            raise StrategyRunConfigError(str(exc)) from exc
        if availability.get("event_time_field") != "event_timestamp":
            raise StrategyRunConfigError(
                f"data.external_features[{index}].availability.event_time_field "
                "must be event_timestamp"
            )
        if availability.get("available_time_field") != "available_timestamp":
            raise StrategyRunConfigError(
                f"data.external_features[{index}].availability.available_time_field "
                "must be available_timestamp"
            )
        source = feature.get("source")
        if isinstance(source, Mapping) and source.get("kind") == "provider_bars":
            window = source.get("window")
            if isinstance(window, Mapping):
                try:
                    validate_calendar_window_start(
                        window.get("start"),
                        feature.get("calendar_id"),
                        field=f"data.external_features[{index}].source.window.start",
                    )
                except ValueError as exc:
                    raise StrategyRunConfigError(str(exc)) from exc


def validate_computed_field_evaluation_domains(
    computed_fields: Any,
    external_features: Any,
    *,
    section: str = "computed_fields",
) -> None:
    """Fail closed when one computed-field dependency crosses evaluation domains."""

    fields = list(computed_fields or [])
    if not all(isinstance(field, Mapping) for field in fields):
        raise StrategyRunConfigError(f"{section} entries must be objects")

    features = list(external_features or [])
    if not all(isinstance(feature, Mapping) for feature in features):
        raise StrategyRunConfigError("data.external_features entries must be objects")
    feature_ids = [str(feature.get("feature_id") or "").strip() for feature in features]
    if any(not feature_id for feature_id in feature_ids):
        raise StrategyRunConfigError(
            "data.external_features[].feature_id must not be empty"
        )
    if len(feature_ids) != len(set(feature_ids)):
        raise StrategyRunConfigError(
            "data.external_features[].feature_id must be unique"
        )
    declared_features = set(feature_ids)

    field_names: list[str] = []
    field_domains: dict[str, tuple[str, str] | None] = {}
    for index, raw_field in enumerate(fields):
        field = dict(raw_field)
        name = str(field.get("name") or "").strip()
        if not name:
            raise StrategyRunConfigError(f"{section}[{index}].name must not be empty")
        if name in field_domains:
            raise StrategyRunConfigError(f"{section}[].name must be unique: {name}")
        field_names.append(name)

        raw_domain = field.get("evaluation_domain")
        if raw_domain is None:
            field_domains[name] = None
            continue
        if not isinstance(raw_domain, Mapping):
            raise StrategyRunConfigError(
                f"{section}[{index}].evaluation_domain must be an object"
            )
        expected_keys = {"kind", "feature_id"}
        missing = sorted(expected_keys - set(raw_domain))
        unknown = sorted(set(raw_domain) - expected_keys)
        if missing or unknown:
            raise StrategyRunConfigError(
                f"{section}[{index}].evaluation_domain fields are invalid: "
                f"missing={missing}, unknown={unknown}"
            )
        kind = str(raw_domain.get("kind") or "").strip()
        feature_id = str(raw_domain.get("feature_id") or "").strip()
        if kind != "reference_stream":
            raise StrategyRunConfigError(
                f"{section}[{index}].evaluation_domain.kind must be reference_stream"
            )
        if feature_id not in declared_features:
            raise StrategyRunConfigError(
                f"{section}[{index}].evaluation_domain.feature_id must reference "
                f"one declared external feature: {feature_id}"
            )
        field_domains[name] = (kind, feature_id)

    computed_names = set(field_names)
    for index, raw_field in enumerate(fields):
        field = dict(raw_field)
        name = field_names[index]
        field_domain = field_domains[name]
        for source_key in COMPUTED_FIELD_SOURCE_KEYS:
            source_name = field.get(source_key)
            if not isinstance(source_name, str) or not source_name.strip():
                continue
            source_name = source_name.strip()
            if source_name in computed_names:
                source_domain = field_domains[source_name]
            elif source_name in declared_features:
                source_domain = ("reference_stream", source_name)
            else:
                source_domain = None

            if source_domain is not None and field_domain is None:
                raise StrategyRunConfigError(
                    f"{section}[{index}] {source_key}={source_name!r} is reference-domain; "
                    "every derived chain field requires the same evaluation_domain"
                )
            if field_domain is not None and source_domain != field_domain:
                actual = (
                    "execution_stream"
                    if source_domain is None
                    else f"reference_stream:{source_domain[1]}"
                )
                raise StrategyRunConfigError(
                    f"{section}[{index}] {source_key}={source_name!r} crosses "
                    f"evaluation_domain: expected reference_stream:{field_domain[1]}, "
                    f"got {actual}"
                )


def _materialize_simulation(raw_simulation: Any) -> Dict[str, Any]:
    simulation = deepcopy(_dict(raw_simulation))
    legacy_actions = False
    capability = simulation.get("cash_quantity_capability")
    if isinstance(capability, dict):
        legacy = capability.pop("stock_basis_action_policy", None)
        if legacy is not None:
            if (
                "stock_price_basis_policy" in capability
                or "corporate_actions" in capability
                or legacy.get("dividend_policy") != "ex_date_receivable_not_spendable"
            ):
                raise StrategyRunConfigError("conflicting legacy stock policy")
            price = dict(legacy)
            price.pop("dividend_policy")
            capability["stock_price_basis_policy"] = price
            capability["corporate_actions"] = {
                "mode": "source_required",
                "source": "same_provider",
            }
        if "quantity_increment" not in capability:
            from backtester.StockPriceBasisConfig_backtester import stock_whole_share_atoms

            one_share = stock_whole_share_atoms(capability)
            if one_share is not None:
                capability["quantity_increment"] = one_share
        actions = capability.get("corporate_actions")
        if actions is not None and actions.get("schema_version") not in {
            "corporate_action_policy.v2",
            "corporate_action_policy.v3",
        }:
            if actions not in (
                {"mode": "disabled"},
                {"mode": "source_required", "source": "same_provider"},
            ):
                raise StrategyRunConfigError("invalid legacy corporate_actions")
            legacy_actions = actions["mode"] == "source_required"
            if "stock_price_basis_policy" in capability:
                capability["corporate_actions"] = {
                    "schema_version": "corporate_action_policy.v2",
                    "event_clock_policy": "ex_date_open_assumed",
                    "dividends": {"mode": "source_required", "source": "same_provider"}
                    if legacy_actions
                    else {"mode": "not_modeled"},
                    "splits": {"mode": "verified_none", "source": "same_provider"},
                }
        elif actions is not None:
            if (
                set(actions)
                != {"schema_version", "event_clock_policy", "dividends", "splits"}
                or actions["event_clock_policy"] != "ex_date_open_assumed"
            ):
                raise StrategyRunConfigError("invalid corporate_action_policy.v2")
            if actions["dividends"] not in (
                {"mode": "not_modeled"},
                {"mode": "source_required", "source": "same_provider"},
            ):
                raise StrategyRunConfigError("invalid dividends policy")
            allowed_splits = (
                (
                    {
                        "mode": "source_required",
                        "source": "same_provider",
                        "fractional_share_policy": "simulated_cash_in_lieu_at_effective_open",
                    },
                )
                if actions["schema_version"] == "corporate_action_policy.v3"
                else (
                    {"mode": "verified_none", "source": "same_provider"},
                    {"mode": "source_required", "source": "same_provider"},
                )
            )
            if actions["splits"] not in allowed_splits:
                raise StrategyRunConfigError("invalid splits policy")
    unknown_sections = sorted(
        set(simulation)
        - {
            "account",
            "venue",
            "clock",
            "cash_quantity_capability",
            "instrument_terms",
            "perpetual_execution_config",
        }
    )
    if unknown_sections:
        raise StrategyRunConfigError(
            "Unknown simulation fields: " + ", ".join(unknown_sections)
        )

    perpetual_native = "perpetual_execution_config" in simulation
    cash_native = "cash_quantity_capability" in simulation
    account = {
        "base_currency": "USD",
        "balance_mode": "cash" if cash_native or perpetual_native else "normalized_equity",
        "starting_balance": 1000000.0,
        "position_mode": "netting",
        "account_type": "usdt_perpetual" if perpetual_native else "cash",
        "leverage_limit": 1.0,
        **_dict(simulation.get("account")),
    }
    venue = {
        "venue_id": "SIM",
        "oms_type": "netting",
        "book_type": "bar",
        "routing": "simulated",
        "settlement_days": 0,
        **_dict(simulation.get("venue")),
    }
    clock = {
        "mode": "historical_event_time",
        "event_ordering": "event_time_then_sequence",
        "tie_breaker": "source_then_sequence",
        **_dict(simulation.get("clock")),
    }
    actions = _dict(
        _dict(simulation.get("cash_quantity_capability")).get("corporate_actions")
    )
    from backtester.StockPriceBasisConfig_backtester import (
        dividends_required as any_required_dividends,
    )

    required_dividends = any_required_dividends(
        _dict(simulation.get("cash_quantity_capability"))
    )
    if legacy_actions and "dividend_settlement_policy" not in account:
        account["dividend_settlement_policy"] = {
            "schema_version": "dividend_settlement_policy.v2",
            "kind": "simulated_after_ex_date",
            "delay_calendar_days": 30,
        }
        account["dividend_settlement_provenance"] = "legacy_default_materialized"
    policy = account.get("dividend_settlement_policy")
    if (
        policy is not None
        and policy.get("schema_version") == "simulated_dividend_settlement.v1"
    ):
        legacy_constants = {
            "schema_version": "simulated_dividend_settlement.v1",
            "kind": "ex_date_calendar_delay",
            "session_rule": "first_available_session_open_on_or_after_due",
            "settlement_source": "simulation_policy_not_provider_payment",
        }
        if set(policy) != {*legacy_constants, "delay_calendar_days"} or any(
            policy.get(key) != value for key, value in legacy_constants.items()
        ):
            raise StrategyRunConfigError(
                "invalid explicit legacy dividend settlement policy"
            )
        if not legacy_actions:
            raise StrategyRunConfigError(
                "legacy settlement conflicts with new corporate policy"
            )
        account["dividend_settlement_policy"] = policy = {
            "schema_version": "dividend_settlement_policy.v2",
            "kind": "simulated_after_ex_date",
            "delay_calendar_days": policy["delay_calendar_days"],
        }
        account["dividend_settlement_provenance"] = "legacy_explicit_converted"
    if required_dividends and policy is None:
        raise StrategyRunConfigError(
            "source_required dividends require explicit settlement policy"
        )
    if not required_dividends and policy is not None:
        raise StrategyRunConfigError("not_modeled dividends cannot settle")
    if policy is not None:
        only = policy == {
            "schema_version": "dividend_settlement_policy.v2",
            "kind": "receivable_only",
        }
        delayed = (
            set(policy) == {"schema_version", "kind", "delay_calendar_days"}
            and policy.get("schema_version") == "dividend_settlement_policy.v2"
            and policy.get("kind") == "simulated_after_ex_date"
            and type(policy.get("delay_calendar_days")) is int
            and 1 <= policy["delay_calendar_days"] <= 3660
        )
        if (
            account.get("account_type") != "cash"
            and not (
                account.get("account_type") == "margin"
                and _dict(simulation.get("cash_quantity_capability")).get(
                    "schema_version"
                )
                == "cash_quantity_execution.v5"
            )
        ) or not (only or delayed):
            raise StrategyRunConfigError("invalid dividend_settlement_policy.v2")
    if policy is not None:
        account.setdefault("dividend_settlement_provenance", "explicit")
    reinvestment = account.setdefault(
        "dividend_reinvestment_policy",
        {"schema_version": "dividend_reinvestment_policy.v1", "mode": "none"},
    )
    if (
        not isinstance(reinvestment, dict)
        or set(reinvestment) != {"schema_version", "mode"}
        or reinvestment.get("schema_version") != "dividend_reinvestment_policy.v1"
        or reinvestment.get("mode") not in {"none", "simulated_same_asset"}
    ):
        raise StrategyRunConfigError("invalid dividend_reinvestment_policy.v1")
    if reinvestment["mode"] == "simulated_same_asset" and (
        not required_dividends
        or account.get("account_type") != "cash"
        or not policy
        or policy.get("kind") != "simulated_after_ex_date"
    ):
        raise StrategyRunConfigError(
            "simulated_same_asset requires cash source_required dividends and simulated_after_ex_date settlement"
        )
    _reject_unknown_fields(
        account,
        {
            "base_currency",
            "balance_mode",
            "starting_balance",
            "position_mode",
            "account_type",
            "leverage_limit",
            "dividend_settlement_policy",
            "dividend_reinvestment_policy",
            "dividend_settlement_provenance",
            "idle_cash_interest_policy",
        },
        section="simulation.account",
    )
    _reject_unknown_fields(
        venue,
        {"venue_id", "oms_type", "book_type", "routing", "settlement_days"},
        section="simulation.venue",
    )
    _reject_unknown_fields(
        clock,
        {"mode", "event_ordering", "tie_breaker"},
        section="simulation.clock",
    )

    account["base_currency"] = str(account["base_currency"]).strip().upper()
    account["balance_mode"] = str(account["balance_mode"]).strip().lower()
    account["position_mode"] = str(account["position_mode"]).strip().lower()
    account["account_type"] = str(account["account_type"]).strip().lower()
    try:
        account["starting_balance"] = float(account["starting_balance"])
        account["leverage_limit"] = float(account["leverage_limit"])
        venue["settlement_days"] = int(venue["settlement_days"])
    except (TypeError, ValueError) as exc:
        raise StrategyRunConfigError(
            "Simulation numeric fields must be valid numbers"
        ) from exc
    venue["venue_id"] = str(venue["venue_id"]).strip()
    venue["oms_type"] = str(venue["oms_type"]).strip().lower()
    venue["book_type"] = str(venue["book_type"]).strip().lower()
    venue["routing"] = str(venue["routing"]).strip().lower()
    clock = {key: str(value).strip().lower() for key, value in clock.items()}

    if not re.fullmatch(r"[A-Z]{3,12}", account["base_currency"]):
        raise StrategyRunConfigError(
            "simulation.account.base_currency must be a 3 to 12 letter currency identifier"
        )
    if account["balance_mode"] not in {"normalized_equity", "cash"}:
        raise StrategyRunConfigError("Unknown simulation.account.balance_mode")
    if account["position_mode"] not in {"netting", "hedging"}:
        raise StrategyRunConfigError("Unknown simulation.account.position_mode")
    if account["account_type"] not in {"cash", "margin", "usdt_perpetual"}:
        raise StrategyRunConfigError("Unknown simulation.account.account_type")
    if (
        not math.isfinite(account["starting_balance"])
        or account["starting_balance"] <= 0
    ):
        raise StrategyRunConfigError(
            "simulation.account.starting_balance must be positive"
        )
    if not math.isfinite(account["leverage_limit"]) or account["leverage_limit"] < 1:
        raise StrategyRunConfigError(
            "simulation.account.leverage_limit must be at least 1"
        )
    if account["account_type"] == "cash" and account["leverage_limit"] != 1:
        raise StrategyRunConfigError("cash accounts require leverage_limit=1")
    if venue["oms_type"] not in {"netting", "hedging"}:
        raise StrategyRunConfigError("Unknown simulation.venue.oms_type")
    if account["position_mode"] != venue["oms_type"]:
        raise StrategyRunConfigError(
            "simulation.account.position_mode must match venue.oms_type"
        )
    if venue["book_type"] not in {"bar", "l1_mbp", "l2_mbp", "l3_mbo"}:
        raise StrategyRunConfigError("Unknown simulation.venue.book_type")
    if venue["routing"] != "simulated":
        raise StrategyRunConfigError("simulation.venue.routing must be simulated")
    if not venue["venue_id"] or venue["settlement_days"] < 0:
        raise StrategyRunConfigError("simulation.venue fields are invalid")
    if clock != {
        "mode": "historical_event_time",
        "event_ordering": "event_time_then_sequence",
        "tie_breaker": "source_then_sequence",
    }:
        raise StrategyRunConfigError("Unknown simulation.clock semantics")
    materialized = {"account": account, "venue": venue, "clock": clock}
    if "perpetual_execution_config" in simulation:
        materialized["perpetual_execution_config"] = deepcopy(
            simulation["perpetual_execution_config"]
        )
    if "cash_quantity_capability" in simulation:
        capability = simulation["cash_quantity_capability"]
        if not isinstance(capability, Mapping):
            raise StrategyRunConfigError(
                "simulation.cash_quantity_capability must be an object"
            )
        materialized["cash_quantity_capability"] = deepcopy(dict(capability))
    if "instrument_terms" in simulation:
        terms = simulation["instrument_terms"]
        if not isinstance(terms, list) or any(
            not isinstance(item, Mapping) for item in terms
        ):
            raise StrategyRunConfigError(
                "simulation.instrument_terms must be an array of objects"
            )
        materialized["instrument_terms"] = deepcopy(terms)
    return materialized


def _align_simulated_account_with_risk(
    config: Dict[str, Any],
    *,
    account_type_explicit: bool,
    leverage_limit_explicit: bool,
) -> None:
    risk = _dict(config.get("risk"))
    simulation = _dict(config.get("simulation"))
    account = _dict(simulation.get("account"))
    required_leverage = max(1.0, float(risk.get("max_gross_exposure") or 1.0))
    requires_margin = bool(risk.get("allow_short", False)) or required_leverage > 1.0

    if requires_margin and not account_type_explicit:
        account["account_type"] = "margin"
    if requires_margin and not leverage_limit_explicit:
        account["leverage_limit"] = required_leverage
    if "perpetual_execution_config" in simulation:
        # Preserve authoring defaults. The compiled model binds account and leverage in Rust.
        simulation["account"] = account
        config["simulation"] = simulation
        return
    if requires_margin and account.get("account_type") not in {
        "margin",
        "usdt_perpetual",
    }:
        raise StrategyRunConfigError(
            "Short or leveraged strategies require simulation.account.account_type=margin"
        )
    if float(account.get("leverage_limit") or 1.0) + 1e-12 < required_leverage:
        raise StrategyRunConfigError(
            "simulation.account.leverage_limit is below risk.max_gross_exposure"
        )
    simulation["account"] = account
    config["simulation"] = simulation


def _reject_unknown_fields(
    payload: Mapping[str, Any],
    allowed: set[str],
    *,
    section: str,
) -> None:
    unknown = sorted(set(payload) - allowed)
    if unknown:
        raise StrategyRunConfigError(f"Unknown {section} fields: " + ", ".join(unknown))


def _validate_strategy_profile(config: Mapping[str, Any]) -> None:
    platform = _dict(config.get("platform"))
    profile_id = str(platform.get("strategy_profile_id") or "").strip()
    if not profile_id:
        return
    mode_id = str(platform.get("strategy_mode_id") or "").strip()
    universe = _dict(config.get("universe"))
    symbols = [
        str(item).strip().upper()
        for item in list(universe.get("symbols") or [])
        if str(item).strip()
    ]
    fill_model = _dict(config.get("fill_model"))
    risk = _dict(config.get("risk"))
    if profile_id == "selection_timing_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "selection_timing_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        selection = _dict(config.get("selection"))
        signals = _dict(config.get("signals"))
        allocation = _dict(config.get("allocation"))
        if not selection and not (
            signals.get("entry")
            or signals.get("exit")
            or signals.get("position_decision")
        ):
            raise StrategyRunConfigError(
                "selection_timing_portfolio requires selection{}, entry/exit signals, "
                "or one position_decision block"
            )
        if not allocation:
            raise StrategyRunConfigError(
                "selection_timing_portfolio requires allocation{} to describe position sizing"
            )
        has_long_short_count = (
            _positive_int(selection.get("long_top_n")) is not None
            and _positive_int(selection.get("short_bottom_n")) is not None
        )
        if (
            selection
            and selection.get("top_n") in (None, "")
            and not has_long_short_count
            and risk.get("max_positions") in (None, "")
        ):
            raise StrategyRunConfigError(
                "selection_timing_portfolio requires selection.top_n or risk.max_positions as the holdings cap"
            )
        return
    if profile_id == "rotation_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "rotation_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        selection = _dict(config.get("selection"))
        allocation = _dict(config.get("allocation"))
        if not selection:
            raise StrategyRunConfigError(
                "rotation_portfolio requires selection{} to describe rank-and-pick logic"
            )
        if not allocation:
            raise StrategyRunConfigError(
                "rotation_portfolio requires allocation{} to describe sizing"
            )
        return
    if profile_id == "allocation_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "allocation_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        allocation = _dict(config.get("allocation"))
        if not allocation:
            raise StrategyRunConfigError(
                "allocation_portfolio requires allocation{} to describe target weights"
            )
        return
    if profile_id == "calendar_event_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "calendar_event_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        allocation = _dict(config.get("allocation"))
        fill_model = _dict(config.get("fill_model"))
        has_calendar_overlay = (
            str(allocation.get("method") or "").strip().lower()
            == "calendar_event_overlay"
        )
        has_timeline = str(fill_model.get("timing") or "").strip().lower() == "timeline"
        if not has_calendar_overlay and not has_timeline:
            raise StrategyRunConfigError(
                "calendar_event_portfolio requires allocation.method=calendar_event_overlay or fill_model.timing=timeline"
            )
        return
    if profile_id == "pair_spread_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "pair_spread_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        if len(symbols) != 2:
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires exactly 2 universe symbols"
            )
        if str(fill_model.get("timing") or "").strip().lower() != "timeline":
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires fill_model.timing=timeline"
            )
        if str(_dict(config.get("allocation")).get("method") or "").strip() != (
            "fixed_weights"
        ):
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires allocation.method=fixed_weights"
            )
        actions = list(fill_model.get("actions") or [])
        if not actions:
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires timeline actions for long/short leg control"
            )
        has_short_leg = _has_negative_target_weights(actions)
        long_short_mode = str(risk.get("long_short") or "").strip().lower()
        if not has_short_leg:
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires at least one negative target weight in timeline actions"
            )
        if not bool(risk.get("allow_short", False)) and long_short_mode not in {
            "long_short",
            "market_neutral",
        }:
            raise StrategyRunConfigError(
                "pair_spread_portfolio requires risk.allow_short=true or risk.long_short=long_short/market_neutral"
            )
        return
    if profile_id == "multi_leg_event_portfolio":
        if mode_id != "multi_asset_portfolio":
            raise StrategyRunConfigError(
                "multi_leg_event_portfolio must stay under strategy_mode_id=multi_asset_portfolio"
            )
        if len(symbols) < 2:
            raise StrategyRunConfigError(
                "multi_leg_event_portfolio requires at least 2 universe symbols"
            )
        if str(fill_model.get("timing") or "").strip().lower() != "timeline":
            raise StrategyRunConfigError(
                "multi_leg_event_portfolio requires fill_model.timing=timeline"
            )
        if str(_dict(config.get("allocation")).get("method") or "").strip() != (
            "calendar_event_overlay"
        ):
            raise StrategyRunConfigError(
                "multi_leg_event_portfolio requires "
                "allocation.method=calendar_event_overlay"
            )
        if not list(fill_model.get("actions") or []):
            raise StrategyRunConfigError(
                "multi_leg_event_portfolio requires non-empty fill_model.actions[]"
            )


def validate_event_window(decision, fill_model, symbols, external_features, simulation, workflow, profile):
    rebalance = _dict(decision.get("rebalance"))
    if "event_window" not in rebalance:
        if profile == "calendar_event_portfolio" and _dict(decision.get("allocation")).get("method") == "calendar_event_overlay":
            raise StrategyRunConfigError("rebalance.event_window is required for this profile and allocation.method")
        return
    from jsonschema import Draft202012Validator

    capability = simulation.get("cash_quantity_capability")
    if (capability is not None and _dict(capability).get("schema_version") != "cash_quantity_execution.v4"
            or "perpetual_execution_spec" in simulation or "perpetual_execution_config" in simulation):
        raise StrategyRunConfigError("simulation account cannot execute long-only event_window targets")
    if profile != "calendar_event_portfolio":
        raise StrategyRunConfigError("strategy_profile_id must be calendar_event_portfolio for event_window")
    if workflow != "single_backtest":
        raise StrategyRunConfigError("workflow must be single_backtest for event_window")
    rule = rebalance["event_window"]
    schema_path = Path(__file__).parent / "contracts/strategy/strategy-run.schema.json"
    definitions = json.loads(schema_path.read_text(encoding="utf-8"))["$defs"]
    validator = Draft202012Validator({"$defs": definitions, "$ref": "#/$defs/eventWindow"})
    issue = next(validator.iter_errors(rule), None)
    if issue:
        raise StrategyRunConfigError(f"rebalance.event_window{issue.json_path[1:]}: {issue.message}")
    if (rule["exit_anchor"] == "announced_end") != ("announcements" in rule):
        raise StrategyRunConfigError("announced_end requires an announcement history")
    if _dict(decision.get("allocation")).get("method") != "calendar_event_overlay":
        raise StrategyRunConfigError("allocation.method must be calendar_event_overlay for event_window")
    if not _dict(rebalance.get("trigger")).get("op"):
        raise StrategyRunConfigError("rebalance.trigger.op required for event_window")
    actions = fill_model.get("actions")
    if not isinstance(actions, list) or len(actions) != 2:
        raise StrategyRunConfigError("fill_model.actions requires exactly one entry and exit")
    seen = set()
    for index, action in enumerate(actions):
        path = f"fill_model.actions[{index}]"
        name = _dict(action).get("signal")
        if name not in ("entry", "exit") or name in seen:
            raise StrategyRunConfigError(f"{path}.signal must uniquely identify entry or exit")
        seen.add(name)
        expected = "set_target_weights" if name == "entry" else "flatten"
        if action.get("action") != expected or "weights" in action:
            raise StrategyRunConfigError(f"{path}.action requires {expected} with event_window target")
        if action.get("price") not in ("open", "close"):
            raise StrategyRunConfigError(f"{path}.price must be open or close")
        offset = action.get("offset_bars")
        zero = name == "exit" and rule["exit_anchor"] in ("month_end", "announced_end")
        if type(offset) is not int or (offset != 0 if zero else offset < 1):
            raise StrategyRunConfigError(f"{path}.offset_bars inconsistent with event_window anchor")

    target = rule["target"]
    for name in ("weights", "weights_if_true", "weights_if_false"):
        if name not in target:
            continue
        weights = target[name]
        if not weights or set(weights).difference(symbols):
            raise StrategyRunConfigError(f"rebalance.event_window.target.{name} requires known universe symbols")
        if sum(Decimal(str(v)) for v in weights.values()) > 1:
            raise StrategyRunConfigError(f"rebalance.event_window.target.{name} exceeds 100%")

    external = {item["feature_id"] for item in external_features}
    fields = {item["name"] for item in decision.get("computed_fields", [])}
    reference = external | {item["name"] for item in decision.get("computed_fields", [])
                            if _dict(item.get("evaluation_domain")).get("kind") == "reference_stream"}
    pending = [target["when"]] if "when" in target else []
    while pending:
        node = pending.pop()
        if "compare" not in node:
            pending.extend(node.get("all", node.get("any", [])))
            continue
        for operand in (node["left"], node["right"]):
            if "field" not in operand:
                continue
            field, symbol = operand["field"], operand.get("symbol")
            if field not in fields | external | {"open", "high", "low", "close", "volume"}:
                raise StrategyRunConfigError(f"rebalance.event_window.target.when references unknown field {field}")
            if symbol is not None and symbol not in symbols:
                raise StrategyRunConfigError(f"rebalance.event_window.target.when references unknown symbol {symbol}")
            if symbol is None and len(symbols) > 1 and field not in reference:
                raise StrategyRunConfigError(f"rebalance.event_window.target.when requires symbol for {field}")


def _validate_official_schedule(trigger):
    op = trigger.get("op")
    if op == "calendar.month_nth_trading_day":
        ordinal = trigger.get("ordinal")
        if set(trigger) != {"op", "ordinal"} or type(ordinal) is not int or not 1 <= ordinal <= 2**32 - 1:
            raise StrategyRunConfigError("calendar.month_nth_trading_day requires a positive u32 ordinal")
    if op == "calendar.weekday":
        if set(trigger) - {"op", "weekday", "window"} or trigger.get("weekday") not in (
            "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"
        ):
            raise StrategyRunConfigError("calendar.weekday requires the weekday name")
        if "window" in trigger:
            window = trigger["window"]
            if not isinstance(window, dict) or set(window) - {"offset_days", "same_week", "same_month"}:
                raise StrategyRunConfigError("invalid calendar.weekday window")
            offsets = window.get("offset_days")
            if not isinstance(offsets, list) or not offsets or any(
                type(n) is not int or not -(2**31) <= n < 2**31 for n in offsets
            ) or any(type(window[k]) is not bool for k in ("same_week", "same_month") if k in window):
                raise StrategyRunConfigError("window requires integer offset_days and boolean boundaries")


def validate_rank_and_rebalance_parameters(selection, rebalance, method, simulation, computed_fields=()):
    _validate_official_schedule(_dict(rebalance.get("trigger")))
    for field in computed_fields:
        if not isinstance(field, Mapping):
            raise StrategyRunConfigError("computed field must be an object")
        if "smoothing" in field and (
            field.get("op") != "indicator.rsi" or field["smoothing"] not in ("simple", "wilder")
        ):
            raise StrategyRunConfigError("indicator.rsi smoothing requires simple or wilder")
        if field.get("op") == "return.period_to_date" and (
            field.get("period") not in ("month", "quarter", "year") or field.get("source") != "close"
        ):
            raise StrategyRunConfigError("return.period_to_date requires close and month, quarter or year")
    has_sizing = any(k in selection for k in ("top_pct", "long_top_pct", "short_bottom_pct", "rounding"))
    has_adjustment = any(k in rebalance for k in ("adjustment_fraction", "initial_entry"))
    if not (has_sizing or has_adjustment):
        return
    capability = _dict(simulation.get("cash_quantity_capability"))
    if "perpetual_execution_spec" in simulation or (
        capability and capability.get("schema_version") not in {"cash_quantity_execution.v4", "cash_quantity_execution.v5"}
    ):
        raise StrategyRunConfigError("rank and adjustment policies require weight, cash portfolio or stock margin")
    _validate_percent_selection(selection, method)
    if {"adjustment_fraction", "initial_entry"}.intersection(rebalance):
        if method not in {"fixed_weights", "equal_weight", "equal_weight_long_short"}:
            raise StrategyRunConfigError("partial rebalance requires fixed allocation or daily rank")
        alpha = rebalance.get("adjustment_fraction", 1)
        if type(alpha) not in (float, int) or not 0 < alpha <= 1:
            raise StrategyRunConfigError("adjustment_fraction must be a number in (0, 1]")
        if rebalance.get("initial_entry", "full") not in ("full", "partial"):
            raise StrategyRunConfigError("initial_entry must be full or partial")


def _validate_percent_selection(selection, method):
    percent_keys = {"top_pct", "long_top_pct", "short_bottom_pct"}
    active = percent_keys.intersection(selection)
    if not active and "rounding" not in selection:
        return False
    signed = method == "equal_weight_long_short"
    allowed = {"long_top_pct", "short_bottom_pct"} if signed else {"top_pct"}
    if not active or active - allowed or method not in {"equal_weight", "equal_weight_long_short"}:
        raise StrategyRunConfigError("percentage selection requires the matching equal-weight allocation")
    for key in active:
        value = selection[key]
        if type(value) not in (int, float) or not 0 < value <= 1:
            raise StrategyRunConfigError(f"selection.{key} must be a number in (0, 1]")
        fixed = {"short_bottom_n"} if key == "short_bottom_pct" else {"long_top_n", "top_n"}
        if fixed.intersection(selection):
            raise StrategyRunConfigError(f"selection.{key} conflicts with fixed selection counts")
    from decimal import Decimal
    if sum(Decimal(str(selection[key])) for key in active) > 1:
        raise StrategyRunConfigError("long and short selection percentages exceed one")
    if selection.get("rounding", "floor") not in ("floor", "round", "ceil"):
        raise StrategyRunConfigError("unknown percentage selection rounding")
    return True


def _apply_strategy_profile_defaults(config: Dict[str, Any]) -> None:
    platform = _dict(config.get("platform"))
    profile_id = str(platform.get("strategy_profile_id") or "").strip()
    if profile_id not in {"selection_timing_portfolio", "rotation_portfolio"}:
        return

    selection = _dict(config.get("selection"))
    signals = _dict(config.get("signals"))
    allocation = _dict(config.get("allocation"))
    rebalance = _dict(config.get("rebalance"))
    fill_model = _dict(config.get("fill_model"))
    risk = _dict(config.get("risk"))

    percent_selection = _validate_percent_selection(selection, allocation.get("method", "equal_weight"))
    top_n = _positive_int(selection.get("top_n"))
    long_top_n = _positive_int(selection.get("long_top_n"))
    short_bottom_n = _positive_int(selection.get("short_bottom_n"))
    long_short_count = (
        long_top_n + short_bottom_n
        if long_top_n is not None and short_bottom_n is not None
        else None
    )
    max_positions = _positive_int(risk.get("max_positions"))
    if selection:
        if long_short_count is not None and max_positions is None:
            risk["max_positions"] = long_short_count
            max_positions = long_short_count
        elif not percent_selection and top_n is None and long_short_count is None and max_positions is not None:
            selection["top_n"] = max_positions
            top_n = max_positions
        elif max_positions is None and top_n is not None:
            risk["max_positions"] = top_n
            max_positions = top_n
        selection.setdefault("rank_order", "desc")
        if not str(allocation.get("method") or "").strip():
            allocation["method"] = "equal_weight"
        allocation.setdefault("cash_policy", "keep_unallocated_cash")
        if (
            allocation.get("position_limit") in (None, "")
            and long_short_count is not None
        ):
            long_gross = float(allocation.get("long_gross_exposure") or 0.0)
            short_gross = float(allocation.get("short_gross_exposure") or 0.0)
            allocation["position_limit"] = max(
                long_gross / float(long_top_n or 1),
                short_gross / float(short_bottom_n or 1),
            )
        elif allocation.get("position_limit") in (None, "") and top_n:
            allocation["position_limit"] = 1.0 / float(top_n)
        if not rebalance or not _dict(rebalance.get("trigger")):
            rebalance["trigger"] = {"op": "calendar.every_session"}
    elif (
        signals.get("entry") or signals.get("exit") or signals.get("position_decision")
    ):
        if not str(allocation.get("method") or "").strip():
            allocation["method"] = "position_state"
        if signals.get("position_decision"):
            allocation.setdefault("long_weight", 1.0)
            if _dict(signals["position_decision"]).get("kind") != "long_flat":
                allocation.setdefault("short_weight", -1.0)
            allocation.setdefault("flat_weight", 0.0)
        else:
            allocation.setdefault("target_weight", 1.0)

    config["selection"] = selection
    config["allocation"] = allocation
    config["rebalance"] = rebalance
    config["fill_model"] = fill_model
    config["risk"] = risk


def _materialize_runtime_execution_defaults(config: Dict[str, Any]) -> None:
    """Materialize one explicit simulation contract for every strategy profile."""

    if "perpetual_execution_config" in _dict(config.get("simulation")):
        return
    fill_model = _dict(config.get("fill_model"))
    fill_model.setdefault("timing", "signal_close_for_next_bar")
    fill_model.setdefault("price", "close_to_close")

    cost = _dict(fill_model.get("cost"))
    cost.setdefault("transaction_cost", 0.001)
    cost.setdefault("slippage", 0.0)
    cost.setdefault("short_borrow_rate_annual", 0.0)
    cost.setdefault("borrow_day_count", 252)
    fill_model["cost"] = cost

    liquidity = _dict(fill_model.get("liquidity"))
    liquidity.setdefault("max_fill_fraction", 1.0)
    fill_model["liquidity"] = liquidity
    fill_model.setdefault("min_order_delta", 1e-12)
    fill_model.setdefault("time_in_force", "gtc")
    fill_model.setdefault("atomic_batch", False)

    risk = _dict(config.get("risk"))
    if not str(risk.get("long_short") or "").strip():
        risk["long_short"] = "long_only"
    risk.setdefault("allow_short", False)
    if risk.get("max_gross_exposure") in (None, ""):
        risk["max_gross_exposure"] = 1.0
    if not str(risk.get("gate_action") or "").strip() and any(
        risk.get(name) not in (None, "") for name in ("max_daily_loss", "max_drawdown")
    ):
        risk["gate_action"] = "flatten"
    if str(risk.get("gate_action") or "").strip().lower() == "reduce_exposure":
        risk.setdefault("reduce_exposure_factor", 0.5)
        try:
            reduce_exposure_factor = float(risk["reduce_exposure_factor"])
        except (TypeError, ValueError) as exc:
            raise StrategyRunConfigError(
                "risk.reduce_exposure_factor must be numeric"
            ) from exc
        if (
            not math.isfinite(reduce_exposure_factor)
            or reduce_exposure_factor <= 0.0
            or reduce_exposure_factor > 1.0
        ):
            raise StrategyRunConfigError(
                "risk.reduce_exposure_factor must be greater than 0 and at most 1"
            )
        risk["reduce_exposure_factor"] = reduce_exposure_factor

    allocation = _dict(config.get("allocation"))
    allocation_method = str(allocation.get("method") or "").strip().lower()
    if allocation_method == "equal_weight":
        allocation.setdefault("long_gross_exposure", float(risk["max_gross_exposure"]))
        allocation.setdefault("short_gross_exposure", 0.0)
    elif allocation_method == "position_state" and not _dict(config.get("signals")).get(
        "position_decision"
    ):
        allocation.setdefault("target_weight", float(risk["max_gross_exposure"]))

    position_policy = _dict(fill_model.get("position_policy"))
    position_policy.setdefault(
        "on_entry_signal_while_holding",
        "ignore_new_signal",
    )
    fill_model["position_policy"] = position_policy
    actions = list(fill_model.get("actions") or [])
    baseline_weights: Dict[str, float] = {}
    for action in actions:
        action_map = _dict(action)
        if str(action_map.get("signal") or "").strip().lower() != "rebalance":
            continue
        raw_weights = _dict(action_map.get("weights"))
        baseline_weights = {
            str(symbol): float(weight) for symbol, weight in raw_weights.items()
        }
        break
    fill_model["baseline_weights"] = baseline_weights

    signals = _dict(config.get("signals"))
    for signal_name in ("entry", "exit"):
        signal = _dict(signals.get(signal_name))
        operation = str(signal.get("op") or "").strip().lower()
        if operation == "calendar.nth_weekday_of_month":
            signal.setdefault("months", list(range(1, 13)))
        if signal:
            signals[signal_name] = signal
    if allocation_method == "position_state" and not signals.get("position_decision"):
        signals.setdefault("target_weight", float(allocation["target_weight"]))

    config["fill_model"] = fill_model
    config["risk"] = risk
    config["allocation"] = allocation
    config["signals"] = signals


def _validate_long_short_rotation_contract(config: Mapping[str, Any]) -> None:
    allocation = _dict(config.get("allocation"))
    if str(allocation.get("method") or "").strip().lower() != "equal_weight_long_short":
        return

    selection = _dict(config.get("selection"))
    risk = _dict(config.get("risk"))
    fill_model = _dict(config.get("fill_model"))
    cost = _dict(fill_model.get("cost"))
    symbols = list(_dict(config.get("universe")).get("symbols") or [])
    long_top_n = _positive_int(selection.get("long_top_n"))
    short_bottom_n = _positive_int(selection.get("short_bottom_n"))
    if ((long_top_n is None and "long_top_pct" not in selection)
            or (short_bottom_n is None and "short_bottom_pct" not in selection)):
        raise StrategyRunConfigError(
            "equal_weight_long_short requires positive selection.long_top_n and selection.short_bottom_n"
        )
    selected_count = (long_top_n or 0) + (short_bottom_n or 0)
    if selected_count > len(symbols):
        raise StrategyRunConfigError(
            "long and short selection counts exceed universe symbols"
        )
    max_positions = _positive_int(risk.get("max_positions"))
    if max_positions is not None and selected_count > max_positions:
        raise StrategyRunConfigError(
            "long and short selection counts exceed risk.max_positions"
        )
    if not bool(risk.get("allow_short", False)):
        raise StrategyRunConfigError(
            "equal_weight_long_short requires risk.allow_short=true"
        )
    if str(risk.get("long_short") or "").strip().lower() not in {
        "long_short",
        "market_neutral",
    }:
        raise StrategyRunConfigError(
            "equal_weight_long_short requires risk.long_short=long_short or market_neutral"
        )

    try:
        long_gross = float(allocation["long_gross_exposure"])
        short_gross = float(allocation["short_gross_exposure"])
        max_gross = float(risk.get("max_gross_exposure") or 0.0)
        target_net = float(risk.get("target_net_exposure", long_gross - short_gross))
    except (KeyError, TypeError, ValueError) as exc:
        raise StrategyRunConfigError(
            "equal_weight_long_short requires numeric long/short gross exposure"
        ) from exc
    if long_gross <= 0 or short_gross <= 0:
        raise StrategyRunConfigError("long and short gross exposure must be positive")
    if long_gross + short_gross > max_gross + 1e-12:
        raise StrategyRunConfigError(
            "configured long and short gross exposure exceeds risk max gross exposure"
        )
    if abs((long_gross - short_gross) - target_net) > 1e-12:
        raise StrategyRunConfigError(
            "target_net_exposure must equal long gross minus short gross exposure"
        )

    if (
        fill_model.get("timing") != "signal_close_for_next_bar"
        or fill_model.get("price") != "next_open"
    ):
        raise StrategyRunConfigError(
            "equal_weight_long_short requires signal_close_for_next_bar timing and next_open price"
        )
    if "short_borrow_rate_annual" not in cost:
        raise StrategyRunConfigError(
            "short_borrow_rate_annual must be explicit for short strategies"
        )
    try:
        borrow_rate = float(cost["short_borrow_rate_annual"])
        day_count = int(cost.get("borrow_day_count", 252))
    except (TypeError, ValueError) as exc:
        raise StrategyRunConfigError(
            "short borrow cost fields must be numeric"
        ) from exc
    if not math.isfinite(borrow_rate) or borrow_rate < 0 or day_count <= 0:
        raise StrategyRunConfigError("short borrow cost fields are invalid")

    for field in list(config.get("computed_fields") or []):
        if (
            str(_dict(field).get("op") or "").strip().lower()
            != "indicator.calendar_return"
        ):
            continue
        item = _dict(field)
        if str(item.get("sampling") or "").strip().lower() != "month_end":
            raise StrategyRunConfigError(
                "indicator.calendar_return requires sampling=month_end"
            )
        start_lag = _positive_int(item.get("start_lag"))
        raw_end_lag = item.get("end_lag")
        end_lag = (
            int(raw_end_lag)
            if isinstance(raw_end_lag, int) and raw_end_lag >= 0
            else None
        )
        if start_lag is None or end_lag is None or start_lag <= end_lag:
            raise StrategyRunConfigError(
                "indicator.calendar_return requires start_lag greater than end_lag, with end_lag >= 0"
            )


def _apply_strategy_preset(config: Dict[str, Any]) -> None:
    platform = _dict(config.get("platform"))
    preset_id = str(platform.get("strategy_preset_id") or "").strip().lower()
    if not preset_id:
        return

    if preset_id == "single_asset_signal":
        _compile_single_asset_signal_preset(config)
        return


def _compile_single_asset_signal_preset(config: Dict[str, Any]) -> None:
    platform = _dict(config.get("platform"))
    mode_id = str(platform.get("strategy_mode_id") or "").strip().lower()
    profile_id = str(platform.get("strategy_profile_id") or "").strip().lower()
    if profile_id and profile_id != "selection_timing_portfolio":
        raise StrategyRunConfigError(
            "strategy_preset_id=single_asset_signal requires strategy_profile_id=selection_timing_portfolio when a profile is explicitly set"
        )
    if mode_id and mode_id != "multi_asset_portfolio":
        raise StrategyRunConfigError(
            "strategy_preset_id=single_asset_signal requires strategy_mode_id=multi_asset_portfolio"
        )

    selection = _dict(config.get("selection"))
    allocation = _dict(config.get("allocation"))
    risk = _dict(config.get("risk"))

    platform["strategy_mode_id"] = "multi_asset_portfolio"
    platform["strategy_profile_id"] = "selection_timing_portfolio"

    max_positions = _positive_int(risk.get("max_positions"))
    risk.setdefault("max_positions", max_positions or 1)

    if not allocation:
        allocation["method"] = "position_state"
        allocation["cash_policy"] = "keep_unallocated_cash"
    allocation.setdefault("target_weight", 1.0)

    config["platform"] = platform
    config["selection"] = selection
    config["allocation"] = allocation
    config["risk"] = risk


def _finalize_wfa(config: Dict[str, Any]) -> Dict[str, Any]:
    out = deepcopy(config)
    out["schema_version"] = WFA_SCHEMA_VERSION
    out["platform"] = _dict(out.get("platform"))
    workflow_id = str(out["platform"].get("workflow_id") or "").strip().lower()
    if workflow_id not in VALIDATION_WORKFLOW_IDS:
        raise StrategyRunConfigError(
            "wfa_run platform.workflow_id must be walk_forward_analysis or rolling_validation"
        )
    out["platform"]["workflow_id"] = workflow_id
    out["windowing"] = _dict(out.get("windowing"))
    out["optimizer"] = _dict(out.get("optimizer"))
    out["acceptance"] = _dict(out.get("acceptance"))
    out["outputs"] = _dict(out.get("outputs"))
    out["outputs"].setdefault("selected_optimum", True)
    out["outputs"].setdefault("candidate_diagnostics", True)
    out["outputs"].setdefault("window_backtests", False)
    strategy_run_path = str(out.get("strategy_run_path") or "").strip()
    strategy_config_alias = str(out.get("strategy_config_path") or "").strip()
    if strategy_config_alias:
        raise StrategyRunConfigError(
            "Current wfa_run configs must use strategy_run_path and must not include strategy_config_path."
        )
    if strategy_run_path:
        strategy_run_path = validate_repo_relative_json_path(
            strategy_run_path,
            field_name="strategy_run_path",
        )
    if strategy_run_path:
        out["strategy_run_path"] = strategy_run_path
    out.pop("strategy_config_path", None)
    if not out.get("strategy_run_path"):
        raise StrategyRunConfigError("wfa_run requires strategy_run_path")
    if "allocation_search" in out:
        _validate_allocation_search_shape(out["allocation_search"])
        if workflow_id != "walk_forward_analysis":
            raise StrategyRunConfigError("allocation_search requires walk_forward_analysis")
    return out


def _validate_allocation_search_shape(search: Any) -> None:
    if not isinstance(search, dict) or set(search) - {"target", "action_index", "candidates"}:
        raise StrategyRunConfigError("allocation_search has invalid fields")
    target, candidates = search.get("target"), search.get("candidates")
    if target not in {"allocation", "action"} or not isinstance(candidates, list) or not candidates:
        raise StrategyRunConfigError("allocation_search requires target and candidates")
    index = search.get("action_index")
    if (target == "action" and (isinstance(index, bool) or not isinstance(index, int) or index < 0)) or (target == "allocation" and "action_index" in search):
        raise StrategyRunConfigError("allocation_search action_index is invalid")
    for row in candidates:
        if not isinstance(row, dict) or set(row) != {"id", "weights"} or not isinstance(row.get("id"), str) or not row["id"].strip() or not isinstance(row.get("weights"), dict) or not row["weights"]:
            raise StrategyRunConfigError("allocation_search candidate is invalid")


def prepare_wfa_allocation_search(base: Mapping[str, Any], search: Mapping[str, Any]):
    """Validate complete named vectors and return a separate WFA execution template."""
    from decimal import Decimal, InvalidOperation
    from backtester.EngineRequest_backtester import canonical_parameter_suffix
    import re

    _validate_allocation_search_shape(search)
    normalized = normalize_strategy_run_config(base)
    if normalized.get("parameter_domains"):
        raise StrategyRunConfigError("allocation_search cannot combine existing parameter domains")
    symbols = normalized.get("universe", {}).get("symbols") or []
    if not symbols or len(set(symbols)) != len(symbols):
        raise StrategyRunConfigError("allocation_search requires unique universe symbols")
    if search["target"] == "allocation":
        weights = normalized.get("allocation", {}).get("weights")
    else:
        actions = normalized.get("fill_model", {}).get("actions") or []
        index = search["action_index"]
        if index >= len(actions) or not isinstance(actions[index], dict) or actions[index].get("action") != "set_target_weights":
            raise StrategyRunConfigError("allocation_search action target is invalid")
        weights = actions[index].get("weights")
    if not isinstance(weights, dict) or set(weights) != set(symbols):
        raise StrategyRunConfigError("allocation_search target weights must cover the universe")
    risk = normalized.get("risk", {})
    try:
        max_gross = Decimal(str(risk.get("max_gross_exposure", 1)))
        leverage = Decimal(str(normalized.get("simulation", {}).get("account", {}).get("leverage_limit", 1)))
        net_target = risk.get("target_net_exposure")
        net_target = Decimal(str(net_target)) if net_target is not None else None
    except InvalidOperation as exc:
        raise StrategyRunConfigError("allocation_search risk limits are invalid") from exc
    if not max_gross.is_finite() or not leverage.is_finite() or (net_target is not None and not net_target.is_finite()):
        raise StrategyRunConfigError("allocation_search risk limits are invalid")
    mode = str(risk.get("long_short") or "long_only").lower()
    ids, suffixes, vectors, checked = set(), set(), set(), []
    for item in search["candidates"]:
        ident, raw = item["id"], item["weights"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", ident):
            raise StrategyRunConfigError("allocation_search profile id is invalid")
        suffix = canonical_parameter_suffix({"allocation_profile": ident})
        if ident in ids or suffix in suffixes:
            raise StrategyRunConfigError("allocation_search profile id collision")
        ids.add(ident)
        suffixes.add(suffix)
        if set(raw) != set(symbols):
            raise StrategyRunConfigError("allocation_search vector symbols differ")
        try:
            if any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in raw.values()):
                raise ValueError("numeric weights required")
            values = tuple(Decimal(str(raw[symbol])) for symbol in symbols)
        except (InvalidOperation, ValueError) as exc:
            raise StrategyRunConfigError("allocation_search weights must be finite numbers") from exc
        if any(not value.is_finite() for value in values) or values in vectors:
            raise StrategyRunConfigError("allocation_search vector is nonfinite or duplicate")
        vectors.add(values)
        gross, net = sum(abs(value) for value in values), sum(values)
        max_positions = risk.get("max_positions")
        if (gross > max_gross or gross > leverage or (any(value < 0 for value in values) and (mode == "long_only" or not risk.get("allow_short", False)))
            or (max_positions is not None and sum(value != 0 for value in values) > int(max_positions))):
            raise StrategyRunConfigError("allocation_search vector exceeds exposure or short policy")
        if (mode == "market_neutral" and net != 0) or (net_target is not None and net != net_target):
            raise StrategyRunConfigError("allocation_search vector violates net exposure")
        checked.append({"id": ident, "weights": {symbol: raw[symbol] for symbol in symbols}})
    template = deepcopy(normalized)
    template["parameter_domains"] = {"allocation_profile": {"type": "set", "values": [item["id"] for item in checked]}}
    return template, {**deepcopy(dict(search)), "candidates": checked}


def materialize_wfa_allocation_candidate(template: Mapping[str, Any], search: Mapping[str, Any], profile_id: str) -> Dict[str, Any]:
    matches = [row for row in search["candidates"] if row["id"] == profile_id]
    if len(matches) != 1:
        raise StrategyRunConfigError("allocation_search profile is unavailable")
    config = deepcopy(dict(template))
    if search["target"] == "allocation":
        config["allocation"]["weights"] = deepcopy(matches[0]["weights"])
    else:
        config["fill_model"]["actions"][search["action_index"]]["weights"] = deepcopy(matches[0]["weights"])
    return normalize_strategy_run_config(config)


def _resolved_strategy_snapshot(config: Mapping[str, Any]) -> Dict[str, Any]:
    platform = _dict(config.get("platform"))
    data = _dict(config.get("data"))
    universe = _dict(config.get("universe"))
    selection = _dict(config.get("selection"))
    allocation = _dict(config.get("allocation"))
    rebalance = _dict(config.get("rebalance"))
    fill_model = _dict(config.get("fill_model"))
    risk = _dict(config.get("risk"))
    outputs = _dict(config.get("outputs"))
    metadata = _dict(config.get("metadata"))
    symbols = list(universe.get("symbols") or [])
    benchmark = data.get("benchmark")
    benchmark_symbol = ""
    if isinstance(benchmark, Mapping):
        benchmark_symbol = str(benchmark.get("symbol") or "").strip().upper()
    elif isinstance(benchmark, str):
        benchmark_symbol = str(benchmark).strip().upper()
    profile_contract = _profile_contract(config)

    return {
        "schema_version": "resolved_strategy_snapshot.v1",
        "strategy_mode_id": str(platform.get("strategy_mode_id") or ""),
        "strategy_profile_id": str(platform.get("strategy_profile_id") or ""),
        "strategy_preset_id": str(platform.get("strategy_preset_id") or ""),
        "workflow_id": str(platform.get("workflow_id") or ""),
        "strategy_id": str(metadata.get("strategy_id") or ""),
        "display_label": str(platform.get("display_label") or ""),
        "provider": str(data.get("provider") or ""),
        "bar_time": deepcopy(_dict(data.get("bar_time"))),
        "stream_binding": deepcopy(_dict(data.get("stream_binding"))),
        "benchmark_symbol": benchmark_symbol,
        "symbol_count": len(symbols),
        "symbols": symbols,
        "selection": {
            "rank_by": str(selection.get("rank_by") or ""),
            "rank_order": str(selection.get("rank_order") or ""),
            "top_n": selection.get("top_n"),
            "eligible_defined": bool(selection.get("eligible")),
        },
        "allocation": {
            "method": str(allocation.get("method") or ""),
            "position_limit": allocation.get("position_limit"),
            "weights_defined": bool(allocation.get("weights")),
        },
        "rebalance": {
            "trigger_op": str(_dict(rebalance.get("trigger")).get("op") or ""),
            **({"event_window": rebalance["event_window"], "trigger": rebalance["trigger"],
                "actions": _dict(config.get("fill_model")).get("actions", [])}
               if "event_window" in rebalance else {}),
        },
        "fill_model": {
            "timing": str(fill_model.get("timing") or ""),
            "actions_count": len(list(fill_model.get("actions") or [])),
            "position_policy": deepcopy(_dict(fill_model.get("position_policy"))),
        },
        "risk": {
            "max_positions": risk.get("max_positions"),
            "max_gross_exposure": risk.get("max_gross_exposure"),
            "long_short": str(risk.get("long_short") or ""),
            "allow_short": risk.get("allow_short"),
        },
        "factor_pipeline_enabled": bool(config.get("factor_pipeline")),
        "computed_fields_count": len(list(config.get("computed_fields") or [])),
        "parameter_domain_keys": sorted(_dict(config.get("parameter_domains")).keys()),
        "profile_contract": profile_contract,
        "outputs_enabled": sorted(key for key, value in outputs.items() if bool(value)),
    }


def _engine_capability_requirements(
    config: Mapping[str, Any],
    *,
    execution_plan: Mapping[str, Any],
) -> Dict[str, Any]:
    platform = _dict(config.get("platform"))
    data = _dict(config.get("data"))
    selection = _dict(config.get("selection"))
    fill_model = _dict(config.get("fill_model"))
    risk = _dict(config.get("risk"))
    parameter_domains = _dict(config.get("parameter_domains"))
    workflow_id = str(
        execution_plan.get("workflow_id") or platform.get("workflow_id") or ""
    )
    profile_id = str(platform.get("strategy_profile_id") or "")
    result_type = str(execution_plan.get("result_type") or "")
    signals = _dict(config.get("signals"))
    rebalance = _dict(config.get("rebalance"))

    producer_requirements: List[str] = []
    if signals:
        producer_requirements.append("signal_generation")
    if selection:
        producer_requirements.append("selection_and_ranking")
    if rebalance:
        producer_requirements.append("rebalance_trigger_evaluation")
    if str(fill_model.get("timing") or "").strip().lower() == "timeline":
        producer_requirements.append("timeline_action_compilation")
    if profile_id == "selection_timing_portfolio":
        producer_requirements.append("selection_timing_compile")
    if profile_id == "rotation_portfolio":
        producer_requirements.append("rotation_compile")
    if profile_id == "allocation_portfolio":
        producer_requirements.append("allocation_compile")
    if profile_id == "calendar_event_portfolio":
        producer_requirements.append("calendar_event_compile")
    if profile_id == "pair_spread_portfolio":
        producer_requirements.append("pair_spread_compile")
    if profile_id == "multi_leg_event_portfolio":
        producer_requirements.append("multi_leg_timeline_compile")
    if config.get("factor_pipeline"):
        producer_requirements.append("factor_pipeline_vector_layer")

    workflow_support = {
        "single_backtest": True,
        "parameter_matrix": bool(parameter_domains),
        "walk_forward_analysis": bool(parameter_domains),
        "rolling_validation": True,
        "statanalyser": True,
    }
    if workflow_id == "rolling_validation":
        workflow_support["walk_forward_analysis"] = bool(parameter_domains)

    return {
        "schema_version": "engine_capability_requirements.v1",
        "strategy_mode_id": str(platform.get("strategy_mode_id") or ""),
        "strategy_profile_id": profile_id,
        "strategy_preset_id": str(platform.get("strategy_preset_id") or ""),
        "workflow_id": workflow_id,
        "result_type": result_type,
        "requires_typed_bar_time": True,
        "requires_portfolio_accounting": bool(
            execution_plan.get("requires_portfolio_accounting")
        ),
        "requires_vector_precompute": bool(execution_plan.get("vector_precompute")),
        "supports_factor_pipeline": bool(config.get("factor_pipeline")),
        "supports_parameter_matrix": bool(parameter_domains),
        "supports_walk_forward_analysis": bool(parameter_domains),
        "supports_rolling_validation": True,
        "workflow_support": workflow_support,
        "timing_model": str(fill_model.get("timing") or ""),
        "bar_time": deepcopy(_dict(data.get("bar_time"))),
        "stream_binding": deepcopy(_dict(data.get("stream_binding"))),
        "max_positions": risk.get("max_positions"),
        "selection_top_n": selection.get("top_n"),
        "producer_requirements": producer_requirements,
    }


def _canonical_runtime_plan(
    config: Mapping[str, Any],
    *,
    execution_plan: Mapping[str, Any],
) -> Dict[str, Any]:
    platform = _dict(config.get("platform"))
    universe = _dict(config.get("universe"))
    selection = _dict(config.get("selection"))
    allocation = _dict(config.get("allocation"))
    rebalance = _dict(config.get("rebalance"))
    fill_model = _dict(config.get("fill_model"))
    signals = _dict(config.get("signals"))
    risk = _dict(config.get("risk"))
    parameter_domains = _dict(config.get("parameter_domains"))
    symbols = list(universe.get("symbols") or [])
    stages = list(execution_plan.get("stages") or [])
    profile_contract = _profile_contract(config)

    return {
        "schema_version": "canonical_runtime_plan.v1",
        "profile_id": str(platform.get("strategy_profile_id") or ""),
        "preset_id": str(platform.get("strategy_preset_id") or ""),
        "strategy_mode_id": str(platform.get("strategy_mode_id") or ""),
        "workflow_id": str(
            execution_plan.get("workflow_id") or platform.get("workflow_id") or ""
        ),
        "universe_shape": {
            "scope": "portfolio"
            if len(symbols) > 1 or execution_plan.get("result_type") == "portfolio"
            else "single_asset",
            "symbol_count": len(symbols),
            "symbols": symbols,
        },
        "decision_shape": {
            "has_entry_signal": bool(signals.get("entry")),
            "has_exit_signal": bool(signals.get("exit")),
            "has_selection": bool(selection),
            "rank_by": str(selection.get("rank_by") or ""),
            "top_n": selection.get("top_n"),
            "has_factor_pipeline": bool(config.get("factor_pipeline")),
        },
        "allocation_shape": {
            "method": str(allocation.get("method") or ""),
            "weights_defined": bool(allocation.get("weights")),
            "cash_policy": str(allocation.get("cash_policy") or ""),
            "position_limit": allocation.get("position_limit"),
        },
        "risk_shape": {
            "max_positions": risk.get("max_positions"),
            "max_gross_exposure": risk.get("max_gross_exposure"),
            "long_short": str(risk.get("long_short") or ""),
            "allow_short": risk.get("allow_short"),
        },
        "execution_shape": {
            "timing": str(fill_model.get("timing") or ""),
            "actions_count": len(list(fill_model.get("actions") or [])),
            "rebalance_trigger": str(_dict(rebalance.get("trigger")).get("op") or ""),
            "position_policy": deepcopy(_dict(fill_model.get("position_policy"))),
        },
        "workflow_shape": {
            "parameter_domain_count": len(parameter_domains),
            "parameter_domain_keys": sorted(parameter_domains.keys()),
            "can_optimize_parameters": bool(
                execution_plan.get("can_optimize_parameters")
            ),
            "is_rolling_validation": bool(execution_plan.get("is_rolling_validation")),
        },
        "profile_contract": profile_contract,
        "producer_requirements": list(
            _dict(execution_plan.get("engine_capability_requirements")).get(
                "producer_requirements"
            )
            or []
        ),
        "stage_ids": [str(stage.get("id") or "") for stage in stages],
    }


def _param_axes(config: Mapping[str, Any]) -> List[Dict[str, Any]]:
    domains = _dict(config.get("parameter_domains"))
    axes: List[Dict[str, Any]] = []
    for name in sorted(domains.keys()):
        spec = domains.get(name)
        values = parameter_domain_values(spec)
        axes.append(
            {
                "name": str(name),
                "value_count": len(values),
                "domain_type": _parameter_domain_type(spec),
            }
        )
    return axes


def _validate_execution_selection(config: Dict[str, Any]) -> None:
    limits = config["combo_limits"]
    if "execution_selection" not in limits:
        return
    if config["platform"]["workflow_id"] != "parameter_matrix":
        raise StrategyRunConfigError("execution_selection is parameter_matrix-only")
    selected = limits["execution_selection"]
    domains = config["parameter_domains"]
    if not isinstance(selected, list) or not selected or not domains:
        raise StrategyRunConfigError(
            "execution_selection requires a nonempty combo list and domains"
        )
    from backtester.EngineRequest_backtester import canonical_parameter_suffix

    normalized, seen = [], set()
    for combo in selected:
        if not isinstance(combo, dict) or set(combo) != set(domains):
            raise StrategyRunConfigError(
                "execution_selection keys must exactly match parameter_domains"
            )
        values = {}
        for name, value in combo.items():
            axis = parameter_domain_values(domains[name])
            if isinstance(value, bool) and any(
                isinstance(v, (int, float)) and not isinstance(v, bool) for v in axis
            ):
                raise StrategyRunConfigError(
                    "execution_selection bool cannot stand for a number"
                )
            signature = canonical_parameter_suffix({name: value})
            matches = [
                v
                for v in axis
                if (
                    isinstance(value, (int, float))
                    and not isinstance(value, bool)
                    and isinstance(v, (int, float))
                    and not isinstance(v, bool)
                    and Decimal(str(value)) == Decimal(str(v))
                )
                or canonical_parameter_suffix({name: v}) == signature
            ]
            if not matches:
                raise StrategyRunConfigError(
                    f"execution_selection value outside domain: {name}"
                )
            values[name] = matches[0]
        signature = canonical_parameter_suffix(values)
        if signature in seen:
            raise StrategyRunConfigError(
                "execution_selection contains duplicate canonical combos"
            )
        seen.add(signature)
        normalized.append(values)
    limits["execution_selection"] = normalized


def _combo_guard(config: Mapping[str, Any]) -> Dict[str, Any]:
    combo_limits = _dict(config.get("combo_limits"))
    domains = _dict(config.get("parameter_domains"))
    total_combos = 1
    has_any_domain = False
    for spec in domains.values():
        values = parameter_domain_values(spec)
        if not values:
            continue
        has_any_domain = True
        total_combos *= len(values)
    if not has_any_domain:
        total_combos = 0
    return {
        "warn_combos": combo_limits.get("warn_combos"),
        "hard_cap_combos": combo_limits.get("hard_cap_combos"),
        "estimated_total_combos": total_combos,
        "domain_count": total_combos,
        "selected_count": len(combo_limits["execution_selection"])
        if "execution_selection" in combo_limits
        else total_combos,
        **(
            {"execution_selection": deepcopy(combo_limits["execution_selection"])}
            if "execution_selection" in combo_limits
            else {}
        ),
        "window_cap_combos": combo_limits.get("window_cap_combos"),
    }


def _plan_hash(plan: Mapping[str, Any]) -> str:
    payload = json.dumps(plan, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _parameter_domain_type(spec: Any) -> str:
    if isinstance(spec, list):
        return "list"
    if not isinstance(spec, Mapping):
        return "scalar"
    text = str(spec.get("type") or "").strip().lower()
    if text:
        return text
    if isinstance(spec.get("values"), list):
        return "set"
    if "start" in spec and "end" in spec:
        return "range"
    return "object"


MAX_PARAMETER_AXIS_VALUES = 100_000


def parameter_domain_values(spec: Any) -> List[Any]:
    if isinstance(spec, list):
        if len(spec) > MAX_PARAMETER_AXIS_VALUES:
            raise ValueError(
                f"parameter domain axis has {len(spec)} values, exceeding the maximum of {MAX_PARAMETER_AXIS_VALUES}"
            )
        return list(spec)
    if not isinstance(spec, Mapping):
        return []
    if isinstance(spec.get("values"), list):
        raw_values = spec["values"]
        if len(raw_values) > MAX_PARAMETER_AXIS_VALUES:
            raise ValueError(
                f"parameter domain axis has {len(raw_values)} values, exceeding the maximum of {MAX_PARAMETER_AXIS_VALUES}"
            )
        return list(raw_values)
    if str(spec.get("type") or "").strip().lower() == "range" or {
        "start",
        "end",
    }.issubset(spec.keys()):
        start = spec.get("start")
        end = spec.get("end")
        step = spec.get("step", 1)
        if start is None or end is None:
            return []
        try:
            start_decimal = Decimal(str(start))
            end_decimal = Decimal(str(end))
            step_decimal = Decimal(str(step))
        except (InvalidOperation, TypeError, ValueError):
            return [start, end] if start is not None and end is not None else []
        if not all(
            value.is_finite() for value in (start_decimal, end_decimal, step_decimal)
        ):
            return []
        if step_decimal == 0:
            return []
        ascending = start_decimal <= end_decimal and step_decimal > 0
        descending = start_decimal >= end_decimal and step_decimal < 0
        if ascending or descending:
            span = (
                (end_decimal - start_decimal)
                if ascending
                else (start_decimal - end_decimal)
            )
            step_abs = abs(step_decimal)
            if span >= step_abs * MAX_PARAMETER_AXIS_VALUES:
                raise ValueError(
                    f"parameter domain range exceeds the maximum of {MAX_PARAMETER_AXIS_VALUES} values"
                )
            values: List[Any] = []
            current = start_decimal
            comparison = (
                (lambda value: value <= end_decimal)
                if ascending
                else (lambda value: value >= end_decimal)
            )
            while comparison(current):
                if current == current.to_integral_value():
                    values.append(int(current))
                else:
                    values.append(float(current))
                current += step_decimal
            return values
    return []


def expand_parameter_combinations(domains: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Expand canonical parameter domains without knowing any strategy profile."""

    names = [str(name) for name in domains]
    if not names:
        return []
    axes = [parameter_domain_values(domains[name]) for name in names]
    if any(not values for values in axes):
        return []
    return [dict(zip(names, values)) for values in itertools.product(*axes)]


def _profile_contract(config: Mapping[str, Any]) -> Dict[str, Any]:
    platform = _dict(config.get("platform"))
    profile_id = str(platform.get("strategy_profile_id") or "").strip()
    universe = _dict(config.get("universe"))
    selection = _dict(config.get("selection"))
    signals = _dict(config.get("signals"))
    risk = _dict(config.get("risk"))
    fill_model = _dict(config.get("fill_model"))
    allocation = _dict(config.get("allocation"))
    symbols = [
        str(item).strip().upper()
        for item in list(universe.get("symbols") or [])
        if str(item).strip()
    ]
    timeline_shape = _timeline_action_shape(fill_model)

    base = {
        "profile_id": profile_id,
        "preset_id": str(platform.get("strategy_preset_id") or "").strip(),
        "contract_kind": "generic",
        "symbol_count": len(symbols),
    }
    if not profile_id:
        return base
    if profile_id == "selection_timing_portfolio":
        return {
            **base,
            "contract_kind": "selection_timing",
            "universe_scan": bool(selection),
            "eligible_defined": bool(selection.get("eligible")),
            "ranking_key": str(selection.get("rank_by") or ""),
            "rank_order": str(selection.get("rank_order") or ""),
            "holdings_cap": _first_present_positive_int(
                selection.get("top_n"), risk.get("max_positions")
            ),
            "entry_signal_defined": bool(signals.get("entry")),
            "exit_signal_defined": bool(signals.get("exit")),
            "allocation_method": str(allocation.get("method") or ""),
            "allow_short": bool(risk.get("allow_short", False)),
            "long_short_mode": str(risk.get("long_short") or ""),
        }
    if profile_id == "rotation_portfolio":
        return {
            **base,
            "contract_kind": "rotation",
            "universe_scan": True,
            "ranking_key": str(selection.get("rank_by") or ""),
            "rank_order": str(selection.get("rank_order") or ""),
            "holdings_cap": _first_present_positive_int(
                selection.get("top_n"), risk.get("max_positions")
            ),
            "allocation_method": str(allocation.get("method") or ""),
        }
    if profile_id == "allocation_portfolio":
        return {
            **base,
            "contract_kind": "allocation",
            "allocation_method": str(allocation.get("method") or ""),
            "weight_keys": sorted(
                str(key) for key in _dict(allocation.get("weights")).keys()
            ),
        }
    if profile_id == "calendar_event_portfolio":
        if fill_model.get("execution_model") == "perpetual_ioc_bar_timeline.v2" and risk.get("allow_short") is True:
            base["allow_short"] = True
        return {
            **base,
            "contract_kind": "calendar_event",
            "timeline_actions_defined": bool(timeline_shape.get("actions_count")),
            "timeline_actions_count": timeline_shape.get("actions_count"),
            "allocation_method": str(allocation.get("method") or ""),
        }
    if profile_id == "pair_spread_portfolio":
        return {
            **base,
            "contract_kind": "pair_spread",
            "leg_symbols": symbols[:2],
            "requires_short_exposure": True,
            "has_negative_weight_leg": bool(timeline_shape.get("has_negative_weight")),
            "timeline_actions_defined": bool(timeline_shape.get("actions_count")),
            "timeline_actions_count": timeline_shape.get("actions_count"),
            "event_phases": list(timeline_shape.get("phases") or []),
            "allow_short": bool(risk.get("allow_short", False)),
            "long_short_mode": str(risk.get("long_short") or ""),
        }
    if profile_id == "multi_leg_event_portfolio":
        return {
            **base,
            "contract_kind": "multi_leg_event",
            "leg_symbols": symbols,
            "timeline_actions_defined": bool(timeline_shape.get("actions_count")),
            "timeline_actions_count": timeline_shape.get("actions_count"),
            "event_phases": list(timeline_shape.get("phases") or []),
            "restore_actions_defined": bool(timeline_shape.get("has_restore_action")),
            "allocation_method": str(allocation.get("method") or ""),
        }
    return base


def _timeline_action_shape(fill_model: Mapping[str, Any]) -> Dict[str, Any]:
    actions = list(fill_model.get("actions") or [])
    phases: List[str] = []
    has_negative_weight = False
    has_restore_action = False
    for action in actions:
        if not isinstance(action, Mapping):
            continue
        phase = str(action.get("price") or action.get("phase") or "").strip().lower()
        if phase and phase not in phases:
            phases.append(phase)
        weights = action.get("weights")
        if isinstance(weights, Mapping):
            numeric_weights: List[float] = []
            for raw in weights.values():
                try:
                    numeric_weights.append(float(raw))
                except (TypeError, ValueError):
                    continue
            if any(value < 0.0 for value in numeric_weights):
                has_negative_weight = True
            if numeric_weights and any(value > 0.0 for value in numeric_weights):
                if all(value >= 0.0 for value in numeric_weights):
                    has_restore_action = True
    return {
        "actions_count": len(actions),
        "phases": phases,
        "has_negative_weight": has_negative_weight,
        "has_restore_action": has_restore_action,
    }


def _dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _positive_int(value: Any) -> Optional[int]:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _first_present_positive_int(*values: Any) -> Optional[int]:
    for value in values:
        parsed = _positive_int(value)
        if parsed is not None:
            return parsed
    return None


def _has_negative_target_weights(actions: List[Any]) -> bool:
    for action in actions:
        if not isinstance(action, Mapping):
            continue
        weights = action.get("weights")
        if not isinstance(weights, Mapping):
            continue
        for raw in weights.values():
            try:
                if float(raw) < 0.0:
                    return True
            except (TypeError, ValueError):
                continue
    return False

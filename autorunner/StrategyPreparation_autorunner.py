"""Shared static authoring and Autorunner preparation for strategy_run files.

This does not validate sealed market data or execute a strategy.
"""

from __future__ import annotations

import json
from typing import Any

from autorunner.ConfigLoader_autorunner import ConfigData, ConfigLoader
from autorunner.ConfigValidator_autorunner import ConfigValidator
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
    validate_asof_execution_request,
)
from backtester.StrategyRunConfig_backtester import (
    new_strategy_account_defaults,
    validate_data_calendar_config,
)
from runtime_contracts.calendar_windows import (
    validate_bounded_reference_window,
    validate_calendar_id,
    validate_execution_calendar_id,
    validate_previous_source_calendar,
)


def preflight_loaded_strategy(config_data: Any, *, new_account_only: bool = False) -> Any:
    """Check the exact request compiled by the loader, without re-reading a file."""
    request = getattr(config_data, "engine_request", None)
    if not isinstance(request, dict):
        raise RuntimeError("Canonical config did not compile an EngineRequest")
    result = (
        preflight_execution_capability(request, new_account_only=True)
        if new_account_only else preflight_execution_capability(request)
    )
    validate_asof_execution_request(request)
    requirements = request.get("data_requirements") or {}
    validate_data_calendar_config(
        requirements,
        requirements.get("symbols", ()),
        field_prefix="EngineRequest data_requirements",
        error_type=ValueError,
    )
    session_model = (requirements.get("bar_time") or {}).get("session_model") or {}
    execution_calendar_id = session_model.get("calendar_id")
    validate_execution_calendar_id(execution_calendar_id)
    window = (request.get("workflow") or {}).get("window")
    for feature in requirements.get("external_features") or []:
        calendar_id = feature.get("calendar_id")
        if (feature.get("alignment") or {}).get("session_relation") == "previous_source_session":
            validate_previous_source_calendar(
                calendar_id, feature.get("timezone"), execution_calendar_id, window,
                (feature.get("source") or {}).get("window"),
            )
        else:
            validate_calendar_id(calendar_id)
            validate_bounded_reference_window(calendar_id, window)
    return result


def validate_strategy_run_file(config_file: str, *, validator: Any = None) -> list[str]:
    checker = validator if validator is not None else ConfigValidator()
    if checker.validate_config(str(config_file)):
        return []
    return checker.get_validation_errors(str(config_file)) or ["Validation failed"]


def prepare_strategy_run(
    config_file: str, *, loader: Any = None, validator: Any = None,
    content: bytes | None = None, new_account_only: bool = False,
) -> tuple[Any, Any]:
    """Load and statically preflight one strategy; retain its compiled request."""
    selected_loader = loader if loader is not None else ConfigLoader()
    if content is None:
        errors = validate_strategy_run_file(config_file, validator=validator)
        if errors:
            raise ValueError(f"Validation failed for {config_file}: " + "; ".join(errors))
        config_data = selected_loader.load_config(str(config_file))
    else:
        payload = json.loads(content.decode("utf-8-sig"))
        if not isinstance(payload, dict):
            raise ValueError("Config root must be an object")
        if new_account_only:
            payload = new_strategy_account_defaults(payload)
        checker = validator if validator is not None else ConfigValidator()
        errors = checker._check_config_errors(payload)
        if errors:
            raise ValueError(f"Validation failed for {config_file}: " + "; ".join(errors))
        config_data = ConfigData(selected_loader._runtime_shell_from_strategy_run(payload, str(config_file)), str(config_file))
    if config_data is None:
        raise RuntimeError(f"Unable to load autorunner config: {config_file}")
    return config_data, preflight_loaded_strategy(config_data, new_account_only=new_account_only)

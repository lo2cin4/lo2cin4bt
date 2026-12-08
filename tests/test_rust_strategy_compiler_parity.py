"""Compare the native compiler with the Python authoring and admission path."""

import json
from pathlib import Path
from typing import Any

import pytest

from autorunner.StrategyPreparation_autorunner import prepare_strategy_run
from runtime_transport.engine_service_client import EngineServiceError
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

EXAMPLES = sorted(
    (Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples").glob(
        "strategy-run-*.json"
    )
)


def compile_content(content: str) -> dict[str, Any]:
    result = _ENGINE_SERVICE_CLIENT.request(
        "compile_strategy_config", {"content": content, "new_account_only": True}
    )
    assert isinstance(result, dict)
    return result


def test_official_catalog_has_eleven_examples() -> None:
    assert len(EXAMPLES) == 11


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda p: p.stem)
def test_official_example_compiles_to_identical_request(example: Path) -> None:
    content = example.read_bytes()
    config, capability = prepare_strategy_run(str(example), content=content, new_account_only=True)
    expected = config.engine_request
    result = compile_content(content.decode("utf-8"))
    assert result["valid"] is True
    assert result["strategy_id"] == expected["strategy"]["strategy_id"]
    assert result["workflow_id"] == capability.workflow_id
    assert result["profile_id"] == capability.profile_id
    assert result["result_materialization"] == capability.result_materialization
    assert result["symbols"] == expected["data_requirements"]["symbols"]
    assert result["provider"] == expected["data_requirements"]["provider"]
    assert result["candidate_count"] == capability.candidate_count
    assert result["capability_summary"] == capability.to_dict()
    assert result["request_hash"] == expected["request_hash"]
    # Compare number types and spellings as well as decoded JSON values.
    assert json.dumps(result["engine_request"], sort_keys=True) == json.dumps(expected, sort_keys=True)


@pytest.mark.parametrize(
    "case",
    ["provider", "calendar", "window", "malformed", "fields", "symbols", "leverage", "corporate_actions", "rebalance"],
)
def test_invalid_config_fails_closed(case: str) -> None:
    example = next(path for path in EXAMPLES if "qqq-yfinance-daily-sma" in path.name)
    config = json.loads(example.read_text(encoding="utf-8"))
    if case == "provider":
        config["data"]["provider"] = "unsupported_provider"
    elif case == "calendar":
        config["data"]["bar_time"]["session_model"]["calendar_id"] = "UNKNOWN_CALENDAR"
    elif case == "window":
        config["data"]["evaluation_window"] = {
            "history_start": "2020-02-30", "score_start": "2020-02-01", "score_end": "2020-01-01"
        }
    elif case == "fields":
        config["unrecognized_section"] = True
    elif case == "symbols":
        config["universe"]["symbols"].append(config["universe"]["symbols"][0])
    elif case == "leverage":
        config["simulation"]["account"]["leverage_limit"] = 2.0
    elif case == "corporate_actions":
        config["simulation"]["cash_quantity_capability"]["corporate_actions"]["event_clock_policy"] = "unknown"
    elif case == "rebalance":
        config["rebalance"]["trigger"] = {"op": "calendar.unknown"}
    content = "{broken" if case == "malformed" else json.dumps(config)
    with pytest.raises((ValueError, RuntimeError)):
        prepare_strategy_run(str(example), content=content.encode("utf-8"), new_account_only=True)
    with pytest.raises(EngineServiceError) as error:
        compile_content(content)
    assert error.value.code != "unsupported_extension"


def test_python_extension_is_explicitly_identified() -> None:
    example = next(path for path in EXAMPLES if "qqq-yfinance-daily-sma" in path.name)
    config = json.loads(example.read_text(encoding="utf-8"))
    config["computed_fields"][0]["op"] = "extension.dual-threshold.confirm"
    with pytest.raises(EngineServiceError) as error:
        compile_content(json.dumps(config))
    assert error.value.code == "unsupported_extension"


def test_hash_preserves_python_unicode_and_exponent_spelling() -> None:
    example = next(path for path in EXAMPLES if "qqq-yfinance-daily-sma" in path.name)
    config = json.loads(example.read_text(encoding="utf-8"))
    config["platform"]["display_label"] = "QQQ | SMA \u53c3\u6578 \U0001f4c8 | Yahoo Finance"
    config["metricstracker"]["risk_free_rate"] = 1e-7
    content = json.dumps(config, ensure_ascii=False)
    expected, _ = prepare_strategy_run(str(example), content=content.encode("utf-8"), new_account_only=True)
    actual = compile_content(content)
    assert actual["request_hash"] == expected.engine_request["request_hash"]
    assert actual["engine_request"] == expected.engine_request


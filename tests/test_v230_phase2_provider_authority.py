from __future__ import annotations

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from dataloader.market_data_loader import (
    MarketDataContractError,
    provider_timeframe_capability,
)
from dataloader.ibkr_loader import IBKRMarketDataLoader
from runtime_contracts.provider_authority import (
    canonical_file_source_id,
    canonical_provider_id,
    file_connector_authority,
    load_provider_connector_authority,
    provider_connector_authority,
)
import runtime_contracts.provider_authority as provider_authority_module
from backtester.EngineRequest_backtester import build_engine_request


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"


def _run_failure_schema() -> dict:
    return json.loads(
        (RUNTIME_ROOT / "run-failure-v1.schema.json").read_text(encoding="utf-8")
    )


def _assert_typed_failure(captured: pytest.ExceptionInfo, error_code: str) -> None:
    payload = captured.value.to_payload()
    Draft202012Validator(_run_failure_schema()).validate(payload)
    assert payload["error_code"] == error_code


def _official_matrix_config() -> dict:
    path = (
        REPO_ROOT
        / "backtester"
        / "contracts"
        / "strategy"
        / "examples"
        / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )
    config = json.loads(path.read_text(encoding="utf-8"))
    config["data"]["end_date"] = "2026-08-01"
    return config


def _stream(provider: str, *, step: int = 1, unit: str = "minute") -> dict:
    return {
        "stream_id": f"execution_{step}_{unit}",
        "role": "execution",
        "source": {"kind": "external", "provider_id": provider},
        "session_scope": "24x7" if provider in {"binance", "coinbase"} else "regular",
        "row_key_kind": "session_label" if unit == "day" else "event_timestamp",
        "bar_spec": {
            "aggregation": "time",
            "step": step,
            "unit": unit,
            "price_type": "last",
            "alignment": "session_open",
        },
        "timestamp_semantics": {
            "timestamp_convention": "bar_close",
            "interval_boundary": "left_open_right_closed",
            "availability_policy": "bar_close",
        },
    }


def _spec(
    provider: str,
    *,
    start: str,
    end: str,
    step: int = 1,
    unit: str = "minute",
    symbols: list[str] | None = None,
    stream_provider: str | None = None,
) -> dict:
    canonical = {
        "binance_spot": "binance",
        "coinbase_exchange": "coinbase",
    }.get(provider, provider)
    crypto = canonical in {"binance", "coinbase"}
    return {
        "provider": provider,
        "symbols": symbols or (["BTCUSDT"] if crypto else ["QQQ"]),
        "start": start,
        "end": end,
        "adjustment_policy": "raw",
        "calendar_id": "CRYPTO_24_7" if crypto else "XNYS",
        "timezone": "UTC" if crypto else "America/New_York",
        "session_model": {
            "calendar_id": "CRYPTO_24_7" if crypto else "XNYS",
            "timezone": "UTC" if crypto else "America/New_York",
            "session_scope": "24x7" if crypto else "regular",
        },
        "execution_stream": _stream(
            stream_provider or canonical,
            step=step,
            unit=unit,
        ),
    }


def test_runtime_authority_is_non_example_schema_valid_truthful_and_unique() -> None:
    runtime_path = RUNTIME_ROOT / "provider-connector-authority-v1.json"
    schema = json.loads(
        (RUNTIME_ROOT / "provider-connector-authority-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    authority = load_provider_connector_authority()

    assert runtime_path.is_file()
    assert "examples" not in runtime_path.parts
    assert authority == json.loads(runtime_path.read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(authority)
    assert authority["registry_role"] == "active_runtime"
    assert authority["bundle_contract"] == "market_data_bundle.v3"
    assert set(authority["connectors"]) == {
        "binance",
        "coinbase",
        "yfinance",
        "futu",
        "ibkr",
        "csv",
        "parquet",
        "xlsx",
    }
    connector_ids = [item["connector_id"] for item in authority["connectors"].values()]
    assert len(connector_ids) == len(set(connector_ids)) == 8
    assert all(
        item["activation_state"] == "active" and item["executable_authority_count"] == 1
        for item in authority["connectors"].values()
    )
    assert authority["connectors"]["binance"] == {
        "source_kind": "provider",
        "connector_id": "binance_rust_v1",
        "language": "rust",
        "output_contract": "market_data_ingress_batch.v1",
        "transport_shape": "arrow_record_batch",
        "supported_scopes": ["execution", "reference"],
        "activation_state": "active",
        "executable_authority_count": 1,
    }
    assert authority["connectors"]["xlsx"]["supported_scopes"] == [
        "execution",
        "reference",
    ]
    assert (
        authority["connectors"]["xlsx"]["output_contract"]
        == "market_data_ingress_batch.v1"
    )
    assert authority["connectors"]["xlsx"]["transport_shape"] == "arrow_record_batch"
    assert authority["connectors"]["xlsx"]["connector_id"] == ("xlsx_python_v1")
    for source_id in ("binance", "coinbase", "yfinance", "futu", "ibkr"):
        assert authority["connectors"][source_id]["supported_scopes"] == [
            "execution",
            "reference",
        ]


def test_target_example_is_blueprint_only_and_never_loaded_as_runtime() -> None:
    target = json.loads(
        (
            RUNTIME_ROOT / "examples" / "provider-connector-authority-v1.example.json"
        ).read_text(encoding="utf-8")
    )
    assert target["registry_role"] == "target_blueprint"
    assert target["bundle_contract"] == "market_data_bundle.v3"
    assert all(
        item["activation_state"] == "target" for item in target["connectors"].values()
    )
    assert all(
        item["output_contract"] == "market_data_ingress_batch.v1"
        and item["transport_shape"] == "arrow_record_batch"
        and item["supported_scopes"] == ["execution", "reference"]
        for item in target["connectors"].values()
    )
    assert load_provider_connector_authority()["registry_role"] == "active_runtime"
    original_path = provider_authority_module._AUTHORITY_PATH
    provider_authority_module._AUTHORITY_PATH = (
        RUNTIME_ROOT / "examples" / "provider-connector-authority-v1.example.json"
    )
    try:
        with pytest.raises(RuntimeError, match="target_blueprint is not executable"):
            load_provider_connector_authority()
    finally:
        provider_authority_module._AUTHORITY_PATH = original_path


def test_provider_and_file_aliases_are_separate_and_non_executable() -> None:
    assert canonical_provider_id("binance_spot") == "binance"
    assert provider_connector_authority("binance_spot") == (
        provider_connector_authority("binance")
    )
    assert canonical_file_source_id(".pq") == "parquet"
    assert canonical_file_source_id("xls") == "xlsx"
    assert file_connector_authority(".csv")["connector_id"] == "csv_rust_v1"
    with pytest.raises(ValueError, match="not a provider identity"):
        canonical_provider_id(".csv")
    with pytest.raises(ValueError, match="not a file-source identity"):
        canonical_file_source_id("binance")
    for alias in load_provider_connector_authority()["aliases"].values():
        assert alias["executable"] is False
        assert alias["connector_id"] is None


def test_binance_long_1m_preflight_matches_active_connector_and_is_exact() -> None:
    capability = provider_timeframe_capability(
        _spec(
            "binance",
            start="2020-01-01T00:00:00Z",
            end="2026-08-01T00:00:00Z",
        )
    )
    schema = json.loads(
        (RUNTIME_ROOT / "provider-timeframe-capability-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )

    Draft202012Validator(schema).validate(capability)
    assert capability["connector"] == provider_connector_authority("binance")
    assert capability["request_preflight"] == {
        "connector_id": "binance_rust_v1",
        "requested_range": {
            "start": "2020-01-01T00:00:00Z",
            "end": "2026-08-01T00:00:00Z",
            "interval_boundary": "left_closed_right_open",
        },
        "estimated_rows": 3_461_760,
        "estimated_pages": 3_462,
        "estimated_requests": None,
        "pagination_kind": "pages",
        "estimate_kind": "exact",
        "estimate_basis": "crypto_24_7_duration",
        "size_policy": "explicit_user_visible",
    }


def test_capability_only_query_may_report_not_requested_without_a_range() -> None:
    spec = _spec(
        "binance",
        start="2024-01-01T00:00:00Z",
        end="2024-01-01T00:01:00Z",
    )
    spec.pop("start")
    spec.pop("end")

    capability = provider_timeframe_capability(spec)

    assert capability["request_preflight"]["status"] == "not_requested"
    schema = json.loads(
        (RUNTIME_ROOT / "provider-timeframe-capability-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    Draft202012Validator(schema).validate(capability)


@pytest.mark.parametrize(
    ("spec", "error_code"),
    [
        ({"provider": "kraken"}, "unknown_provider"),
        ({"provider": "binance"}, "missing_execution_stream"),
        ({"provider": "binance", "execution_stream": {}}, "unsupported_bar_type"),
        (
            {
                "provider": "binance",
                "execution_stream": {
                    "bar_spec": {"aggregation": "time", "step": 2, "unit": "minute"}
                },
            },
            "unsupported_timeframe",
        ),
    ],
)
def test_public_capability_boundary_failures_are_typed_run_failures(
    spec: dict,
    error_code: str,
) -> None:
    with pytest.raises(MarketDataContractError) as captured:
        provider_timeframe_capability(spec)

    payload = captured.value.to_payload()
    Draft202012Validator(_run_failure_schema()).validate(payload)
    assert payload["error_code"] == error_code
    assert "connector_id" in payload["details"]


def test_capability_schema_accepts_active_v3_dual_scope_connector_projection() -> None:
    capability = provider_timeframe_capability(
        _spec(
            "binance",
            start="2024-01-01T00:00:00Z",
            end="2024-01-01T00:01:00Z",
        )
    )
    capability["connector"].update(
        {
            "output_contract": "market_data_ingress_batch.v1",
            "transport_shape": "arrow_record_batch",
            "supported_scopes": ["execution", "reference"],
        }
    )
    schema = json.loads(
        (RUNTIME_ROOT / "provider-timeframe-capability-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )

    Draft202012Validator(schema).validate(capability)


@pytest.mark.parametrize("missing_field", ["start_date", "end_date"])
def test_engine_request_compiler_rejects_missing_external_provider_window(
    missing_field: str,
) -> None:
    config = _official_matrix_config()
    config["data"].pop(missing_field)

    with pytest.raises(
        ValueError,
        match=f"external provider data requires explicit {missing_field}",
    ):
        build_engine_request(config)


def test_matrix_and_wfa_candidates_preserve_the_same_explicit_provider_window() -> None:
    config = _official_matrix_config()
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    matrix_a = build_engine_request(
        config,
        run_scope="matrix_batch",
        resolved_parameters={"short_ma": 10, "long_ma": 20},
    )
    matrix_b = build_engine_request(
        config,
        run_scope="matrix_batch",
        resolved_parameters={"short_ma": 20, "long_ma": 50},
    )
    wfa_train = build_engine_request(
        config,
        run_scope="validation_train_window",
        resolved_parameters={"short_ma": 10, "long_ma": 20},
        window={
            "history_start": "2020-01-01",
            "start": "2020-01-01",
            "end": "2022-01-01",
        },
    )
    wfa_test = build_engine_request(
        config,
        run_scope="validation_test_window",
        resolved_parameters={"short_ma": 10, "long_ma": 20},
        window={
            "history_start": "2022-01-01",
            "start": "2022-01-01",
            "end": "2023-01-01",
        },
    )

    fixed_windows = {
        (
            request["data_requirements"]["start_date"],
            request["data_requirements"]["end_date"],
        )
        for request in (matrix_a, matrix_b, wfa_train, wfa_test)
    }
    assert fixed_windows == {("2009-01-01", "2026-08-01")}


def test_external_provider_window_is_required_by_both_public_schemas_only() -> None:
    config = _official_matrix_config()
    strategy_schema = json.loads(
        (
            REPO_ROOT
            / "backtester"
            / "contracts"
            / "strategy"
            / "strategy-run.schema.json"
        ).read_text(encoding="utf-8")
    )
    strategy_validator = Draft202012Validator(strategy_schema)
    strategy_validator.validate(config)
    for field in ("start_date", "end_date"):
        invalid = _without(config, "data", field)
        assert list(strategy_validator.iter_errors(invalid))

    local_config = json.loads(json.dumps(config))
    local_config["data"]["provider"] = "file"
    local_config["data"].pop("start_date")
    local_config["data"].pop("end_date")
    local_config["data"]["bar_time"]["streams"][0]["source"]["provider_id"] = "file"
    strategy_validator.validate(local_config)

    request = build_engine_request(config)
    engine_schema = json.loads(
        (RUNTIME_ROOT / "engine-request-v2.schema.json").read_text(encoding="utf-8")
    )
    bar_time_schema = json.loads(
        (RUNTIME_ROOT / "bar-time-contract-v1.schema.json").read_text(encoding="utf-8")
    )
    external_feature_schema = json.loads(
        (RUNTIME_ROOT / "external-feature-time-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    registry = (
        Registry()
        .with_resource(
            bar_time_schema["$id"],
            Resource.from_contents(bar_time_schema),
        )
        .with_resource(
            external_feature_schema["$id"],
            Resource.from_contents(external_feature_schema),
        )
    )
    engine_validator = Draft202012Validator(engine_schema, registry=registry)
    engine_validator.validate(request)
    for field in ("start_date", "end_date"):
        invalid_request = json.loads(json.dumps(request))
        invalid_request["data_requirements"][field] = None
        assert list(engine_validator.iter_errors(invalid_request))

    local_request = json.loads(json.dumps(request))
    local_request["data_requirements"]["provider"] = "file"
    local_request["data_requirements"]["start_date"] = None
    local_request["data_requirements"]["end_date"] = None
    local_request["data_requirements"]["bar_time"]["streams"][0]["source"][
        "provider_id"
    ] = "file"
    local_request["strategy"]["stream_binding"]["execution_stream_id"] = local_request[
        "data_requirements"
    ]["bar_time"]["streams"][0]["stream_id"]
    engine_validator.validate(local_request)


def test_ibkr_duration_helper_rejects_missing_end() -> None:
    with pytest.raises(MarketDataContractError) as captured:
        IBKRMarketDataLoader._duration_from_dates({"start": "2024-03-11"})

    _assert_typed_failure(captured, "missing_request_end")


def test_multi_symbol_preflight_counts_each_connector_page() -> None:
    capability = provider_timeframe_capability(
        _spec(
            "binance",
            start="2020-01-01T00:00:00Z",
            end="2026-08-01T00:00:00Z",
            symbols=["BTCUSDT", "ETHUSDT"],
        )
    )

    assert capability["request_preflight"]["estimated_rows"] == 6_923_520
    assert capability["request_preflight"]["estimated_pages"] == 6_924


def test_non_paginated_connector_reports_requests_not_fictional_pages() -> None:
    capability = provider_timeframe_capability(
        _spec(
            "yfinance",
            start="2024-03-11",
            end="2024-03-12",
            unit="day",
        )
    )
    preflight = capability["request_preflight"]

    assert preflight["pagination_kind"] == "not_applicable"
    assert preflight["estimated_pages"] is None
    assert preflight["estimated_requests"] == 1


@pytest.mark.parametrize(
    ("start", "end", "expected_rows"),
    [
        ("2024-03-11", "2024-03-12", 390),
        ("2024-11-29", "2024-11-30", 210),
    ],
)
def test_xnys_preflight_is_a_calendar_estimate_with_explicit_basis(
    start: str,
    end: str,
    expected_rows: int,
) -> None:
    capability = provider_timeframe_capability(_spec("futu", start=start, end=end))
    preflight = capability["request_preflight"]

    assert preflight["estimated_rows"] == expected_rows
    assert preflight["estimated_pages"] == 1
    assert preflight["estimate_kind"] == "calendar_estimate"
    assert preflight["estimate_basis"] == "official_session_capacity"


@pytest.mark.parametrize(
    ("start", "end", "expected_rows"),
    [
        ("2024-03-08", "2024-03-09", 390),
        ("2024-03-11T14:00:00Z", "2024-03-11T14:07:00Z", 7),
        ("2024-11-29T17:55:00Z", "2024-11-29T18:05:00Z", 5),
    ],
)
def test_xnys_preflight_clips_to_dst_aware_session_intersection(
    start: str,
    end: str,
    expected_rows: int,
) -> None:
    preflight = provider_timeframe_capability(_spec("futu", start=start, end=end))[
        "request_preflight"
    ]

    assert preflight["estimated_rows"] == expected_rows


def test_authority_schema_allows_active_v3_only_after_every_connector_is_arrow() -> (
    None
):
    schema = json.loads(
        (RUNTIME_ROOT / "provider-connector-authority-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    authority = load_provider_connector_authority()
    Draft202012Validator(schema).validate(authority)
    assert authority["bundle_contract"] == "market_data_bundle.v3"
    assert all(
        connector["output_contract"] == "market_data_ingress_batch.v1"
        and connector["transport_shape"] == "arrow_record_batch"
        and connector["supported_scopes"] == ["execution", "reference"]
        for connector in authority["connectors"].values()
    )


def _without(payload: dict, *path: str) -> dict:
    copied = json.loads(json.dumps(payload))
    cursor = copied
    for key in path[:-1]:
        cursor = cursor[key]
    cursor.pop(path[-1], None)
    return copied

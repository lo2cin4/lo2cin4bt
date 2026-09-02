"""Executable trust-boundary contracts for Slice 2.4 Python connector transport."""

from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from dataloader.reference_ingress import _ReferenceIngressMixin
from dataloader.connectors.arrow_ingress import reference_availability_evidence


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
FORMAT_CHECKER = FormatChecker()


@FORMAT_CHECKER.checks("date-time")
def _strict_rfc3339_date_time(value: object) -> bool:
    if not isinstance(value, str) or "T" not in value:
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None


def _schema(name: str) -> dict:
    return json.loads((RUNTIME_ROOT / name).read_text(encoding="utf-8"))


def _validator(name: str) -> Draft202012Validator:
    return Draft202012Validator(_schema(name), format_checker=FORMAT_CHECKER)


def _transport(*, stream_role: str = "execution") -> dict:
    reference = stream_role == "reference"
    request_identity = {
        "request_id": "req-123",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-02-01T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["QQQ" if not reference else "^KS11"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "split_dividend_adjusted",
        "source_calendar_id": "XNYS" if not reference else "XKRX",
        "native_timezone": "America/New_York" if not reference else "Asia/Seoul",
    }
    if reference:
        request_identity.update(
            {
                "feature_id": "kospi_direction",
                "availability_assumption": {
                    "model": "source_session_close_plus_lag",
                    "lag": {"value": 0, "unit": "minute"},
                    "lag_semantics": "elapsed_after_source_session_close",
                    "identity_component": "XKRX:session_close+0m",
                    "event_time_field": "native_event_key",
                    "source_calendar_field": "source_calendar_id",
                    "native_timezone_field": "native_timezone",
                },
            }
        )
    columns = (
        [
            "source_unit_id",
            "source_unit_ordinal",
            "symbol",
            "native_event_key",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "native_row_ordinal",
        ]
        if not reference
        else [
            "source_unit_id",
            "source_unit_ordinal",
            "feature_id",
            "symbol",
            "native_event_key",
            "value",
            "availability_evidence",
            "native_row_ordinal",
        ]
    )
    return {
        "schema_version": "python_connector_transport.v1",
        "contract_id": "lo2cin4bt.python_connector_transport.v1",
        "trust_state": "untrusted_python_transport",
        "transport": "arrow_ipc_stream",
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "stream_role": stream_role,
        "request_identity": request_identity,
        "native_payload": {
            "kind": "reference_native_scalars"
            if reference
            else "execution_native_bars",
            "physical_schema": [
                {
                    "name": name,
                    "arrow_type": (
                        "uint64"
                        if name in {"source_unit_ordinal", "native_row_ordinal"}
                        else "float64"
                        if name in {"open", "high", "low", "close", "volume", "value"}
                        else "utf8"
                    ),
                    "nullable": False,
                }
                for name in columns
            ],
        },
        "scratch": {
            "contained_relative_path": "4f6f9d/transport.arrow",
            "ownership_token_hash": "a" * 64,
            "exclusive_create": True,
            "writer_closed": True,
            "fsync_completed": True,
            "manifest_schema_hash": "b" * 64,
        },
        "resource_limits": {
            "batch_rows": 8192,
            "python_live_bytes": 64 * 1024 * 1024,
            "rust_live_bytes": 64 * 1024 * 1024,
            "native_response_rows": 366,
            "native_response_bytes": 16 * 1024 * 1024,
        },
        "attempts": [
            {
                "attempt_ordinal": 1,
                "connector_id": "yfinance_python_v1",
                "endpoint_family": "yfinance.download",
                "window": request_identity["window"],
                "symbols": request_identity["symbols"],
                "price_basis": request_identity["price_basis"],
                "reason": "initial",
                "outcome": "success",
            }
        ],
        "batches": [
            {
                "sequence": 0,
                "row_count": 31,
                "encoded_bytes": 4096,
                "source_units": [
                    {
                        "source_unit_id": "QQQ:2024-01-01:2024-02-01",
                        "source_unit_ordinal": 1,
                    }
                ],
                "payload_hash": "d" * 64,
            }
        ],
        "transport_content_hash": "e" * 64,
    }


@pytest.mark.parametrize("stream_role", ["execution", "reference"])
def test_untrusted_transport_union_validates_without_claiming_formal_ingress(
    stream_role: str,
) -> None:
    payload = _transport(stream_role=stream_role)
    _validator("python-connector-transport-v1.schema.json").validate(payload)

    assert payload["trust_state"] == "untrusted_python_transport"
    assert payload["schema_version"] != "market_data_ingress_batch.v1"
    assert "logical_rows_hash" not in payload
    assert "status" not in payload
    assert "published_path" not in payload


def test_untrusted_transport_accepts_bar_close_reference_assumption():
    payload = _transport(stream_role="reference")
    payload["request_identity"]["availability_assumption"].update(
        {
            "model": "source_bar_close_plus_lag",
            "lag_semantics": "elapsed_after_source_bar_close",
        }
    )

    _validator("python-connector-transport-v1.schema.json").validate(payload)

    translated = _ReferenceIngressMixin._provider_reference_transport_availability(
        {
            "model": "provider_bar_close_plus_assumed_lag",
            "lag": "PT0S",
            "identity_component": "benchmark_bar_close",
        },
        feature_id="benchmark_btcusdt",
        provider="binance",
    )
    assert translated == {
        "model": "source_bar_close_plus_lag",
        "lag": {"value": 0, "unit": "second"},
        "lag_semantics": "elapsed_after_source_bar_close",
        "identity_component": "benchmark_bar_close",
    }
    assert reference_availability_evidence(
        {
            "provider_id": "binance",
            "availability_assumption": {"model": "source_bar_close_plus_lag"},
        }
    ) == "source_bar_close"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_version", "market_data_ingress_batch.v1"),
        ("contract_id", "lo2cin4bt.market_data_ingress_batch.v1"),
        ("trust_state", "rust_validated"),
        ("transport", "python_dict_of_wide_dataframes"),
    ],
)
def test_python_transport_cannot_assert_formal_or_validated_identity(
    field: str,
    value: str,
) -> None:
    payload = _transport()
    payload[field] = value

    assert list(
        _validator("python-connector-transport-v1.schema.json").iter_errors(payload)
    )


def test_reference_transport_requires_fixed_source_time_and_availability_identity() -> (
    None
):
    schema = _validator("python-connector-transport-v1.schema.json")
    payload = _transport(stream_role="reference")

    for field in (
        "window",
        "source_calendar_id",
        "native_timezone",
        "availability_assumption",
        "feature_id",
    ):
        tampered = deepcopy(payload)
        tampered["request_identity"].pop(field)
        assert list(schema.iter_errors(tampered)), field


def test_reference_transport_forbids_canonical_mapping_and_carry_fields() -> None:
    schema = _validator("python-connector-transport-v1.schema.json")
    payload = _transport(stream_role="reference")

    for forbidden in (
        "destination_session_label",
        "order_cutoff_timestamp",
        "carry_policy",
        "ffill",
        "mapping",
    ):
        tampered = deepcopy(payload)
        tampered["request_identity"][forbidden] = "forbidden"
        assert list(schema.iter_errors(tampered)), forbidden


@pytest.mark.parametrize("stream_role", ["execution", "reference"])
@pytest.mark.parametrize("tamper", ["order", "type", "nullable", "missing"])
def test_transport_physical_arrow_schema_is_exact(
    stream_role: str,
    tamper: str,
) -> None:
    schema = _validator("python-connector-transport-v1.schema.json")
    payload = _transport(stream_role=stream_role)
    physical = payload["native_payload"]["physical_schema"]
    if tamper == "order":
        physical[0], physical[1] = physical[1], physical[0]
    elif tamper == "type":
        physical[0]["arrow_type"] = "large_utf8"
    elif tamper == "nullable":
        physical[0]["nullable"] = True
    else:
        physical.pop()

    assert list(schema.iter_errors(payload))


def test_transport_scratch_path_and_resource_limits_are_closed_contracts() -> None:
    schema = _validator("python-connector-transport-v1.schema.json")
    payload = _transport()

    for path in (
        "D:/outside/transport.arrow",
        "/outside/transport.arrow",
        "../escape.arrow",
    ):
        tampered = deepcopy(payload)
        tampered["scratch"]["contained_relative_path"] = path
        assert list(schema.iter_errors(tampered)), path

    for field, value in (
        ("batch_rows", 8193),
        ("python_live_bytes", 64 * 1024 * 1024 + 1),
        ("rust_live_bytes", 64 * 1024 * 1024 + 1),
        ("native_response_rows", 8193),
        ("native_response_bytes", 64 * 1024 * 1024 + 1),
    ):
        tampered = deepcopy(payload)
        tampered["resource_limits"][field] = value
        assert list(schema.iter_errors(tampered)), field


def test_rust_request_and_result_contracts_separate_untrusted_and_sealed_identity() -> (
    None
):
    request_schema = _schema("python-connector-ingress-request-v1.schema.json")
    result_schema = _schema("python-connector-ingress-result-v1.schema.json")

    assert request_schema["properties"]["schema_version"]["const"] == (
        "python_connector_ingress_request.v1"
    )
    assert result_schema["properties"]["trust_state"]["const"] == "rust_validated"
    assert result_schema["properties"]["output_contract"]["const"] == (
        "market_data_ingress_batch.v1"
    )
    assert "source_identity" in result_schema["required"]
    assert set(result_schema["properties"]["source_identity"]["required"]) == {
        "provider_id",
        "connector_id",
        "stream_role",
        "request_id",
        "canonical_source_id",
        "source_calendar_id",
        "native_timezone",
        "request_identity_hash",
        "transport_manifest_content_hash",
        "transport_content_hash",
    }
    assert set(result_schema["properties"]["progress"]["required"]) >= {
        "sequence",
        "validated_batches",
        "validated_rows",
        "through_source_unit_ordinal",
        "through_timestamp",
    }
    assert "logical_rows_hash" in result_schema["required"]
    assert (
        "logical_rows_hash"
        not in _schema("python-connector-transport-v1.schema.json")["required"]
    )


@pytest.mark.parametrize(
    "invalid_value",
    ["2024-01-01", "not-a-date", "2024-13-01T00:00:00Z"],
)
def test_transport_window_uses_json_schema_format_checker(invalid_value: str) -> None:
    payload = _transport()
    payload["request_identity"]["window"]["start"] = invalid_value

    assert list(
        _validator("python-connector-transport-v1.schema.json").iter_errors(payload)
    )


@pytest.mark.parametrize(
    ("start", "end_exclusive"),
    [
        ("2024-02-01T00:00:00Z", "2024-02-01T00:00:00Z"),
        ("2024-02-02T00:00:00Z", "2024-02-01T00:00:00Z"),
    ],
)
def test_transport_semantics_require_start_before_end(
    start: str,
    end_exclusive: str,
) -> None:
    from dataloader.connectors.arrow_ingress import (
        validate_python_connector_transport_semantics,
    )

    payload = _transport()
    payload["request_identity"]["window"].update(
        {"start": start, "end_exclusive": end_exclusive}
    )

    with pytest.raises(ValueError, match="start must be before end_exclusive"):
        validate_python_connector_transport_semantics(payload)


def test_yfinance_transport_carries_official_xnys_half_day_close() -> None:
    from dataloader.connectors.arrow_ingress import _transport_session_windows

    payload = _transport()
    payload["request_identity"]["window"] = {
        "start": "2015-11-27T00:00:00Z",
        "end_exclusive": "2015-11-28T00:00:00Z",
        "boundary": "left_closed_right_open",
    }
    windows = _transport_session_windows(payload["request_identity"])
    assert windows == [
        {
            "session_label": "2015-11-27",
            "open_timestamp": "2015-11-27T14:30:00Z",
            "close_timestamp": "2015-11-27T18:00:00Z",
        }
    ]

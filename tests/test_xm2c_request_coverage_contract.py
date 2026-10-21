"""XM-2C B1 request/coverage typed-boundary contract tests."""

from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator
import pytest

from backtester.EngineRequest_backtester import (
    build_materialized_coverage,
    build_window_identity,
    validate_request_coverage_contract,
)


def _window(**overrides: str) -> dict[str, str]:
    values = {
        "kind": "instant",
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2000-01-08T00:00:00Z",
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "calendar_rules_version": "xnys-test-v1",
        "calendar_logical_rows_hash": "a" * 64,
    }
    values.update(overrides)
    return build_window_identity(**values)


def _contract(*, execution: dict | None = None, references: dict | None = None) -> dict:
    execution_window = _window()
    return {
        "contract_version": "xm2c-1",
        "execution": execution
        or {"declared_request_window": execution_window},
        "references": references or {},
    }


def test_same_calendar_different_windows_have_distinct_identities() -> None:
    short = _window(end_exclusive="2000-01-06T00:00:00Z")
    long = _window(end_exclusive="2000-02-01T00:00:00Z")

    assert short["identity_hash"] != long["identity_hash"]


def test_window_rejects_unknown_kind_naive_timezone_and_missing_identity() -> None:
    unknown = _window()
    unknown["kind"] = "unknown"
    with pytest.raises(ValueError, match="kind"):
        validate_request_coverage_contract(
            _contract(execution={"declared_request_window": unknown})
        )
    with pytest.raises(ValueError, match="timezone"):
        build_window_identity(
            kind="instant",
            start="2000-01-03T00:00:00",
            end_exclusive="2000-01-08T00:00:00Z",
            calendar_id="XNYS",
            timezone="America/New_York",
            calendar_rules_version="xnys-test-v1",
            calendar_logical_rows_hash="a" * 64,
        )
    invalid = _window()
    invalid.pop("identity_hash")
    with pytest.raises(ValueError, match="identity_hash"):
        validate_request_coverage_contract(_contract(execution={"declared_request_window": invalid}))


def test_all_closed_coverage_is_valid_and_keeps_request_identity() -> None:
    window = _window(start="2024-07-04T00:00:00Z", end_exclusive="2024-07-05T00:00:00Z")
    coverage = build_materialized_coverage(
        window,
        session_window_table="xnys_sessions",
        session_window_table_logical_hash="b" * 64,
        first_session_label=None,
        last_session_label=None,
        session_count=0,
        row_count=0,
    )
    validate_request_coverage_contract(
        _contract(execution={"declared_request_window": window, "materialized_coverage": coverage})
    )
    assert coverage["requested_window_identity_hash"] == window["identity_hash"]
    assert coverage["session_count"] == 0


@pytest.mark.parametrize(
    "mutator,match",
    [
        (lambda c: c.update(row_count=-1), "row_count"),
        (lambda c: c.update(requested_window_identity_hash="c" * 64), "identity"),
        (lambda c: c.update(first_session_label="1999-01-01"), "coverage"),
    ],
)
def test_coverage_mismatch_or_out_of_window_fails_closed(mutator, match: str) -> None:
    window = _window()
    coverage = build_materialized_coverage(
        window,
        session_window_table="xnys_sessions",
        session_window_table_logical_hash="b" * 64,
        first_session_label="2000-01-03",
        last_session_label="2000-01-07",
        session_count=5,
        row_count=5,
    )
    mutator(coverage)
    with pytest.raises(ValueError, match=match):
        validate_request_coverage_contract(
            _contract(
                execution={
                    "declared_request_window": window,
                    "materialized_coverage": coverage,
                }
            )
        )


def test_reference_long_window_is_not_replaced_by_execution_short_window() -> None:
    execution = _window(end_exclusive="2000-01-06T00:00:00Z")
    reference = _window(end_exclusive="2000-02-01T00:00:00Z")
    contract = _contract(
        execution={"declared_request_window": execution},
        references={"vix_close": {"declared_request_window": reference}},
    )
    validate_request_coverage_contract(contract)
    assert (
        contract["references"]["vix_close"]["declared_request_window"]["end_exclusive"]
        == "2000-02-01T00:00:00Z"
    )


def test_v3_schema_keeps_legacy_optional_and_requires_opt_in_stream_contract() -> None:
    root = Path(__file__).resolve().parents[1]
    schema = json.loads(
        (root / "backtester" / "contracts" / "runtime" / "market-data-bundle-v3.schema.json").read_text(
            encoding="utf-8"
        )
    )
    Draft202012Validator.check_schema(schema)
    payload = json.loads(
        (root / "backtester" / "contracts" / "runtime" / "examples" / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )
    assert list(Draft202012Validator(schema).iter_errors(payload)) == []
    payload["request_coverage_contract_version"] = "xm2c-1"
    errors = list(Draft202012Validator(schema).iter_errors(payload))
    assert any("request_coverage" in error.message for error in errors)

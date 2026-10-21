"""XM-2C B2b atomic draft/seal/replay propagation contracts."""

from __future__ import annotations

import json
from pathlib import Path

from backtester.EngineRequest_backtester import build_window_identity
from dataloader.market_data_bundle import (
    ReferenceIngressArtifact,
    _atomic_seal_request_from_artifacts,
    _execution_ingress_artifact_from_published_path,
    build_v3_atomic_draft_manifest,
    validate_market_data_bundle_v3_manifest,
)


FIXTURE_ROOT = Path(__file__).resolve().parent / "fixtures" / "v230" / "cross-market-replay-v1"
FEATURE_PATH = (
    Path(__file__).resolve().parents[1]
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "external-feature-time-v1.example.json"
)


def _window(**overrides: str) -> dict[str, str]:
    values = {
        "kind": "session_date",
        "start": "2000-01-03",
        "end_exclusive": "2000-02-01",
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "calendar_rules_version": "xnys-test-v1",
        "calendar_logical_rows_hash": "a" * 64,
    }
    values.update(overrides)
    return build_window_identity(**values)


def _coverage(calendar_id: str = "XNYS") -> dict[str, object]:
    timezone = "America/New_York" if calendar_id == "XNYS" else "Asia/Seoul"
    return {
        "declared_request_window": _window(
            calendar_id=calendar_id,
            timezone=timezone,
        )
    }


def _execution_spec(coverage: dict[str, object]) -> dict[str, object]:
    return {
        "symbols": ["SNDK"],
        "adjustment_policy": "split_dividend_adjusted",
        "request_coverage": coverage,
        "execution_stream": {
            "stream_id": "execution_1d",
            "session_scope": "regular",
            "bar_spec": {"step": 1, "unit": "day"},
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        },
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
            "rules_version": "fixture-2024-v1",
        },
        "external_features": [],
    }


def _artifacts(tmp_path: Path, execution_coverage, reference_coverage):
    execution_path = tmp_path / "execution.parquet"
    execution_path.write_bytes(b"execution-fixture")
    reference_path = tmp_path / "reference.parquet"
    reference_path.write_bytes(b"reference-fixture")
    execution = _execution_ingress_artifact_from_published_path(
        ingress_path=execution_path,
        session_windows=(),
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        stream_id="execution_1d",
        request_coverage=execution_coverage,
    )
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    reference = ReferenceIngressArtifact(
        feature_spec=feature,
        ingress_path=reference_path,
        connector_id="yfinance_python_v1",
        session_windows=(),
        calendar_rules_version="fixture-2024-v1",
        request_coverage=reference_coverage,
    )
    return execution, reference


def test_atomic_request_and_draft_preserve_independent_stream_coverage(tmp_path: Path) -> None:
    execution_coverage = _coverage("XNYS")
    reference_coverage = _coverage("XKRX")
    execution, reference = _artifacts(
        tmp_path, execution_coverage, reference_coverage
    )

    request = _atomic_seal_request_from_artifacts(execution, [reference])
    assert request["execution_artifact"]["request_coverage"] == execution_coverage
    assert request["reference_artifacts"][0]["request_coverage"] == reference_coverage

    draft = build_v3_atomic_draft_manifest(
        _execution_spec(execution_coverage), request
    )
    assert draft["request_coverage_contract_version"] == "xm2c-1"
    assert draft["execution_stream"]["request_coverage"] == execution_coverage
    assert draft["reference_streams"][0]["request_coverage"] == reference_coverage
    validate_market_data_bundle_v3_manifest(draft)
    assert (
        draft["execution_stream"]["request_coverage"]["declared_request_window"]["calendar_id"]
        == "XNYS"
    )
    assert (
        draft["reference_streams"][0]["request_coverage"]["declared_request_window"]["calendar_id"]
        == "XKRX"
    )


def test_legacy_atomic_request_and_draft_omit_optional_coverage(tmp_path: Path) -> None:
    execution, reference = _artifacts(tmp_path, None, None)
    request = _atomic_seal_request_from_artifacts(execution, [reference])
    draft = build_v3_atomic_draft_manifest(_execution_spec({}), request)
    assert "request_coverage" not in request["execution_artifact"]
    assert "request_coverage" not in request["reference_artifacts"][0]
    assert "request_coverage_contract_version" not in draft
    assert "request_coverage" not in draft["execution_stream"]
    assert "request_coverage" not in draft["reference_streams"][0]

def test_atomic_draft_rejects_partial_opt_in_coverage(tmp_path: Path) -> None:
    execution, reference = _artifacts(tmp_path, _coverage("XNYS"), None)
    request = _atomic_seal_request_from_artifacts(execution, [reference])

    try:
        build_v3_atomic_draft_manifest(_execution_spec(_coverage("XNYS")), request)
    except ValueError as exc:
        assert "every reference" in str(exc)
    else:
        raise AssertionError("partial xm2c-1 coverage must fail closed")
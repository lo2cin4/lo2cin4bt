"""XM-2C B2a ingress/descriptor/transport propagation contracts."""

from __future__ import annotations

from pathlib import Path

from backtester.EngineRequest_backtester import build_window_identity
from dataloader.market_data_bundle import _execution_ingress_artifact_from_published_path
from dataloader.provider_ingress import _ProviderIngressMixin
from dataloader.reference_ingress import _ReferenceIngressMixin


def _window(**overrides: str) -> dict[str, str]:
    values = {
        "kind": "instant",
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2000-02-01T00:00:00Z",
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "calendar_rules_version": "xnys-test-v1",
        "calendar_logical_rows_hash": "a" * 64,
    }
    values.update(overrides)
    return build_window_identity(**values)


def _stream_coverage() -> dict[str, object]:
    return {"declared_request_window": _window()}


class _ReferenceProbe(_ReferenceIngressMixin):
    @staticmethod
    def _validated_xm2c_stream_coverage(value):
        return value


def _reference_feature() -> dict[str, object]:
    return {
        "feature_id": "vix_close",
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "request_coverage": _stream_coverage(),
        "source": {
            "provider_id": "yfinance",
            "symbol": "^VIX",
            "window": {
                "start": "2000-01-03T00:00:00Z",
                "end_exclusive": "2000-02-01T00:00:00Z",
            },
        },
        "bar_spec": {"step": 1, "unit": "day"},
        "price_basis": "raw",
        "availability": {
            "model": "provider_session_close_plus_assumed_lag",
            "lag": "PT0S",
            "identity_component": "vix-close",
        },
    }


def test_provider_reference_request_preserves_coverage_identity() -> None:
    feature = _reference_feature()
    request = _ReferenceProbe()._provider_reference_request(feature)

    assert request["request_coverage"] == _stream_coverage()
    assert request["window"]["start"] == feature["source"]["window"]["start"]
    assert request["window"]["end_exclusive"] == feature["source"]["window"]["end_exclusive"]


def test_reference_source_window_stays_separate_from_long_coverage_window() -> None:
    feature = _reference_feature()
    feature["source"]["window"] = {
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2000-01-06T00:00:00Z",
    }

    request = _ReferenceProbe()._provider_reference_request(feature)

    assert request["window"]["end_exclusive"] == "2000-01-06T00:00:00Z"
    assert (
        request["request_coverage"]["declared_request_window"]["end_exclusive"]
        == "2000-02-01T00:00:00Z"
    )


def test_python_provider_execution_request_preserves_coverage_identity() -> None:
    coverage = _stream_coverage()
    spec = {
        "execution_stream": {
            "stream_id": "execution",
            "bar_spec": {"step": 1, "unit": "day"},
        },
        "session_model": {"calendar_id": "XNYS", "timezone": "America/New_York"},
        "symbols": ["SPY"],
        "start": "2000-01-03T00:00:00Z",
        "end": "2000-02-01T00:00:00Z",
        "request_coverage": coverage,
    }

    request = _ProviderIngressMixin._python_provider_ingress_request(
        spec, provider="yfinance", connector_id="yfinance_python_v1"
    )

    assert request["request_coverage"] == coverage


def test_native_provider_transport_payload_preserves_coverage_identity() -> None:
    coverage = _stream_coverage()
    request = {
        "provider_id": "coinbase",
        "connector_id": "coinbase_rust_v1",
        "stream_role": "execution",
        "canonical_source_id": "execution",
        "symbols": ["BTC-USD"],
        "window": {
            "start": "2000-01-03T00:00:00Z",
            "end_exclusive": "2000-02-01T00:00:00Z",
        },
        "bar_spec": {"step": 1, "unit": "day"},
        "request_coverage": coverage,
    }

    payload = _ProviderIngressMixin._native_provider_ingress_payload(
        request, provider="coinbase", output_root=Path(".")
    )

    assert payload["request_coverage"] == coverage


def test_published_execution_artifact_keeps_coverage_identity(tmp_path: Path) -> None:
    path = tmp_path / "raw.parquet"
    path.write_bytes(b"fixture")
    coverage = _stream_coverage()

    artifact = _execution_ingress_artifact_from_published_path(
        ingress_path=path,
        session_windows=(),
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        stream_id="execution",
        request_coverage=coverage,
    )

    assert artifact.request_coverage == coverage